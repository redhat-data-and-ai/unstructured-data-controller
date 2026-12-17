//go:build e2e

/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/go-logr/logr"
	"github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	operatorUtils "github.com/redhat-data-and-ai/unstructured-data-controller/test/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apimachinerywait "k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/klient/wait/conditions"
	"sigs.k8s.io/e2e-framework/pkg/env"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/envfuncs"
	"sigs.k8s.io/e2e-framework/pkg/utils"
	"sigs.k8s.io/e2e-framework/support/kind"
)

var (
	testenv         env.Environment
	kindClusterName string
)

const (
	testNamespace  = "unstructured-controller-namespace"
	deploymentName = "unstructured-controller-manager"

	// Only the host test runner needs a separate port from local development.
	hostEmulatorEndpoint = "https://127.0.0.1:19297"
	podEmulatorEndpoint  = "https://localhost:4566"

	// relay.yaml is a patch, so only apply and delete these two resources.
	emulatorDeployment = "test/aws-emulator/aws-emulator-deployment.yaml"
	emulatorService    = "test/aws-emulator/aws-emulator-service.yaml"
)

func TestMain(m *testing.M) {
	kindClusterName = os.Getenv("KIND_CLUSTER")
	logger := zap.New().WithValues("cluster", kindClusterName, "namespace", testNamespace)
	// Isolate this process from the user's real AWS credentials and profiles.
	for _, entry := range os.Environ() {
		if name, _, _ := strings.Cut(entry, "="); strings.HasPrefix(name, "AWS_") {
			if err := os.Unsetenv(name); err != nil {
				logger.Error(err, "Failed to unset environment variable", "variable", name)
				os.Exit(1)
			}
		}
	}
	for name, value := range map[string]string{
		"AWS_EC2_METADATA_DISABLED":   "true",
		"AWS_SHARED_CREDENTIALS_FILE": os.DevNull,
		"AWS_CONFIG_FILE":             os.DevNull,
	} {
		if err := os.Setenv(name, value); err != nil {
			logger.Error(err, "Failed to set environment variable", "variable", name)
			os.Exit(1)
		}
	}
	testenv = env.New()
	forwardCtx, cancel := context.WithCancel(context.Background())
	var forwards sync.WaitGroup
	startForward := func(name, ports string) {
		forwards.Go(func() { forwardService(forwardCtx, logger, name, ports) })
	}
	stopForwards := func() {
		cancel()
		forwards.Wait()
	}

	skipClusterSetup := os.Getenv("SKIP_CLUSTER_SETUP")
	skipClusterCleanup := os.Getenv("SKIP_CLUSTER_CLEANUP")
	if kindClusterName == "" {
		logger.Error(errors.New("KIND_CLUSTER is empty"), "A disposable Kind cluster is required")
		os.Exit(1)
	}
	cleanupRequired := os.Getenv("SKIP_TEST_CLEANUP") != "true"

	testenv.Setup(
		func(ctx context.Context, config *envconf.Config) (context.Context, error) {
			// Register custom API scheme
			if err := v1alpha1.AddToScheme(config.Client().Resources().GetScheme()); err != nil {
				logger.Error(err, "Failed to register v1alpha1 scheme")
				os.Exit(1)
			}

			if skipClusterSetup != "true" {
				kindCluster := kind.NewCluster(kindClusterName)
				logger.Info("Creating Kind cluster")
				envFuncs := []env.Func{
					envfuncs.CreateCluster(kindCluster, kindClusterName),
					envfuncs.CreateNamespace(testNamespace),
				}
				for _, envFunc := range envFuncs {
					if _, err := envFunc(ctx, config); err != nil {
						logger.Error(err, "Failed to set up Kind cluster")
						os.Exit(1)
					}
				}
			}

			current, err := exec.CommandContext(ctx, "kubectl", "config", "current-context").Output()
			if err != nil || strings.TrimSpace(string(current)) != "kind-"+kindClusterName {
				logger.Error(err, "kubectl context must match the disposable KIND_CLUSTER", "context", strings.TrimSpace(string(current)))
				os.Exit(1)
			}
			if err := testSetup(ctx, logger, startForward, config); err != nil {
				stopForwards()
				if cleanupRequired {
					if cleanupErr := testCleanup(ctx, logger); cleanupErr != nil {
						logger.Error(cleanupErr, "Cleanup after setup failure failed")
					}
				}
				logger.Error(err, "Failed to set up test environment")
				os.Exit(1)
			}
			return ctx, nil
		},
	)

	testenv.Finish(
		func(ctx context.Context, _ *envconf.Config) (context.Context, error) {
			stopForwards()
			logger.Info("Finishing tests")
			if cleanupRequired {
				if err := testCleanup(ctx, logger); err != nil {
					logger.Error(err, "Failed to clean up test environment")
					return ctx, err
				}
			}
			return ctx, nil
		},
	)

	if skipClusterCleanup != "true" && skipClusterSetup != "true" {
		testenv.Finish(
			envfuncs.DeleteNamespace(testNamespace),
			envfuncs.DestroyCluster(kindClusterName),
		)
	}

	result := testenv.Run(m)
	stopForwards()
	os.Exit(result)
}

// kubectl can exit when an individual forwarded connection is reset. Keep the
// loopback listener available for SDK retries until the suite finishes.
func forwardService(ctx context.Context, logger logr.Logger, name, ports string) {
	for ctx.Err() == nil {
		cmd := exec.CommandContext(ctx, "kubectl", "port-forward", "--address=127.0.0.1",
			"-n", testNamespace, "service/"+name, ports)
		err := cmd.Run()
		if ctx.Err() != nil {
			return
		}
		logger.Error(err, "Port forward ended, retrying", "service", name, "ports", ports)
		time.Sleep(250 * time.Millisecond)
	}
}

// kubectl captures stdout because the emulator's generated keys must stay out of logs.
func kubectl(ctx context.Context, input []byte, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "kubectl", append([]string{"-n", testNamespace}, args...)...)
	cmd.Stdin = bytes.NewReader(input)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("kubectl %s: %w", args[0], err)
	}
	return out, nil
}

// Keep the checked-in deployment unchanged. Kind's local-path provisioner
// needs ReadWriteOnce, and the test image is already loaded on the node.
func deployController(ctx context.Context) error {
	image := os.Getenv("IMG")
	if image == "" {
		return errors.New("IMG must name the controller image loaded in Kind")
	}
	if _, err := kubectl(ctx, nil, "apply", "--server-side", "-k", "config/crd"); err != nil {
		return fmt.Errorf("apply controller CRDs from config/crd: %w", err)
	}
	rendered, err := kubectl(ctx, nil, "kustomize", "config/deploy")
	if err != nil {
		return fmt.Errorf("render controller manifests from config/deploy: %w", err)
	}
	manifest := strings.Replace(string(rendered), "- ReadWriteOncePod", "- ReadWriteOnce", 1)
	const managerImage = "image: ghcr.io/redhat-data-and-ai/unstructured-data-controller:latest"
	if !strings.Contains(manifest, managerImage) {
		return fmt.Errorf("controller image missing from config/deploy")
	}
	manifest = strings.Replace(manifest, managerImage, "image: "+image, 1)
	if _, err := kubectl(ctx, []byte(manifest), "apply", "-f", "-"); err != nil {
		return fmt.Errorf("apply deployment/%s: %w", deploymentName, err)
	}
	return nil
}

func checkEmulatorAccount(account *string) (bool, error) {
	if account == nil || *account != "000000000000" {
		return false, errors.New("unexpected AWS account")
	}
	return true, nil
}

// Trust only the current test pod's CA and copy its temporary credentials
// into the test Secrets without passing key values as command arguments.
func configureEmulator(ctx context.Context, config *envconf.Config) (err error) {
	const home = "/home/emulator/.aws/emulator/9297/"
	ca, err := kubectl(ctx, nil, "exec", "deployment/aws-emulator", "--", "cat", home+"ca.pem")
	if err != nil {
		return fmt.Errorf("read ca.pem from deployment/aws-emulator: %w", err)
	}
	credentials, err := kubectl(ctx, nil, "exec", "deployment/aws-emulator", "--", "cat", home+"emulator_credentials")
	if err != nil {
		return fmt.Errorf("read credentials from deployment/aws-emulator: %w", err)
	}
	dir, err := os.MkdirTemp("", "udc-e2e-")
	if err != nil {
		return fmt.Errorf("create temporary emulator credentials directory: %w", err)
	}
	defer func() {
		if cleanupErr := os.RemoveAll(dir); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("emulator credentials may remain in %s: %w", dir, cleanupErr))
		}
	}()
	path := filepath.Join(dir, "credentials")
	if err := os.WriteFile(path, credentials, 0600); err != nil {
		return fmt.Errorf("write temporary emulator credentials file: %w", err)
	}

	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithSharedCredentialsFiles([]string{path}),
		awsconfig.WithSharedConfigFiles([]string{}),
		awsconfig.WithCustomCABundle(bytes.NewReader(ca)),
		awsconfig.WithBaseEndpoint(hostEmulatorEndpoint),
		awsconfig.WithRegion("us-east-1"))
	if err != nil {
		return fmt.Errorf("load AWS Emulator SDK configuration: %w", err)
	}
	keys, err := cfg.Credentials.Retrieve(ctx)
	if err != nil {
		return fmt.Errorf("retrieve AWS Emulator credentials: %w", err)
	}
	// The first request can race the loopback port forward.
	stsClient := sts.NewFromConfig(cfg)
	if err := apimachinerywait.PollUntilContextTimeout(ctx, time.Second, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		identity, err := stsClient.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
		if err != nil {
			return false, nil
		}
		return checkEmulatorAccount(identity.Account)
	}); err != nil {
		return fmt.Errorf("verify AWS Emulator identity: %w", err)
	}

	resources := config.Client().Resources(testNamespace)
	if err := resources.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "aws-emulator-ca", Namespace: testNamespace},
		Data:       map[string]string{"ca.pem": string(ca)},
	}); err != nil {
		return fmt.Errorf("create ConfigMap aws-emulator-ca: %w", err)
	}
	if _, err := kubectl(ctx, nil, "apply", "-f", "test/resources/unstructured/unstructured-secret.yaml"); err != nil {
		return fmt.Errorf("apply operator-secret and pipeline-secret: %w", err)
	}
	for name, prefixes := range map[string][]string{
		"operator-secret": {"FILE_STORE_AWS_"},
		"pipeline-secret": {"SOURCE_S3_", "DESTINATION_S3_"},
	} {
		var secret corev1.Secret
		if err := resources.Get(ctx, name, testNamespace, &secret); err != nil {
			return fmt.Errorf("get Secret %s: %w", name, err)
		}
		for _, prefix := range prefixes {
			secret.Data[prefix+"ACCESS_KEY_ID"] = []byte(keys.AccessKeyID)
			secret.Data[prefix+"SECRET_ACCESS_KEY"] = []byte(keys.SecretAccessKey)
		}
		if err := resources.Update(ctx, &secret); err != nil {
			return fmt.Errorf("update Secret %s: %w", name, err)
		}
	}
	return nil
}

// The controller and Docling must use the same endpoint for signed URLs.
func attachRelays(ctx context.Context, skipDocling bool) error {
	relay, err := os.ReadFile("test/aws-emulator/relay.yaml")
	if err != nil {
		return fmt.Errorf("read test/aws-emulator/relay.yaml: %w", err)
	}
	if _, err := kubectl(ctx, relay, "patch", "deployment", deploymentName, "--type=strategic", "--patch-file=/dev/stdin"); err != nil {
		return fmt.Errorf("patch deployment/%s with emulator relay: %w", deploymentName, err)
	}
	if _, err := kubectl(ctx, nil, "rollout", "status", "deployment/"+deploymentName, "--timeout=300s"); err != nil {
		return fmt.Errorf("wait for deployment/%s rollout: %w", deploymentName, err)
	}
	if skipDocling {
		return nil
	}
	if _, err := kubectl(ctx, nil, "apply", "-f", "test/docling-serve/service.yaml"); err != nil {
		return fmt.Errorf("apply service/docling-serve: %w", err)
	}
	api := strings.NewReplacer("name: manager", "name: api", "AWS_CA_BUNDLE", "REQUESTS_CA_BUNDLE").Replace(string(relay))
	deployment, err := kubectl(ctx, []byte(api), "patch", "--local", "-f", "test/docling-serve/deployment.yaml", "--type=strategic", "--patch-file=/dev/stdin", "-o", "yaml")
	if err != nil {
		return fmt.Errorf("patch deployment/docling-serve with emulator relay: %w", err)
	}
	if _, err := kubectl(ctx, deployment, "apply", "-f", "-"); err != nil {
		return fmt.Errorf("apply deployment/docling-serve: %w", err)
	}
	return nil
}

func testSetup(ctx context.Context, logger logr.Logger, startForward func(string, string), config *envconf.Config) error {
	// The manifests and fixtures use paths relative to the project root.
	if err := os.Chdir("../../"); err != nil {
		return fmt.Errorf("unable to set working directory: %w", err)
	}

	if err := deployController(ctx); err != nil {
		return fmt.Errorf("deploy Kind controller: %w", err)
	}
	logger.Info("Verifying deployment exists...")
	checkCmd := fmt.Sprintf("kubectl get deployment %s -n %s", deploymentName, testNamespace)
	if p := utils.RunCommandContext(ctx, checkCmd); p.Err() != nil {
		return fmt.Errorf("get deployment/%s: %w", deploymentName, p.Err())
	}

	logger.Info("Found deployment", "deployment", deploymentName)

	logger.Info("Waiting for controller-manager deployment to be available...")
	client := config.Client()
	if err := wait.For(
		conditions.New(client.Resources()).DeploymentAvailable(deploymentName, testNamespace),
		wait.WithTimeout(10*time.Minute),
		wait.WithInterval(2*time.Second),
	); err != nil {
		return fmt.Errorf("wait for deployment/%s: %w", deploymentName, err)
	}

	logger.Info("Starting the isolated AWS Emulator")
	if _, err := kubectl(ctx, nil, "apply", "-f", emulatorDeployment, "-f", emulatorService); err != nil {
		return fmt.Errorf("apply aws-emulator Deployment and Service: %w", err)
	}
	if _, err := kubectl(ctx, nil, "rollout", "status", "deployment/aws-emulator", "--timeout=120s"); err != nil {
		return fmt.Errorf("wait for deployment/aws-emulator rollout: %w", err)
	}
	startForward("aws-emulator", "19297:9297")
	if err := configureEmulator(ctx, config); err != nil {
		return fmt.Errorf("configure AWS Emulator: %w", err)
	}
	skipDocling := os.Getenv("SKIP_DOCLING_SETUP")
	if err := attachRelays(ctx, skipDocling == "true"); err != nil {
		return fmt.Errorf("attach AWS Emulator relay: %w", err)
	}
	if skipDocling != "true" {
		logger.Info("Waiting for docling-serve to be ready...")
		if err := wait.For(
			conditions.New(client.Resources()).DeploymentAvailable("docling-serve", testNamespace),
			wait.WithTimeout(10*time.Minute),
			wait.WithInterval(5*time.Second),
		); err != nil {
			return fmt.Errorf("timed out waiting for docling-serve: %w", err)
		}
		logger.Info("Starting port forward", "service", "docling-serve", "ports", "5002:5001")
		startForward("docling-serve", "5002:5001")
	}

	skipOllama := os.Getenv("SKIP_OLLAMA_SETUP")
	if skipOllama != "true" {
		logger.Info("Deploying Ollama embedding service...")
		if p := utils.RunCommandContext(ctx, fmt.Sprintf("kubectl apply -n %s -f test/ollama-embedding/", testNamespace)); p.Err() != nil {
			return fmt.Errorf("failed to deploy ollama-embedding: %w", p.Err())
		}
		logger.Info("Waiting for Ollama to be ready...")
		if err := wait.For(
			conditions.New(client.Resources()).DeploymentAvailable("ollama-embedding", testNamespace),
			wait.WithTimeout(20*time.Minute),
			wait.WithInterval(5*time.Second),
		); err != nil {
			return fmt.Errorf("timed out waiting for ollama-embedding: %w", err)
		}
		logger.Info("Ollama embedding service deployed successfully")

		cmd := fmt.Sprintf(
			"kubectl get pods -n %s -l app=ollama-embedding -o jsonpath='{.items[0].metadata.name}'",
			testNamespace,
		)
		p := utils.RunCommandContext(ctx, cmd)
		if p.Err() != nil {
			return fmt.Errorf("failed to get pod name: %v", p.Err())
		}
		podName := strings.Trim(p.Result(), "'")
		logger.Info("Found Ollama pod", "pod", podName)

		// Pull model with 20-minute timeout
		logger.Info("Pulling nomic-embed-text model (this may take several minutes)...")
		ctx, cancel := context.WithTimeout(ctx, 20*time.Minute)
		defer cancel()

		pullCmd := exec.CommandContext(ctx, "kubectl", "exec", "-n", testNamespace, podName, "--", "ollama", "pull", "nomic-embed-text:latest")
		if output, err := pullCmd.CombinedOutput(); err != nil {
			return fmt.Errorf("failed to pull model: %v, output: %s", err, string(output))
		}
		logger.Info("Model pulled successfully")

		// Copy model to create alias
		logger.Info("Creating model alias...")
		copyCmd := exec.Command("kubectl", "exec", "-n", testNamespace, podName, "--", "ollama", "cp", "nomic-embed-text:latest", "nomic-ai/nomic-embed-text-v1.5")
		if output, err := copyCmd.CombinedOutput(); err != nil {
			return fmt.Errorf("failed to copy model: %v, output: %s", err, string(output))
		}
		logger.Info("Ollama embedding service is successfully set up")
	}

	// get ControllerConfig from utils/utils_function.go
	controllerConfig := operatorUtils.GetControllerConfigResource()
	if endpoint := os.Getenv("E2E_DOCLING_URL"); skipDocling == "true" && endpoint != "" {
		controllerConfig.Spec.DoclingServeURL = endpoint
	}
	if endpoint := os.Getenv("E2E_NOMIC_ENDPOINT"); skipOllama == "true" && endpoint != "" {
		controllerConfig.Spec.NomicEndpoint = endpoint
	}
	if err := config.Client().Resources().Create(ctx, controllerConfig); err != nil {
		return fmt.Errorf("failed to apply ControllerConfig: %w", err)
	}

	skipConfigReady := os.Getenv("SKIP_CONTROLLER_CONFIG_READY")
	if skipConfigReady == "true" {
		return nil
	}
	logger.Info("Waiting for ControllerConfig to be healthy (ConfigReady=true)...")
	// A previous manager's leader lease can last 137 seconds after a restart.
	configWaitCmd := fmt.Sprintf(
		"kubectl wait --for=condition=ConfigReady=true controllerconfigs.operator.dataverse.redhat.com/controllerconfig -n %s --timeout=4m",
		testNamespace,
	)
	if p := utils.RunCommandContext(ctx, configWaitCmd); p.Err() != nil {
		return fmt.Errorf("failed to meet condition for ControllerConfig: %w", p.Err())
	}
	logger.Info("ControllerConfig is healthy")
	return nil
}

func testCleanup(ctx context.Context, logger logr.Logger) error {
	logger.Info("cleaning up test environment ...")
	errorList := []error{}

	commandList := []string{
		"kubectl delete -k config/deploy --ignore-not-found=true",
		fmt.Sprintf("kubectl delete secret operator-secret pipeline-secret -n %s --ignore-not-found=true", testNamespace),
		fmt.Sprintf("kubectl delete configmap aws-emulator-ca -n %s --ignore-not-found=true", testNamespace),
		fmt.Sprintf("kubectl delete controllerconfigs.operator.dataverse.redhat.com controllerconfig -n %s --ignore-not-found=true", testNamespace),
		fmt.Sprintf("kubectl delete -f %s -f %s -n %s --ignore-not-found=true", emulatorDeployment, emulatorService, testNamespace),
		fmt.Sprintf("kubectl delete -f test/docling-serve/ -n %s --ignore-not-found=true", testNamespace),
		fmt.Sprintf("kubectl delete -f test/ollama-embedding/ -n %s --ignore-not-found=true", testNamespace),
		"kubectl delete -k config/crd --ignore-not-found=true",
	}
	for _, command := range commandList {
		if p := utils.RunCommandContext(ctx, command); p.Err() != nil {
			errorList = append(errorList, fmt.Errorf("failed to run command: %s: %s", command, p.Err()))
		}
	}

	if len(errorList) > 0 {
		return fmt.Errorf("failed to cleanup test environment: %v", errorList)
	}
	return nil
}

func TestEmulatorAccountValidation(t *testing.T) {
	local, unexpected := "000000000000", "123456789012"
	for _, tc := range []struct {
		name    string
		account *string
		wantErr string
	}{
		{"accept local emulator account", &local, ""},
		{"reject unexpected STS account", &unexpected, "unexpected AWS account"},
		{"reject missing STS account", nil, "unexpected AWS account"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ready, err := checkEmulatorAccount(tc.account)
			if tc.wantErr == "" {
				if err != nil || !ready {
					t.Fatalf("expected ready emulator, got ready=%t err=%v", ready, err)
				}
				return
			}
			if ready || err == nil || err.Error() != tc.wantErr {
				t.Fatalf("expected rejection with %q, got ready=%t err=%v", tc.wantErr, ready, err)
			}
		})
	}
}

func TestControllerDeploymentRequiresImage(t *testing.T) {
	for _, tc := range []struct {
		name  string
		unset bool
	}{
		{"reject unset IMG before running kubectl", true},
		{"reject empty IMG before running kubectl", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("IMG", "")
			if tc.unset {
				if err := os.Unsetenv("IMG"); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("PATH", t.TempDir())
			const want = "IMG must name the controller image loaded in Kind"
			if err := deployController(t.Context()); err == nil || err.Error() != want {
				t.Fatalf("expected %q, got %v", want, err)
			}
		})
	}
}
