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
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	operatorUtils "github.com/redhat-data-and-ai/unstructured-data-controller/test/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apimachinerywait "k8s.io/apimachinery/pkg/util/wait"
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
	// Isolate this process from the user's real AWS credentials and profiles.
	for _, entry := range os.Environ() {
		if name, _, _ := strings.Cut(entry, "="); strings.HasPrefix(name, "AWS_") {
			_ = os.Unsetenv(name)
		}
	}
	_ = os.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	_ = os.Setenv("AWS_SHARED_CREDENTIALS_FILE", os.DevNull)
	_ = os.Setenv("AWS_CONFIG_FILE", os.DevNull)
	testenv = env.New()
	forwardCtx, cancel := context.WithCancel(context.Background())
	var forwards sync.WaitGroup
	startForward := func(name, ports string) {
		forwards.Go(func() { forwardService(forwardCtx, name, ports) })
	}
	stopForwards := func() {
		cancel()
		forwards.Wait()
	}

	kindClusterName = os.Getenv("KIND_CLUSTER")
	skipClusterSetup := os.Getenv("SKIP_CLUSTER_SETUP")
	skipClusterCleanup := os.Getenv("SKIP_CLUSTER_CLEANUP")
	if kindClusterName == "" {
		log.Fatal("KIND_CLUSTER must name a disposable Kind cluster")
	}
	cleanupRequired := os.Getenv("SKIP_TEST_CLEANUP") != "true"

	testenv.Setup(
		func(ctx context.Context, config *envconf.Config) (context.Context, error) {
			// Register custom API scheme
			if err := v1alpha1.AddToScheme(config.Client().Resources().GetScheme()); err != nil {
				log.Fatalf("Failed to register v1alpha1 scheme: %s", err)
			}

			if skipClusterSetup != "true" {
				kindCluster := kind.NewCluster(kindClusterName)
				log.Printf("Creating new kind cluster with name: %s", kindClusterName)
				envFuncs := []env.Func{
					envfuncs.CreateCluster(kindCluster, kindClusterName),
					envfuncs.CreateNamespace(testNamespace),
				}
				for _, envFunc := range envFuncs {
					if _, err := envFunc(ctx, config); err != nil {
						log.Fatalf("Failed to create kind cluster: %s", err)
					}
				}
			}

			current, err := exec.CommandContext(ctx, "kubectl", "config", "current-context").Output()
			if err != nil || strings.TrimSpace(string(current)) != "kind-"+kindClusterName {
				log.Fatal("kubectl context must match the disposable KIND_CLUSTER")
			}
			if err := testSetup(ctx, startForward, config); err != nil {
				stopForwards()
				if cleanupRequired {
					_ = testCleanup(ctx)
				}
				log.Fatalf("failed to setup test environment: %s", err)
			}
			return ctx, nil
		},
	)

	testenv.Finish(
		func(ctx context.Context, _ *envconf.Config) (context.Context, error) {
			stopForwards()
			log.Println("finishing tests, cleaning cluster ...")
			if cleanupRequired {
				if err := testCleanup(ctx); err != nil {
					log.Printf("failed to cleanup test environment: %s", err)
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
func forwardService(ctx context.Context, name, ports string) {
	for ctx.Err() == nil {
		cmd := exec.CommandContext(ctx, "kubectl", "port-forward", "--address=127.0.0.1",
			"-n", testNamespace, "service/"+name, ports)
		err := cmd.Run()
		if ctx.Err() != nil {
			return
		}
		log.Printf("port forward for %s ended (%v), retrying", name, err)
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
	if _, err := kubectl(ctx, nil, "apply", "--server-side", "-k", "config/crd"); err != nil {
		return err
	}
	rendered, err := kubectl(ctx, nil, "kustomize", "config/deploy")
	if err != nil {
		return err
	}
	image := os.Getenv("IMG")
	if image == "" {
		return fmt.Errorf("IMG must name the controller image loaded in Kind")
	}
	manifest := strings.Replace(string(rendered), "- ReadWriteOncePod", "- ReadWriteOnce", 1)
	const managerImage = "image: ghcr.io/redhat-data-and-ai/unstructured-data-controller:latest"
	if !strings.Contains(manifest, managerImage) {
		return fmt.Errorf("controller image missing from config/deploy")
	}
	manifest = strings.Replace(manifest, managerImage, "image: "+image, 1)
	_, err = kubectl(ctx, []byte(manifest), "apply", "-f", "-")
	return err
}

// Trust only the current test pod's CA and copy its temporary credentials
// into the test Secrets without passing key values as command arguments.
func configureEmulator(ctx context.Context, config *envconf.Config) error {
	const home = "/home/emulator/.aws/emulator/9297/"
	ca, err := kubectl(ctx, nil, "exec", "deployment/aws-emulator", "--", "cat", home+"ca.pem")
	if err != nil {
		return err
	}
	credentials, err := kubectl(ctx, nil, "exec", "deployment/aws-emulator", "--", "cat", home+"emulator_credentials")
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "udc-e2e-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "credentials")
	if err := os.WriteFile(path, credentials, 0600); err != nil {
		return err
	}

	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithSharedCredentialsFiles([]string{path}),
		awsconfig.WithSharedConfigFiles([]string{}),
		awsconfig.WithCustomCABundle(bytes.NewReader(ca)),
		awsconfig.WithBaseEndpoint(hostEmulatorEndpoint),
		awsconfig.WithRegion("us-east-1"))
	if err != nil {
		return err
	}
	keys, err := cfg.Credentials.Retrieve(ctx)
	if err != nil {
		return err
	}
	// The first request can race the loopback port forward.
	stsClient := sts.NewFromConfig(cfg)
	if err := apimachinerywait.PollUntilContextTimeout(ctx, time.Second, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		identity, err := stsClient.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
		if err != nil {
			return false, nil
		}
		if identity.Account == nil || *identity.Account != "000000000000" {
			return false, fmt.Errorf("unexpected AWS account")
		}
		return true, nil
	}); err != nil {
		return fmt.Errorf("verify AWS Emulator identity: %w", err)
	}

	resources := config.Client().Resources(testNamespace)
	if err := resources.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "aws-emulator-ca", Namespace: testNamespace},
		Data:       map[string]string{"ca.pem": string(ca)},
	}); err != nil {
		return err
	}
	if _, err := kubectl(ctx, nil, "apply", "-f", "test/resources/unstructured/unstructured-secret.yaml"); err != nil {
		return err
	}
	for name, prefixes := range map[string][]string{
		"operator-secret": {"FILE_STORE_AWS_"},
		"pipeline-secret": {"SOURCE_S3_", "DESTINATION_S3_"},
	} {
		var secret corev1.Secret
		if err := resources.Get(ctx, name, testNamespace, &secret); err != nil {
			return err
		}
		for _, prefix := range prefixes {
			secret.Data[prefix+"ACCESS_KEY_ID"] = []byte(keys.AccessKeyID)
			secret.Data[prefix+"SECRET_ACCESS_KEY"] = []byte(keys.SecretAccessKey)
		}
		if err := resources.Update(ctx, &secret); err != nil {
			return err
		}
	}
	return nil
}

// The controller and Docling must use the same endpoint for signed URLs.
func attachRelays(ctx context.Context, skipDocling bool) error {
	relay, err := os.ReadFile("test/aws-emulator/relay.yaml")
	if err != nil {
		return err
	}
	if _, err := kubectl(ctx, relay, "patch", "deployment", deploymentName, "--type=strategic", "--patch-file=/dev/stdin"); err != nil {
		return err
	}
	if _, err := kubectl(ctx, nil, "rollout", "status", "deployment/"+deploymentName, "--timeout=300s"); err != nil {
		return err
	}
	if skipDocling {
		return nil
	}
	if _, err := kubectl(ctx, nil, "apply", "-f", "test/docling-serve/service.yaml"); err != nil {
		return err
	}
	api := strings.NewReplacer("name: manager", "name: api", "AWS_CA_BUNDLE", "REQUESTS_CA_BUNDLE").Replace(string(relay))
	deployment, err := kubectl(ctx, []byte(api), "patch", "--local", "-f", "test/docling-serve/deployment.yaml", "--type=strategic", "--patch-file=/dev/stdin", "-o", "yaml")
	if err != nil {
		return err
	}
	_, err = kubectl(ctx, deployment, "apply", "-f", "-")
	return err
}

func testSetup(ctx context.Context, startForward func(string, string), config *envconf.Config) error {
	// The manifests and fixtures use paths relative to the project root.
	if err := os.Chdir("../../"); err != nil {
		log.Printf("Unable to set working directory: %s", err)
		return err
	}

	if err := deployController(ctx); err != nil {
		return fmt.Errorf("deploy Kind controller: %w", err)
	}
	log.Println("Verifying deployment exists...")
	checkCmd := fmt.Sprintf("kubectl get deployment %s -n %s", deploymentName, testNamespace)
	if p := utils.RunCommandContext(ctx, checkCmd); p.Err() != nil {
		log.Printf("Deployment not found: %s", p.Err())
		return p.Err()
	}

	log.Printf("Deployment %s found in namespace %s", deploymentName, testNamespace)

	log.Println("Waiting for controller-manager deployment to be available...")
	client := config.Client()
	if err := wait.For(
		conditions.New(client.Resources()).DeploymentAvailable(deploymentName, testNamespace),
		wait.WithTimeout(10*time.Minute),
		wait.WithInterval(2*time.Second),
	); err != nil {
		log.Printf("Timed out waiting for deployment: %s", err)
		return err
	}

	log.Println("Starting the isolated AWS Emulator")
	if _, err := kubectl(ctx, nil, "apply", "-f", emulatorDeployment, "-f", emulatorService); err != nil {
		return err
	}
	if _, err := kubectl(ctx, nil, "rollout", "status", "deployment/aws-emulator", "--timeout=120s"); err != nil {
		return err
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
		log.Println("Waiting for docling-serve to be ready...")
		if err := wait.For(
			conditions.New(client.Resources()).DeploymentAvailable("docling-serve", testNamespace),
			wait.WithTimeout(10*time.Minute),
			wait.WithInterval(5*time.Second),
		); err != nil {
			log.Printf("Timed out waiting for docling-serve: %s", err)
			return err
		}
		log.Println("Port-forwarding docling-serve to localhost:5002")
		startForward("docling-serve", "5002:5001")
	}

	skipOllama := os.Getenv("SKIP_OLLAMA_SETUP")
	if skipOllama != "true" {
		log.Println("Deploying Ollama embedding service...")
		if p := utils.RunCommandContext(ctx, fmt.Sprintf("kubectl apply -n %s -f test/ollama-embedding/", testNamespace)); p.Err() != nil {
			log.Printf("Failed to deploy ollama-embedding: %s", p.Err())
			return p.Err()
		}
		log.Println("Waiting for Ollama to be ready...")
		if err := wait.For(
			conditions.New(client.Resources()).DeploymentAvailable("ollama-embedding", testNamespace),
			wait.WithTimeout(20*time.Minute),
			wait.WithInterval(5*time.Second),
		); err != nil {
			log.Printf("Timed out waiting for ollama-embedding: %s", err)
			return err
		}
		log.Println("Ollama embedding service deployed successfully")

		cmd := fmt.Sprintf(
			"kubectl get pods -n %s -l app=ollama-embedding -o jsonpath='{.items[0].metadata.name}'",
			testNamespace,
		)
		p := utils.RunCommandContext(ctx, cmd)
		if p.Err() != nil {
			return fmt.Errorf("failed to get pod name: %v", p.Err())
		}
		podName := strings.Trim(p.Result(), "'")
		log.Printf("Successfully retrieved Ollama pod name: %s", podName)

		// Pull model with 20-minute timeout
		log.Println("Pulling nomic-embed-text model (this may take several minutes)...")
		ctx, cancel := context.WithTimeout(ctx, 20*time.Minute)
		defer cancel()

		pullCmd := exec.CommandContext(ctx, "kubectl", "exec", "-n", testNamespace, podName, "--", "ollama", "pull", "nomic-embed-text:latest")
		if output, err := pullCmd.CombinedOutput(); err != nil {
			return fmt.Errorf("failed to pull model: %v, output: %s", err, string(output))
		}
		log.Println("Model pulled successfully")

		// Copy model to create alias
		log.Println("Creating model alias...")
		copyCmd := exec.Command("kubectl", "exec", "-n", testNamespace, podName, "--", "ollama", "cp", "nomic-embed-text:latest", "nomic-ai/nomic-embed-text-v1.5")
		if output, err := copyCmd.CombinedOutput(); err != nil {
			return fmt.Errorf("failed to copy model: %v, output: %s", err, string(output))
		}
		log.Println("Ollama embedding service is successfully set up")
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
		log.Printf("failed to apply ControllerConfig: %s", err)
		return err
	}

	skipConfigReady := os.Getenv("SKIP_CONTROLLER_CONFIG_READY")
	if skipConfigReady == "true" {
		return nil
	}
	log.Println("Waiting for ControllerConfig to be healthy (ConfigReady=true)...")
	// A previous manager's leader lease can last 137 seconds after a restart.
	configWaitCmd := fmt.Sprintf(
		"kubectl wait --for=condition=ConfigReady=true controllerconfigs.operator.dataverse.redhat.com/controllerconfig -n %s --timeout=4m",
		testNamespace,
	)
	if p := utils.RunCommandContext(ctx, configWaitCmd); p.Err() != nil {
		log.Printf("failed to meet condition for ControllerConfig: %s", p.Err())
		return p.Err()
	}
	log.Println("ControllerConfig is healthy")
	return nil
}

func testCleanup(ctx context.Context) error {
	log.Println("cleaning up test environment ...")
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
