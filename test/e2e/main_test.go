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
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	operatorUtils "github.com/redhat-data-and-ai/unstructured-data-controller/test/utils"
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
	// Port-forward of the emulator Service. Pods use http://aws-emulator:4566.
	emulatorURL = "http://localhost:4566"
)

const (
	testNamespace          = "unstructured-controller-namespace"
	deploymentName         = "unstructured-controller-manager"
	unstructuredSecretName = "unstructured-secret"
)

func TestMain(m *testing.M) {
	testenv = env.New()
	runningProcesses := []exec.Cmd{}

	kindClusterName = os.Getenv("KIND_CLUSTER")
	skipClusterSetup := os.Getenv("SKIP_CLUSTER_SETUP")
	skipClusterCleanup := os.Getenv("SKIP_CLUSTER_CLEANUP")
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

			if err := testSetup(ctx, &runningProcesses, config); err != nil {
				if cleanupRequired {
					_ = testCleanup(ctx, config, &runningProcesses)
				}
				log.Fatalf("failed to setup test environment: %s", err)
			}
			return ctx, nil
		},
	)

	testenv.Finish(
		func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
			log.Println("finishing tests, cleaning cluster ...")
			if cleanupRequired {
				if err := testCleanup(ctx, cfg, &runningProcesses); err != nil {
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

	os.Exit(testenv.Run(m))
}

// deployControllerImage applies the controller manifests with image, without
// editing config/deploy/kustomization.yaml in the repository.
func deployControllerImage(ctx context.Context, image, namespace string) error {
	root, err := os.Getwd()
	if err != nil {
		return err
	}
	tmp, err := os.MkdirTemp("", "udc-deploy-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)

	copyConfig := exec.CommandContext(ctx, "cp", "-a", "config", filepath.Join(tmp, "config"))
	if out, copyErr := copyConfig.CombinedOutput(); copyErr != nil {
		return fmt.Errorf("copy deploy config: %w: %s", copyErr, out)
	}

	kustomize := filepath.Join(root, "bin", "kustomize")
	deployDir := filepath.Join(tmp, "config", "deploy")
	editImage := exec.CommandContext(ctx, kustomize, "edit", "set", "image", "controller="+image)
	editImage.Dir = deployDir
	if out, editErr := editImage.CombinedOutput(); editErr != nil {
		return fmt.Errorf("set controller image: %w: %s", editErr, out)
	}
	editNamespace := exec.CommandContext(ctx, kustomize, "edit", "set", "namespace", namespace)
	editNamespace.Dir = deployDir
	if out, editErr := editNamespace.CombinedOutput(); editErr != nil {
		return fmt.Errorf("set deploy namespace: %w: %s", editErr, out)
	}

	build := exec.CommandContext(ctx, kustomize, "build", deployDir)
	apply := exec.CommandContext(ctx, "kubectl", "apply", "-f", "-")
	apply.Stdin, err = build.StdoutPipe()
	if err != nil {
		return err
	}
	var stderr strings.Builder
	build.Stderr = &stderr
	apply.Stderr = &stderr
	if err = build.Start(); err != nil {
		return err
	}
	if err = apply.Start(); err != nil {
		return err
	}
	if err = build.Wait(); err != nil {
		return fmt.Errorf("kustomize build: %w: %s", err, stderr.String())
	}
	if err = apply.Wait(); err != nil {
		return fmt.Errorf("kubectl apply: %w: %s", err, stderr.String())
	}
	return nil
}

func testSetup(ctx context.Context, runningProcesses *[]exec.Cmd, config *envconf.Config) error {
	// change dir for Makefile or it will fail
	if err := os.Chdir("../../"); err != nil {
		log.Printf("Unable to set working directory: %s", err)
		return err
	}

	image := os.Getenv("IMG")
	if image == "" {
		return fmt.Errorf("IMG environment variable is required")
	}

	log.Println("Install CRDs ...")
	installCRDCommand := "make install"
	if p := utils.RunCommandContext(ctx, installCRDCommand); p.Err() != nil {
		log.Printf("Failed to install CRDs: %s", p.Err())
		return p.Err()
	}

	log.Println("Deploying operator with CRDs installed...")
	// Edit a copy. make deploy rewrites config/deploy/kustomization.yaml.
	if err := deployControllerImage(ctx, image, testNamespace); err != nil {
		log.Printf("Failed to deploy operator: %s", err)
		return err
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

	log.Println("Creating consolidated unstructured secret")

	envsubstCmd := fmt.Sprintf("sh -c 'envsubst < test/resources/unstructured/unstructured-secret.yaml | kubectl apply -n %s -f -'", testNamespace)
	if p := utils.RunCommandContext(ctx, envsubstCmd); p.Err() != nil {
		log.Printf("Failed to substitute unstructured secret")
		return fmt.Errorf("secret substitution failed")
	}

	log.Println("Unstructured secret created successfully")

	skipEmulator := os.Getenv("SKIP_AWS_EMULATOR_SETUP")
	if skipEmulator != "true" {
		log.Println("Deploying AWS Emulator...")
		applyEmulator := fmt.Sprintf("kubectl apply -n %s -f test/aws-emulator/aws-emulator.yaml", testNamespace)
		if p := utils.RunCommandContext(ctx, applyEmulator); p.Err() != nil {
			log.Printf("Failed to deploy AWS Emulator: %s", p.Err())
			return p.Err()
		}
		log.Println("Checking AWS Emulator deployment status...")
		utils.RunCommandContext(ctx, fmt.Sprintf("kubectl get pods -n %s -l app=aws-emulator", testNamespace))
		log.Println("Waiting for AWS Emulator to be ready...")
		if err := wait.For(
			conditions.New(client.Resources()).DeploymentAvailable("aws-emulator", testNamespace),
			wait.WithTimeout(10*time.Minute),
			wait.WithInterval(5*time.Second),
		); err != nil {
			log.Printf("Timed out waiting for AWS Emulator: %s", err)
			return err
		}
		log.Println("Port-forwarding AWS Emulator to localhost:4566")
		pf := exec.Command("kubectl", "port-forward", "-n", testNamespace, "services/aws-emulator", "4566:4566")
		pf.Stdout = os.Stdout
		pf.Stderr = os.Stderr
		if err := pf.Start(); err != nil {
			log.Printf("failed to port-forward AWS Emulator: %s", err)
			return err
		}
		*runningProcesses = append(*runningProcesses, *pf)
	}

	skipDocling := os.Getenv("SKIP_DOCLING_SETUP")
	if skipDocling != "true" {
		log.Println("Deploying docling-serve...")
		if p := utils.RunCommandContext(ctx, fmt.Sprintf("kubectl apply -n %s -f test/docling-serve/", testNamespace)); p.Err() != nil {
			log.Printf("Failed to deploy docling-serve: %s", p.Err())
			return p.Err()
		}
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
		pf := exec.Command("kubectl", "port-forward", "-n", testNamespace, "services/docling-serve", "5002:5001")
		pf.Stdout = os.Stdout
		pf.Stderr = os.Stderr
		if err := pf.Start(); err != nil {
			log.Printf("failed to port-forward docling-serve: %s", err)
			return err
		}
		*runningProcesses = append(*runningProcesses, *pf)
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

		pullCmd := exec.CommandContext(ctx, "kubectl", "exec", "-n", testNamespace, podName, "--", "ollama", "pull", "nomic-embed-text:v1.5")
		if output, err := pullCmd.CombinedOutput(); err != nil {
			return fmt.Errorf("failed to pull model: %v, output: %s", err, string(output))
		}
		log.Println("Model pulled successfully")

		// Copy model to create alias
		log.Println("Creating model alias...")
		copyCmd := exec.Command("kubectl", "exec", "-n", testNamespace, podName, "--", "ollama", "cp", "nomic-embed-text:v1.5", "nomic-ai/nomic-embed-text-v1.5")
		if output, err := copyCmd.CombinedOutput(); err != nil {
			return fmt.Errorf("failed to copy model: %v, output: %s", err, string(output))
		}
		log.Println("Ollama embedding service is successfully set up")
	}

	// get ControllerConfig from utils/utils_function.go
	controllerConfig := operatorUtils.GetControllerConfigResource()
	if err := config.Client().Resources().Create(ctx, controllerConfig); err != nil {
		log.Printf("failed to apply ControllerConfig: %s", err)
		return err
	}

	skipConfigReady := os.Getenv("SKIP_CONTROLLER_CONFIG_READY")
	if skipConfigReady == "true" {
		return nil
	}
	log.Println("Waiting for ControllerConfig to be healthy (ConfigReady=true)...")
	configWaitCmd := fmt.Sprintf(
		"kubectl wait --for=condition=ConfigReady=true controllerconfigs.operator.dataverse.redhat.com/controllerconfig -n %s --timeout=2m",
		testNamespace,
	)
	if p := utils.RunCommandContext(ctx, configWaitCmd); p.Err() != nil {
		log.Printf("failed to meet condition for ControllerConfig: %s", p.Err())
		return p.Err()
	}
	log.Println("ControllerConfig is healthy")
	return nil
}

func testCleanup(ctx context.Context, _ *envconf.Config, runningProcesses *[]exec.Cmd) error {
	log.Println("cleaning up test environment ...")
	errorList := []error{}

	commandList := []string{
		"make undeploy ignore-not-found=true",
		fmt.Sprintf("kubectl delete secret %s -n %s --ignore-not-found=true", unstructuredSecretName, testNamespace),
		fmt.Sprintf("kubectl delete controllerconfigs.operator.dataverse.redhat.com controllerconfig -n %s --ignore-not-found=true", testNamespace),
		fmt.Sprintf("kubectl delete -f test/aws-emulator/aws-emulator.yaml -n %s --ignore-not-found=true", testNamespace),
		fmt.Sprintf("kubectl delete -f test/docling-serve/ -n %s --ignore-not-found=true", testNamespace),
		fmt.Sprintf("kubectl delete -f test/ollama-embedding/ -n %s --ignore-not-found=true", testNamespace),
		"make uninstall",
	}
	for _, command := range commandList {
		if p := utils.RunCommandContext(ctx, command); p.Err() != nil {
			errorList = append(errorList, fmt.Errorf("failed to run command: %s: %s", command, p.Err()))
		}
	}

	for _, process := range *runningProcesses {
		if killErr := process.Process.Kill(); killErr != nil {
			errorList = append(errorList, killErr)
		}
	}

	if len(errorList) > 0 {
		return fmt.Errorf("failed to cleanup test environment: %v", errorList)
	}
	return nil
}
