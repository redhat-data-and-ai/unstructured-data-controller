# Setting up the Unstructured Data Controller

Run the controller locally and manage the pipeline in your Kubernetes cluster.

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/), Go and Make
- A local Kubernetes cluster ([Kind](https://kind.sigs.k8s.io/)) and `kubectl`
- [Docling Serve](https://github.com/docling-project/docling-serve) installed with `pip install "docling-serve[ui]"`
- [Ollama](https://ollama.com/) for embedding models
- [AWS Emulator setup](setup-aws-emulator.md) for local S3 and SQS

Run these commands from the project root in the terminal you used to set up AWS Emulator.

## 1. Create namespace

For a new cluster, run `kind create cluster --name udc`. Check that `kubectl config current-context` shows `kind-udc`.

```bash
kubectl create namespace unstructured-controller-namespace
```

## 2. Run Docling locally

Open a separate terminal, [configure Docling](setup-aws-emulator.md#configure-docling), then start it in that terminal.

```bash
docling-serve run --enable-ui
```

## 3. Run Ollama locally

If Ollama Desktop is already running, skip this command. Otherwise, run it in a separate terminal.

```bash
ollama serve
```

In the original terminal, prepare the embedding model.

```bash
ollama pull nomic-embed-text:latest
ollama cp nomic-embed-text:latest nomic-ai/nomic-embed-text-v1.5
```

## 4. Create secrets

```bash
kubectl apply -f config/samples/unstructured-secret.yaml -n unstructured-controller-namespace
```

This creates `operator-secret` and `pipeline-secret`. [Add the emulator credentials](setup-aws-emulator.md#supply-the-emulator-credentials) before continuing.

## 5. Set up the local cache directory

```bash
mkdir -p tmp/cache/
```

## 6. Run the controller

```bash
make install  # install CRDs
make run      # run controller locally
```

If macOS blocks a tool in `bin/` with `Killed: 9`, run `export LOCALBIN="$PWD/tmp/bin"` and retry both commands. Make will install fresh copies there.

## 7. Create the ControllerConfig

Keep the controller running and open a new terminal in the project root.

```bash
kubectl apply -f config/samples/operator_v1alpha1_controllerconfig.yaml -n unstructured-controller-namespace
kubectl get controllerconfig controllerconfig -n unstructured-controller-namespace -o yaml
```

Check that `ConfigReady` has `status: "True"`.

## 8. Create the UnstructuredDataPipeline

```bash
kubectl apply -f config/samples/operator_v1alpha1_unstructureddatapipeline.yaml -n unstructured-controller-namespace
```

The pipeline creates all five stage resources automatically.

For Google Drive, use `config/samples/operator_v1alpha1_unstructureddatapipeline_gdrive.yaml`. See [Crawl Google Drive as a Workspace user](google-drive-workspace-user.md) for shared drives.

## Verifying

```bash
kubectl get unstructureddatapipeline -n unstructured-controller-namespace -o wide
kubectl get sourcecrawler -n unstructured-controller-namespace -o wide
kubectl get documentprocessor -n unstructured-controller-namespace -o wide
kubectl get chunksgenerator -n unstructured-controller-namespace -o wide
kubectl get vectorembeddingsgenerator -n unstructured-controller-namespace -o wide
kubectl get destinationsyncer -n unstructured-controller-namespace -o wide
```

To test the pipeline, [configure the CLI in this new terminal](setup-aws-emulator.md#configure-the-cli) and [upload a sample file](creating-sample-file.md).
