# Unstructured Data Controller with AWS Emulator

Simple guide to get the Unstructured Data Controller up and running using [AWS Emulator](setup-aws-emulator.md) for local development and testing.

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) (or Podman with Docker socket)
- Kubernetes cluster (or Kind for local dev)
- [AWS CLI](https://aws.amazon.com/cli/) v2
- [Docling-server](https://github.com/docling-project/docling-serve) using `pip install "docling-serve[ui]"`
- [Ollama](https://ollama.com/) for embedding models
- `kubectl` and access to a Kubernetes cluster where the unstructured-data-controller is deployed

### 1. Create Namespace

```bash
kubectl create namespace unstructured-controller-namespace
```

Then follow [Setup AWS Emulator](setup-aws-emulator.md). Keep its port-forward running.

## 2. Run docling locally

Docling refuses to fetch private addresses unless they are allowlisted. The controller hands it a file URL on `127.0.0.1:4566`.

```bash
export DOCLINGCORE_ALLOWED_PRIVATE_IPS='["127.0.0.1"]'
docling-serve run --enable-ui
```

## 3. Run Ollama locally

```bash
ollama serve
ollama pull nomic-embed-text:latest
ollama cp nomic-embed-text:latest nomic-ai/nomic-embed-text-v1.5
```

### 4. Create secrets

The controller and pipeline stages each reference their own secrets. Create them:

```bash
kubectl apply -f config/samples/unstructured-secret.yaml -n unstructured-controller-namespace
```

This creates:
- `operator-secret` — filestore S3 credentials + docling key (used by ControllerConfig)
- `source-aws-creds` — source S3 credentials (used by SourceCrawler)
- `dest-aws-creds` — destination S3 credentials (used by DestinationSyncer)
- `embedding-api-creds` — embedding model endpoint + API key (used by VectorEmbeddingsGenerator)

### 5. Setup local cache directory

```bash
mkdir -p tmp/cache/
```

### 6. Deploy Controller

```bash
make install  # install CRDs
make run      # run controller locally
```

## 7. Create the ControllerConfig

The ControllerConfig sets up operator-level infrastructure (filestore, docling, concurrency limits). `doclingServeURL` is `http://127.0.0.1:5001` because `make run` and `docling-serve` are both on this machine. `nomicEndpoint` is `http://127.0.0.1:11434/v1/embeddings` for the local Ollama server:

```bash
kubectl apply -f config/samples/operator_v1alpha1_controllerconfig.yaml -n unstructured-controller-namespace
```

Verify it's healthy:

```bash
kubectl get controllerconfig controllerconfig -o yaml
```

The status should show `ConfigReady` with `status: "True"`.

## 8. Create the UnstructuredDataPipeline

```bash
kubectl apply -f config/samples/operator_v1alpha1_unstructureddatapipeline.yaml -n unstructured-controller-namespace
```

This creates the pipeline and all stage CRs automatically. Each stage watches its upstream dependencies and processes files as they appear.

To crawl Google Drive, start from `config/samples/operator_v1alpha1_unstructureddatapipeline_gdrive.yaml` instead. To crawl as a Google Workspace user rather than a service account, for example for Shared Drives closed to outside sharing, see [Crawl Google Drive as a Workspace user](google-drive-workspace-user.md).

## Verifying

Check pipeline and stage statuses:

```bash
kubectl get unstructureddatapipeline -n unstructured-controller-namespace -o wide
kubectl get sourcecrawler -n unstructured-controller-namespace -o wide
kubectl get documentprocessor -n unstructured-controller-namespace -o wide
kubectl get chunksgenerator -n unstructured-controller-namespace -o wide
kubectl get vectorembeddingsgenerator -n unstructured-controller-namespace -o wide
kubectl get destinationsyncer -n unstructured-controller-namespace -o wide
```
