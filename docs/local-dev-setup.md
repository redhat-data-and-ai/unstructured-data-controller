# Local development in one command

`make local-dev-setup` runs the steps from [Setting up AWS Emulator](setup-aws-emulator.md), [Unstructured Data Controller with AWS Emulator](setup-unstructured-controller.md) and the [Quick Start Guide](creating-sample-file.md) for you.

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/), [Kind](https://kind.sigs.k8s.io/) and `kubectl`
- Go, see `go.mod` for the version
- [AWS CLI](https://aws.amazon.com/cli/) v2
- [Docling Serve](https://github.com/docling-project/docling-serve), installed with `pip install "docling-serve[ui]"`
- [Ollama](https://ollama.com/)
- Free local ports 4566 (AWS Emulator), 5001 (Docling) and 8081 (controller health probe)

## Set up and run

From the repository root:

```bash
make local-dev-setup
```

This command:

1. Creates the Kind cluster `unstructured-data-controller`, or reuses it if it exists, then creates the namespace and installs the CRDs.
2. Starts the AWS Emulator in the cluster, forwards it to `http://127.0.0.1:4566` and creates the S3 buckets.
3. Starts Docling on port 5001, plus Ollama if it isn't already running, and pulls the embedding model.
4. Applies the sample secrets, ControllerConfig and pipeline, and uploads `minimal-document.pdf` to the source bucket.
5. Runs the controller in the foreground with `make run`.

Press Ctrl+C to stop the controller and the services the command started. Their logs are `tmp/docling.log`, `tmp/ollama.log` and `tmp/port-forward.log`. Run the command again to start back up. It reuses the cluster.

Each run clears `tmp/cache/`, the controller's local copy of the data storage bucket, so files from an earlier emulator can't make stages skip work.

## Check the result

In another terminal:

```bash
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1 AWS_ENDPOINT_URL=http://127.0.0.1:4566

kubectl get unstructureddatapipeline,sourcecrawler,documentprocessor,chunksgenerator,vectorembeddingsgenerator,destinationsyncer \
  -n unstructured-controller-namespace
aws s3 ls s3://output-bucket/processed/stages/embed/
```

With no SQS queue, the crawler lists the bucket every 2 minutes. The embedding can take a few minutes to appear.

## Clean up

```bash
make local-dev-cleanup
```

This deletes the Kind cluster `unstructured-data-controller`, including the AWS Emulator and its buckets, and removes `tmp/cache/`.
