# Setting up AWS Emulator

[AWS Emulator](https://docs.aws.amazon.com/emulator/latest/userguide/getting-started-docker.html) provides local S3. It listens on HTTPS with a certificate that only covers localhost. nginx in the same pod serves plain HTTP on port 4566. Authentication is off, so the sample keys `test` / `test` are accepted. Local development does not use SQS. With no `sqsQueueURL`, the SourceCrawler lists the bucket every 2 minutes. The e2e tests set `sqsQueueURL` and use a queue.

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/)
- A Kubernetes cluster, such as [Kind](https://kind.sigs.k8s.io/)
- [AWS CLI](https://aws.amazon.com/cli/) v2 and `kubectl`

## 1. Start AWS Emulator

From the project root, build the image from the official Dockerfile and load it into Kind.

```bash
docker build -t aws-emulator:local test/aws-emulator
kind load docker-image aws-emulator:local
kubectl apply -f test/aws-emulator/aws-emulator.yaml -n unstructured-controller-namespace
kubectl port-forward -n unstructured-controller-namespace svc/aws-emulator 4566:4566
```

Leave the port-forward running. In a new terminal:

```bash
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1
export AWS_ENDPOINT_URL=http://127.0.0.1:4566
```

## 2. Create S3 buckets

```bash
aws s3 mb s3://data-ingestion-bucket
aws s3 mb s3://data-storage-bucket
aws s3 mb s3://output-bucket
```

The port-forward has to stay running while the controller, Docling, or the AWS CLI uses `http://127.0.0.1:4566`.
