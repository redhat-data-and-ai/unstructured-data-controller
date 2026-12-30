#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=unstructured-data-controller
NAMESPACE=unstructured-controller-namespace

export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1 AWS_ENDPOINT_URL=http://127.0.0.1:4566

# Background services take a few seconds to accept connections, so wait before using them.
wait_for() {
    curl -fs --retry 60 --retry-delay 2 --retry-connrefused -o /dev/null "$1" ||
        { echo "Error: $1 did not become ready" >&2; return 1; }
}

rm -rf tmp/cache
mkdir -p tmp/cache

echo "==> Kind cluster, namespace and CRDs"
kind get kubeconfig --name "$CLUSTER" >/dev/null 2>&1 || kind create cluster --name "$CLUSTER"
# Point kubectl at this cluster.
kind export kubeconfig --name "$CLUSTER"
kubectl get namespace "$NAMESPACE" >/dev/null 2>&1 || kubectl create namespace "$NAMESPACE"
make install

echo "==> AWS Emulator and S3 buckets"
docker build -t aws-emulator:local test/aws-emulator
kind load docker-image aws-emulator:local --name "$CLUSTER"
kubectl apply -n "$NAMESPACE" -f test/aws-emulator/aws-emulator.yaml
kubectl rollout status -n "$NAMESPACE" deployment/aws-emulator --timeout=5m
kubectl port-forward -n "$NAMESPACE" svc/aws-emulator 4566:4566 >tmp/port-forward.log 2>&1 &
wait_for "$AWS_ENDPOINT_URL/__admin/health"
for bucket in data-ingestion-bucket data-storage-bucket output-bucket; do
    aws s3api head-bucket --bucket "$bucket" 2>/dev/null || aws s3 mb "s3://$bucket"
done

echo "==> Docling"
DOCLINGCORE_ALLOWED_PRIVATE_IPS='["127.0.0.1"]' docling-serve run --enable-ui >tmp/docling.log 2>&1 &

echo "==> Ollama and the embedding model"
if ! curl -fs -o /dev/null http://127.0.0.1:11434; then
    ollama serve >tmp/ollama.log 2>&1 &
fi
wait_for http://127.0.0.1:11434
ollama pull nomic-embed-text:v1.5
ollama cp nomic-embed-text:v1.5 nomic-embed-text-v1.5

echo "==> Sample secrets, ControllerConfig, pipeline and file"
kubectl apply -n "$NAMESPACE" -f config/samples/unstructured-secret.yaml
kubectl apply -n "$NAMESPACE" -f config/samples/operator_v1alpha1_controllerconfig.yaml
kubectl apply -n "$NAMESPACE" -f config/samples/operator_v1alpha1_unstructureddatapipeline.yaml
aws s3 cp test/resources/unstructured/unstructured-files/minimal-document.pdf s3://data-ingestion-bucket/documents/

wait_for http://127.0.0.1:5001/health
echo "==> Running the controller. Ctrl+C stops it and the services above. Logs are in tmp/"
make run
