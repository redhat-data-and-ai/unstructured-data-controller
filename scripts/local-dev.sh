#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
cluster=unstructured-local-dev
namespace=unstructured-controller-namespace
image=unstructured-data-controller:local-dev
export KUBECONFIG="$PWD/tmp/local-dev/kubeconfig"

kube() {
    kubectl --context "kind-$cluster" --namespace "$namespace" "$@"
}

aws_local() {
    kube exec deployment/localstack -- awslocal "$@"
}

stage_setting() {
    kube get unstructureddatapipeline/my-pipeline \
        -o "jsonpath={.spec.stages[?(@.type==\"$1\")].$2}"
}

clusters=$(kind get clusters)
cluster_exists() {
    grep -Fxq "$cluster" <<< "$clusters"
}

verify_cluster() {
    # Only reuse or delete the cluster whose credentials this checkout saved.
    if [[ ! -s "$KUBECONFIG" ]] || ! kube get namespace kube-system >/dev/null; then
        echo "Cluster $cluster already exists but cannot be verified with $KUBECONFIG." >&2
        exit 1
    fi
}

cleanup() {
    if cluster_exists; then
        verify_cluster
        kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG"
    fi
    rm -f "$KUBECONFIG"
}

setup() {
    if cluster_exists; then
        verify_cluster
    else
        mkdir -p "$(dirname "$KUBECONFIG")"
        kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --wait 5m
    fi

    kube create namespace "$namespace" --dry-run=client -o yaml | kube apply -f -
    kube apply -k config/local-dev/services
    kube apply -k config/crd
    kube wait --for=condition=Established -f config/crd/bases --timeout=2m
    kube apply -k config/local-dev/credentials
    kube apply -f config/local-dev/controllerconfig.yaml

    arch=$(kube get node "$cluster-control-plane" -o jsonpath='{.status.nodeInfo.architecture}')
    docker build --platform "linux/$arch" --build-arg "TARGETARCH=$arch" -t "$image" .
    kind load docker-image "$image" --name "$cluster"

    kube rollout status deployment/localstack --timeout=15m
    queue_url=$(aws_local sqs create-queue --queue-name unstructured-s3-queue --query QueueUrl --output text)
    queue_arn=$(aws_local sqs get-queue-attributes --queue-url "$queue_url" --attribute-names QueueArn \
        --query Attributes.QueueArn --output text)
    # The checked-in S3 sample's first stage is its source crawler.
    kube patch --local -f config/samples/operator_v1alpha1_unstructureddatapipeline.yaml --type=json \
        -p "[{\"op\":\"add\",\"path\":\"/spec/stages/0/sourceCrawlerConfig/s3Config/sqsQueueURL\",\"value\":\"$queue_url\"}]" \
        -o yaml | kube apply -f -

    source_bucket=$(stage_setting SourceCrawler sourceCrawlerConfig.s3Config.bucket)
    output_bucket=$(stage_setting DestinationSyncer destinationSyncerConfig.s3DestinationConfig.bucket)
    storage_bucket=$(kube get controllerconfig/controllerconfig -o jsonpath='{.spec.dataStorageBucket}')
    for bucket in "$source_bucket" "$storage_bucket" "$output_bucket"; do
        if ! aws_local s3api head-bucket --bucket "$bucket" >/dev/null 2>&1; then
            aws_local s3api create-bucket --bucket "$bucket"
        fi
    done
    aws_local s3api put-bucket-notification-configuration --bucket "$source_bucket" \
        --notification-configuration "{\"QueueConfigurations\":[{
            \"Id\": \"source-documents\",
            \"QueueArn\": \"$queue_arn\",
            \"Events\": [\"s3:ObjectCreated:*\", \"s3:ObjectRemoved:*\"]
        }]}"

    kube rollout status deployment/ollama --timeout=30m
    model=$(stage_setting VectorEmbeddingsGenerator vectorEmbeddingsGeneratorConfig.modelName)
    if ! kube exec deployment/ollama -- ollama show "$model" >/dev/null 2>&1; then
        kube exec deployment/ollama -- ollama pull nomic-embed-text:latest
        kube exec deployment/ollama -- ollama cp nomic-embed-text:latest "$model"
    fi

    kube rollout status deployment/docling-serve --timeout=30m
    kube apply -k config/local-dev/controller
    # A rebuild keeps the local image tag. Restart only if its contents changed.
    image_id=$(docker image inspect --format '{{.Id}}' "$image")
    kube set env deployment/unstructured-controller-manager LOCAL_DEV_IMAGE_ID="$image_id"
    kube rollout status deployment/unstructured-controller-manager --timeout=5m
    kube wait --for=condition=ConfigReady controllerconfig/controllerconfig --timeout=3m
    echo "Local development environment is ready. See DEVELOPMENT.md to process your first file."
}

case "${1:-}" in
    setup) setup ;;
    cleanup) cleanup ;;
    *) echo "Usage: $0 {setup|cleanup}" >&2; exit 2 ;;
esac
