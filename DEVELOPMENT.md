# Local development with Kind

From the repository root, run:

```sh
make local-dev-setup
```

You need Make, Bash, Docker with a running Linux container engine, Kind, and
`kubectl`. The first run downloads container images and an embedding model.
Allow several GiB of disk space and memory for the Kind node and the image build.

The target creates a single-node cluster named `unstructured-local-dev`. It
deploys Docling, Ollama, and LocalStack together, builds the controller from
your checkout, and loads it into Kind. The controller runs in the same namespace
as the services so that both it and Docling can reach LocalStack's S3 URLs.
Run the target again after editing controller code to rebuild and deploy it.

The development kubeconfig lives in `tmp/local-dev/kubeconfig`. To inspect
the environment in your current terminal:

```sh
export KUBECONFIG="$PWD/tmp/local-dev/kubeconfig"
ns=unstructured-controller-namespace
kubectl -n "$ns" get deployments
kubectl -n "$ns" get controllerconfig,unstructureddatapipeline
```

## Process a document

Upload a small document through LocalStack's own AWS CLI:

```sh
printf '# Local development\n\nThis document tests the S3 processing pipeline.\n' |
  kubectl -n "$ns" exec -i deployment/localstack -- \
    awslocal s3 cp - s3://data-ingestion-bucket/documents/hello.md
```

The source bucket sends object events to the local SQS queue. The controller
crawls the file, asks Docling to convert it, splits the text, and requests
embeddings from Ollama. The first document can take several minutes. List the
results and look for an object under `processed/stages/embed/`:

```sh
kubectl -n "$ns" exec deployment/localstack -- awslocal s3 ls s3://output-bucket/processed/ --recursive
kubectl -n "$ns" get sourcecrawler,documentprocessor,chunksgenerator,vectorembeddingsgenerator,destinationsyncer
kubectl -n "$ns" logs deployment/unstructured-controller-manager --tail=50
```

The [sample S3 pipeline](config/samples/operator_v1alpha1_unstructureddatapipeline.yaml)
defines the buckets for input and output, document conversion options, splitter,
and model name. Setup adds the generated SQS queue URL and loads the matching
Nomic model into Ollama. The [development controller configuration](config/local-dev/controllerconfig.yaml)
sets the service addresses and the intermediate storage bucket. LocalStack uses
dummy credentials. Its bucket contents are disposable, and its pod can lose them
on restart. Rerun setup to recreate missing resources.

## Cleanup

```sh
make local-dev-cleanup
unset KUBECONFIG
```

Cleanup deletes the dedicated Kind cluster, including its documents and model
volume, and removes its kubeconfig. To run the controller directly on your host,
see the [manual setup guide](docs/setup-unstructured-controller.md).
