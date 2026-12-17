# Setting up AWS Emulator

Run steps 1–4 from the project root with [Docker](https://docs.docker.com/get-docker/), [AWS CLI v2](https://aws.amazon.com/cli/), Bash and curl.

## 1. Start AWS Emulator

If the emulator is already running on port 4566, skip to [Configure the CLI](#configure-the-cli).

Build the [Docker image](../test/aws-emulator/Dockerfile) and create the network and directory once.

```bash
docker build --pull --no-cache -t aws-emulator test/aws-emulator
docker network create aws-emulator
mkdir -p "$HOME/.aws/emulator/4566"
chmod 700 "$HOME/.aws/emulator/4566"
```

Start the emulator on `https://localhost:4566`.

```bash
docker run -d --rm --name aws-emulator-4566 --network aws-emulator \
  --user "$(id -u):$(id -g)" \
  --cap-drop ALL --security-opt no-new-privileges --read-only \
  -p 127.0.0.1:4566:4566 -e EMULATOR_TELEMETRY=off \
  -v "$HOME/.aws/emulator/4566:/home/emulator/.aws/emulator/4566" aws-emulator -p 4566
```

### Configure the CLI

Open a clean shell so the AWS CLI won't use your usual AWS credentials.

```bash
env -i HOME="$HOME" PATH="$PATH" bash --noprofile --norc
```

In that shell, point the CLI at the local emulator and its generated files.

```bash
emulator_dir="$HOME/.aws/emulator/4566"
export AWS_ENDPOINT_URL=https://localhost:4566
export AWS_CONFIG_FILE="$emulator_dir/config"
export AWS_SHARED_CREDENTIALS_FILE="$emulator_dir/emulator_credentials"
export AWS_CA_BUNDLE="$emulator_dir/ca.pem"
export AWS_EC2_METADATA_DISABLED=true
export AWS_PAGER=""
```

Check that the emulator returns `ok` and the account is `000000000000` before continuing.

```bash
curl -fsS --cacert "$AWS_CA_BUNDLE" "$AWS_ENDPOINT_URL/__admin/health"
aws sts get-caller-identity --query Account --output text
```

Keep this terminal open for the remaining steps and for `make run`. If you're opening a second terminal to upload files, return to the [sample upload](creating-sample-file.md#upload-a-file) after these checks.

## 2. Create the S3 buckets and SQS queue

```bash
# Source documents
aws s3 mb s3://data-ingestion-bucket

# Intermediate files
aws s3 mb s3://data-storage-bucket

# Processed output
aws s3 mb s3://output-bucket

# S3 event notifications
aws sqs create-queue --queue-name unstructured-s3-queue
```

The last command returns the queue URL.

```json
{
  "QueueUrl": "https://localhost:4566/000000000000/unstructured-s3-queue"
}
```

## 3. Get the SQS queue ARN

Use the queue URL from step 2.

```bash
QUEUE_URL=https://localhost:4566/000000000000/unstructured-s3-queue
aws sqs get-queue-attributes --queue-url "$QUEUE_URL" --attribute-names QueueArn
```

The sample queue has this ARN.

```json
{
  "Attributes": {
    "QueueArn": "arn:aws:sqs:us-east-1:000000000000:unstructured-s3-queue"
  }
}
```

## 4. Configure S3 notifications

The [queue policy](../test/resources/unstructured/queue-policy.json) and [notification configuration](../test/resources/unstructured/notification.json) already use the ARN above. If yours differs, update `Resource` in the policy and `QueueArn` in the notification file.

These commands replace the queue policy and the bucket's notification settings.

Allow the ingestion bucket to send messages to SQS.

```bash
aws sqs set-queue-attributes --queue-url "$QUEUE_URL" --attributes Policy@=file://test/resources/unstructured/queue-policy.json
```

Tell S3 to send an event when an object is created or deleted.

```bash
aws s3api put-bucket-notification-configuration --bucket data-ingestion-bucket --notification-configuration file://test/resources/unstructured/notification.json
```

## Verify the setup

```bash
aws s3 ls
aws sqs list-queues
aws s3api get-bucket-notification-configuration --bucket data-ingestion-bucket
```

You should see three buckets, one queue and both event types.

**Next, [start the controller setup](setup-unstructured-controller.md#1-create-namespace).** Return to the two sections below when you reach steps 2 and 4 of that guide.

## Configure Docling

In the **Docling terminal**, run these commands before starting Docling. They keep the server on your Mac and let it download files from the emulator over HTTPS.

```bash
export UVICORN_HOST=127.0.0.1
export REQUESTS_CA_BUNDLE="$HOME/.aws/emulator/4566/ca.pem"
export DOCLINGCORE_ALLOWED_PRIVATE_IPS='["127.0.0.1/32"]'
```

Keep `dataStorageBucketEndpoint` set to `https://127.0.0.1:4566` in the sample ControllerConfig. Docker publishes only on IPv4, and Docling can resolve `localhost` to IPv6 (`::1`) when downloading a presigned URL.

Use trusted test documents only. The allowlist covers every port on `127.0.0.1`.

Return to [step 2 to start Docling](setup-unstructured-controller.md#2-run-docling-locally) in this terminal.

## Supply the emulator credentials

After [step 4 creates the Kubernetes Secrets](setup-unstructured-controller.md#4-create-secrets), use the **emulator CLI terminal**. Run these commands once per emulator session.

**Check the account.** Continue only if it prints `000000000000`.

```bash
aws sts get-caller-identity --query Account --output text
```

**Read the keys** into shell variables so you can use them without copying them into the repository.

```bash
ns=unstructured-controller-namespace
access_key=$(aws configure get aws_access_key_id)
secret_key=$(aws configure get aws_secret_access_key)
```

**Update the controller's file store credentials.** Copy the whole block, including the last `EOF` line.

```bash
kubectl patch secret operator-secret -n "$ns" --patch-file=/dev/stdin <<EOF
stringData:
  FILE_STORE_AWS_ACCESS_KEY_ID: "$access_key"
  FILE_STORE_AWS_SECRET_ACCESS_KEY: "$secret_key"
EOF
```

**Update the pipeline credentials.** The source and destination buckets use the same keys.

```bash
kubectl patch secret pipeline-secret -n "$ns" --patch-file=/dev/stdin <<EOF
stringData:
  SOURCE_S3_ACCESS_KEY_ID: "$access_key"
  SOURCE_S3_SECRET_ACCESS_KEY: "$secret_key"
  DESTINATION_S3_ACCESS_KEY_ID: "$access_key"
  DESTINATION_S3_SECRET_ACCESS_KEY: "$secret_key"
EOF
```

Clear the temporary variables and continue with [step 5 of the controller setup](setup-unstructured-controller.md#5-set-up-the-local-cache-directory).

```bash
unset access_key secret_key
```

## Stop and restart

**Stopping the emulator deletes its buckets, objects and queues.** Files in the controller's local `tmp/cache/` directory remain on disk. To stop the emulator, run `docker stop aws-emulator-4566`.

To restart, repeat steps 1–4 starting at `docker run`. If you already have a controller setup, [refresh the credentials](#supply-the-emulator-credentials) and restart [Docling](#configure-docling).

With the controller stopped, delete `tmp/cache/` from the project root before [restarting the controller](setup-unstructured-controller.md#6-run-the-controller). Otherwise, the crawler can skip uploading a file to the empty data storage bucket if its ETag matches the cached metadata.

## End-to-end tests

The controller and Docling pods use `https://localhost:4566` through a relay to the test emulator in Kind. The test runner uses host port `19297` so it can run alongside the local emulator. You can skip the manual setup above.

For local runs, Make prepares the Kind cluster, namespace and images automatically.

```bash
make test-e2e
```

The tests delete the `unstructured-data-controller-test-e2e` cluster on success. If a run fails or you stop it, run `make cleanup-test-e2e` before retrying.

<details>
<summary>Using existing Docling and Ollama services for tests</summary>

Set `SKIP_DOCLING_SETUP=true` and `SKIP_OLLAMA_SETUP=true` and supply `E2E_DOCLING_URL` and `E2E_NOMIC_ENDPOINT`. An external Docling process must trust the test emulator CA and reach the test emulator at `https://localhost:4566`. Use the default Docling pod when the local development emulator occupies that port.

</details>
