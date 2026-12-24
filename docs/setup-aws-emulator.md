# Setting up AWS Emulator

Run from the project root with Docker and AWS CLI v2. The local sample polls S3. E2E tests configure SQS automatically.

## Start AWS Emulator

```bash
docker build -t aws-emulator test/aws-emulator
mkdir -p ~/.aws/emulator/4566

docker run --rm --name aws-emulator --user "$(id -u):$(id -g)" \
  -p 127.0.0.1:4566:4566 \
  -v ~/.aws/emulator/4566:/home/emulator/.aws/emulator/4566 \
  aws-emulator -p 4566
```

## Configure the CLI

Leave the emulator running. Open a second terminal at the project root and start an isolated Bash shell. Repeat this in each new terminal you use for AWS CLI commands.

```bash
dir="$HOME/.aws/emulator/4566"
env -i HOME="$HOME" PATH="$PATH" AWS_ENDPOINT_URL=https://localhost:4566 \
  AWS_CONFIG_FILE="$dir/config" AWS_SHARED_CREDENTIALS_FILE="$dir/emulator_credentials" \
  AWS_CA_BUNDLE="$dir/ca.pem" \
  bash --noprofile --norc
```

### Verify the account

In the new Bash shell, verify the account is `000000000000` before continuing.

```bash
aws sts get-caller-identity --query Account --output text
```

## Create the S3 buckets

```bash
aws s3 mb s3://data-ingestion-bucket
aws s3 mb s3://data-storage-bucket
aws s3 mb s3://output-bucket
```

## Connect the controller

Follow the [controller guide](setup-unstructured-controller.md) with these changes.

**Step 2** — In the Docling terminal on your host, stop any running Docling server with `Ctrl+C`. Run these commands in the same terminal after starting the emulator.

```bash
export REQUESTS_CA_BUNDLE="$HOME/.aws/emulator/4566/ca.pem"
export DOCLINGCORE_ALLOWED_PRIVATE_IPS='["127.0.0.1/32"]'
docling-serve run --enable-ui
```

Use trusted documents only. The allowlist permits downloads from any port on `127.0.0.1`.

**Step 4** — After creating the Secrets, update them in the emulator shell before starting the controller with `make run`.

```bash
ns=unstructured-controller-namespace
access_key=$(aws configure get aws_access_key_id)
secret_key=$(aws configure get aws_secret_access_key)
kubectl patch secret operator-secret -n "$ns" --patch-file=/dev/stdin <<EOF
stringData:
  FILE_STORE_AWS_ACCESS_KEY_ID: "$access_key"
  FILE_STORE_AWS_SECRET_ACCESS_KEY: "$secret_key"
EOF
kubectl patch secret pipeline-secret -n "$ns" --patch-file=/dev/stdin <<EOF
stringData:
  SOURCE_S3_ACCESS_KEY_ID: "$access_key"
  SOURCE_S3_SECRET_ACCESS_KEY: "$secret_key"
  DESTINATION_S3_ACCESS_KEY_ID: "$access_key"
  DESTINATION_S3_SECRET_ACCESS_KEY: "$secret_key"
EOF
unset access_key secret_key
```

**Step 7** — After applying ControllerConfig, point it to local Docling.

```bash
kubectl patch controllerconfig controllerconfig -n unstructured-controller-namespace \
  --type merge -p '{"spec":{"doclingServeURL":"http://127.0.0.1:5001"}}'
```

## Stop and restart

Stop the controller with `Ctrl+C` before stopping the emulator. **Stopping the emulator deletes its buckets and objects.**

If the emulator restarted or you see `403 InvalidAccessKeyId`, keep the controller stopped while you refresh the setup.

1. If the emulator is stopped, start it with `docker run`. [Configure the CLI](#configure-the-cli) and recreate any missing buckets.
2. After an emulator restart, repeat step 2 above so Docling uses the current certificate.
3. Repeat step 4 above to refresh both Kubernetes Secrets.
4. If the emulator lost its data, move the sample pipeline's old cache aside from the project root. Otherwise, the crawler may skip unchanged files.

```bash
if [ -d tmp/cache/pipelines/my-pipeline ]; then
  mv tmp/cache/pipelines/my-pipeline "tmp/my-pipeline-backup-$(date +%s)"
fi
```

Restart the controller in its own terminal using the current certificate.

```bash
export AWS_CA_BUNDLE="$HOME/.aws/emulator/4566/ca.pem"
make run
```

[Upload the sample PDF](creating-sample-file.md#upload-a-file) only if it is missing from the input bucket.
