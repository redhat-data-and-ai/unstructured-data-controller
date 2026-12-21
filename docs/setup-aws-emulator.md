# Setting up AWS Emulator

Run from the project root with Docker and AWS CLI v2. The local sample polls S3. E2E tests configure SQS automatically.

## Start AWS Emulator

```bash
docker build -t aws-emulator test/aws-emulator
mkdir -p ~/.aws/emulator/4566

docker run --rm --user "$(id -u):$(id -g)" \
  -p 127.0.0.1:4566:4566 \
  -v ~/.aws/emulator/4566:/home/emulator/.aws/emulator/4566 \
  aws-emulator -p 4566
```

## Configure the CLI

Leave the emulator running. In a second terminal at the project root, choose one option below. Repeat in each new terminal you use for AWS commands or `make run`.

### Zsh

Use a terminal without existing AWS credentials or profiles. These exports apply to the current session.

```zsh
export AWS_ENDPOINT_URL=https://localhost:4566
export AWS_CONFIG_FILE="$HOME/.aws/emulator/4566/config"
export AWS_SHARED_CREDENTIALS_FILE="$HOME/.aws/emulator/4566/emulator_credentials"
export AWS_CA_BUNDLE="$HOME/.aws/emulator/4566/ca.pem"
export AWS_EC2_METADATA_DISABLED=true
export AWS_PAGER=""
```

### Isolated Bash shell

```bash
dir="$HOME/.aws/emulator/4566"
env -i HOME="$HOME" PATH="$PATH" AWS_ENDPOINT_URL=https://localhost:4566 \
  AWS_CONFIG_FILE="$dir/config" AWS_SHARED_CREDENTIALS_FILE="$dir/emulator_credentials" \
  AWS_CA_BUNDLE="$dir/ca.pem" AWS_EC2_METADATA_DISABLED=true AWS_PAGER="" \
  bash --noprofile --norc
```

### Verify the account

For either option, verify the account is `000000000000` before continuing.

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

**Step 2** — In the Docling terminal, run these before starting Docling. Use trusted documents only, as this allows requests to any port on `127.0.0.1`.

```bash
export UVICORN_HOST=127.0.0.1
export REQUESTS_CA_BUNDLE="$HOME/.aws/emulator/4566/ca.pem"
export DOCLINGCORE_ALLOWED_PRIVATE_IPS='["127.0.0.1/32"]'
```

**Step 4** — After creating the Secrets, update them in the emulator shell.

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

Press `Ctrl+C` in the emulator terminal to stop it. This deletes the emulator’s data. Before restarting the controller, stop it and delete `tmp/cache/` to prevent skipped uploads. Repeat from `docker run`, recreate the buckets, refresh the Secrets and restart Docling with the new certificate.
