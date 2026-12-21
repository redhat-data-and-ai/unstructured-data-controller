# Unstructured Data Controller - Quick Start Guide

Simple guide to get the first file processed by the unstructured controller.

## What It Does

The controller automatically processes unstructured files through a pipeline of stages:
1. **Crawls** files from an S3 bucket
2. **Converts** them to Markdown using Docling
3. **Chunks** the content for better processing
4. **Generates embeddings** using a language model
5. **Syncs** the results to a destination S3 bucket

---

## Prerequisites

- Follow [controller setup](setup-unstructured-controller.md) and use the terminal where you [configured the emulator CLI](setup-aws-emulator.md#configure-the-cli).

---

## Test It

### Upload a File

If you opened a new terminal or exited the isolated shell, [configure the emulator CLI](setup-aws-emulator.md#configure-the-cli) again. Verify the account before uploading.

```bash
aws sts get-caller-identity --query Account --output text
```

Upload only if the account is `000000000000`.

```bash
aws s3 cp test/resources/unstructured/unstructured-files/minimal-document.pdf \
  s3://data-ingestion-bucket/documents/
```

### Monitor Progress

```bash
# Check pipeline and stage statuses
kubectl get unstructureddatapipeline -n unstructured-controller-namespace
kubectl get sourcecrawler -n unstructured-controller-namespace
kubectl get documentprocessor -n unstructured-controller-namespace
kubectl get chunksgenerator -n unstructured-controller-namespace
kubectl get vectorembeddingsgenerator -n unstructured-controller-namespace
kubectl get destinationsyncer -n unstructured-controller-namespace

# View controller logs: the controller runs in the terminal where you started
# it with `make run` (see the setup guide), so its output appears there
```

---

## Expected Output

Each stage writes to its own directory in the filestore:

```
pipelines/<pipeline-name>/stages/
  crawl/
    minimal-document.pdf                    # raw file from source
    minimal-document.pdf.json               # metadata sidecar (ETag-based change tracking)
  convert/
    minimal-document.pdf.json               # Markdown conversion
  chunk/
    minimal-document.pdf.json               # chunked content
  embed/
    minimal-document.pdf.json               # vector embeddings
```

### Verify the S3 output

In the same configured terminal, list the processed files.

```bash
aws s3 ls s3://output-bucket/processed/ --recursive
```

If the listing is empty, wait for the next S3 poll (up to two minutes) and processing to finish, then try again. Look for the sample embedding at this path.

```text
s3://output-bucket/processed/stages/embed/minimal-document.pdf.json
```
