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

```bash
aws sts get-caller-identity --query Account --output text  # expect 000000000000
aws s3 cp test/resources/unstructured/unstructured-files/minimal-document.pdf \
  s3://data-ingestion-bucket/documents/file.pdf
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

# Check the controller running on your host
curl -fsS http://127.0.0.1:8081/readyz
```

---

## Expected Output

Each stage writes to its own directory in the filestore:

```
pipelines/<pipeline-name>/stages/
  crawl/
    file.pdf                    # raw file from source
    file.pdf.json               # metadata sidecar (ETag-based change tracking)
  convert/
    file.pdf.json               # Markdown conversion
  chunk/
    file.pdf.json               # chunked content
  embed/
    file.pdf.json               # vector embeddings
```

The sample syncs conversion and embedding results. Check for both `file.pdf.json` objects after the pipeline has processed the upload.

```bash
aws s3 ls s3://output-bucket/processed/stages/ --recursive
```
