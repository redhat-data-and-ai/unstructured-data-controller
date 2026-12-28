# File Processing Status API

REST API served by the MCP server, reporting how far each file in a pipeline got through every stage.

## Authentication

Every request needs an OAuth access token from the MCP server's OAuth flow (see [MCP Server](mcp-server.md#oauth-flow)):

```
Authorization: Bearer <access_token>
```

## `GET /api/v1/pipelines/{pipeline_name}/files`

Lists the files of one pipeline with each stage's status.

### Request

**Path parameters**

| Name            | Type   | Required | Description                           |
| --------------- | ------ | -------- | ------------------------------------- |
| `pipeline_name` | string | Yes      | Name of the UnstructuredDataPipeline. |

**Query parameters**

| Name        | Type    | Required | Default | Description                                                                 |
| ----------- | ------- | -------- | ------- | --------------------------------------------------------------------------- |
| `file_id`   | string  | No       |         | Exact file ID. Cannot be combined with `file_name`.                         |
| `file_name` | string  | No       |         | Case-insensitive substring of the file name. Cannot be combined with `file_id`. |
| `status`    | string  | No       |         | `succeeded`: every stage succeeded. `failed`: any stage failed or inaccessible. `inaccessible`, `deleted`, `skipped`: any stage has that status. |
| `page`      | integer | No       | `1`     | Page number, starting at 1. `0` is treated as 1.                            |
| `page_size` | integer | No       | `100`   | Files per page, at most `1000`

**Example**

```
GET /api/v1/pipelines/product-docs/files?page=1&page_size=50
Authorization: Bearer <access_token>
```

### Response `200 OK`

```json
{
  "pipeline_name": "product-docs",
  "total_files": 2,
  "failed_files": 1,
  "matching_files": 2,
  "source_type": "s3",
  "files": [
    {
      "file_id": "guide",
      "file_path": "docs/guide.pdf",
      "file_name": "guide.pdf",
      "file_url": "https://example.com/docs/guide.pdf",
      "stages": [
        { "name": "crawl", "type": "SourceCrawler", "status": "succeeded", "error": "" },
        { "name": "convert", "type": "DocumentProcessor", "status": "failed", "error": "conversion failed: max attempts (3) reached" },
        { "name": "chunk", "type": "ChunksGenerator", "status": "not_reached", "error": "" },
        { "name": "embed", "type": "VectorEmbeddingsGenerator", "status": "not_reached", "error": "" }
      ]
    },
    {
      "file_id": "handbook",
      "file_path": "docs/handbook.pdf",
      "file_name": "handbook.pdf",
      "file_url": "https://example.com/docs/handbook.pdf",
      "stages": [
        { "name": "crawl", "type": "SourceCrawler", "status": "succeeded", "error": "" },
        { "name": "convert", "type": "DocumentProcessor", "status": "succeeded", "error": "" },
        { "name": "chunk", "type": "ChunksGenerator", "status": "succeeded", "error": "" },
        { "name": "embed", "type": "VectorEmbeddingsGenerator", "status": "succeeded", "error": "" }
      ]
    }
  ]
}
```

### Stage status values

| Value          | Meaning                                                                                  |
| -------------- | ---------------------------------------------------------------------------------------- |
| `succeeded`    | Stage processed the file.                                                                |
| `failed`       | Stage failed on the file. `error` says why.                                              |
| `not_reached`  | Stage has no record of the file yet, or an earlier stage failed.                         |
| `unknown`      | Stage could not be queried; it is also listed in `stage_errors`.                         |
| `inaccessible` | Source could not read the file (for example, a Drive file not shared). Counts as failed. |
| `deleted`      | File was removed from the source. Not a failure.                                         |
| `skipped`      | Source skipped the file. Not a failure.                                                  |

### Errors

Errors from this endpoint return a JSON body:

```json
{ "error": "file_id and file_name are mutually exclusive" }
```

Authentication errors, returned before the request reaches the endpoint, use the OAuth error shape and set a `WWW-Authenticate` header:

```json
{ "error": "unauthorized", "error_description": "missing Authorization header" }
```

| Status | `error`                                                                                       | Cause                                           |
| ------ | --------------------------------------------------------------------------------------------- | ----------------------------------------------- |
| 400    | `invalid page parameter`, `invalid page_size parameter`, or `page and page_size must not be negative, and page_size must be at most 1000` | `page` / `page_size` not an integer, negative, or `page_size` over 1000. |
| 400    | `invalid status "<value>": use succeeded, failed, inaccessible, deleted or skipped`           | Unknown `status`.                               |
| 400    | `file_id and file_name are mutually exclusive`                                                | Both given.                                     |
| 401    | `unauthorized`                                                                                | Token missing, invalid or expired. Refresh and retry. |
| 404    | `pipeline "<name>" not found`                                                                 | No pipeline with that name.                     |
| 500    | `pipeline "<name>" is misconfigured`                                                          | No stage of the pipeline has a `queryConfig`, or the pipeline could not be read from Kubernetes. |
| 500    | `unable to retrieve file processing status, please try again later`                           | No stage could be queried.                      |
| 500    | `server_error`                                                                                | Token introspection failed, for example because the identity provider is unreachable. Retry later; this is not a token problem. |

If only some stages cannot be queried, the response is still `200` with a `stage_errors` array of `{ "stage": "<name>", "error": "could not be queried" }`. Those stages show `unknown` for every file, and files that only those stages recorded are missing. Show the user that the result is incomplete.
