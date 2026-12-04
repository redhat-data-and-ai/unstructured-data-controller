# ParseBench for docling-serve

`run-parsebench.sh` scores a docling-serve deployment on [ParseBench](https://github.com/run-llama/ParseBench)
with your own Docling options, for example the options the operator sends for a DocumentProcessor.

```
 ParseBench dataset ──▶ run-parsebench.sh ──(each document + your options)──▶ docling-serve
                              │  ◀──────────── DoclingDocument replies ────────────┘
                              ▼
                  replies saved in ParseBench's format
                              ▼
            parse-bench inference renormalize   (replies → Markdown)
            parse-bench run --skip_inference    (Markdown → scores)
                              ▼
                  scores per category + Overall
```

The replies are saved in the format of ParseBench's own `docling_serve` pipeline and converted by its own code,
so the scores are what that pipeline would give for the same replies.

## Requirements

- bash 4.4+, curl, git, jq 1.7+, [yq v4](https://github.com/mikefarah/yq) (not the Python `yq`), flock, and GNU
  coreutils, findutils and sed. On macOS, install `coreutils`, `findutils` and `gnu-sed` from Homebrew and put
  their `gnubin` folders first in `PATH`.
- [uv](https://docs.astral.sh/uv/). On the first run the script clones ParseBench v2.2.4 into
  `~/.cache/run-parsebench/`; to use a checkout you already have, set `PARSEBENCH_DIR` or pass `--parsebench-dir`.
- network access to your docling-serve and the model it calls, and on the first run to GitHub, PyPI and
  HuggingFace (ParseBench, its packages and the dataset)

## Set up a work folder

Run the script from a folder outside the repository. On the first run it downloads the dataset into `./data`
(about 600 MB, or 12 documents for `parsebench-test`); it writes results to `./output` and reads `./.env`.

```bash
mkdir -p ~/parsebench-work && cd ~/parsebench-work
cat > .env <<'END'
DOCLING_SERVE_URL=https://docling.example.com
DOCLING_SERVE_API_KEY=...
VLM_PIPELINE_API_URL=https://models.example.com/v1/chat/completions
VLM_PIPELINE_API_KEY=...
END
```

`.env` is read with `source`, so its values win over the same variables in your shell, and values with spaces,
`$` or quotes need quoting. Then write a config file in the same folder (see [Config](#config)).

## Run

From the work folder:

```bash
S=/path/to/repo/hack/parsebench/run-parsebench.sh

$S --dataset parsebench-test --docling-serve-config my-docling.yaml                  # 12 documents, minutes
$S --dataset parsebench --docling-serve-config my-docling.yaml                       # about 2,000 documents
$S --dataset parsebench --docling-serve-config my-docling.yaml --group table         # one category
$S --dataset parsebench --docling-serve-config my-docling.yaml --skip-inference      # re-score saved replies
```

With a VLM pipeline, the full dataset takes hours. `--help` prints the usage.

| Flag | Meaning |
|---|---|
| `--dataset` | `parsebench-test` (3 documents per category) or `parsebench` (all documents); required |
| `--docling-serve-config` | config file, see below; required |
| `--group` | one category: `table`, `chart`, `layout`, `text_content` or `text_formatting` |
| `--output-dir` | results root (default `output`) |
| `--max-concurrent` | documents in flight, overrides the config |
| `--force` | parse every document again |
| `--skip-inference` | send nothing to docling-serve and need no keys or variables; convert and score the saved replies |
| `--log-requests` | print every call to docling-serve with its HTTP status |
| `--parsebench-dir` | a ParseBench checkout to use instead of the cached clone (default `$PARSEBENCH_DIR`) |
| `--docling-core` | docling-core version ParseBench converts with (default: the server's) |
| `--max-failed` | documents that may fail before the run counts as failed (default 0) |

## Config

A config names one Docling configuration and how to reach docling-serve. For example, `my-docling.yaml`:

```yaml
name: my_docling                  # results go to output/my_docling/
url: ${DOCLING_SERVE_URL}         # filled from .env
api_key: ${DOCLING_SERVE_API_KEY}
api_key_header: X-Api-Key         # docling-serve's own auth; a gateway may want Authorization
timeout: 600                      # seconds per document
max_concurrent: 2                 # documents in flight; keep it near the server's worker count
options:                          # docling-serve's convert options, sent as is
  pipeline: standard
  do_ocr: true
  table_mode: accurate
```

For a VLM pipeline, the model's endpoint and key go inside `options`, also filled from `.env`:

```yaml
options:
  pipeline: vlm
  vlm_pipeline_custom_config:
    engine_options:
      engine_type: api
      url: ${VLM_PIPELINE_API_URL}
      headers:
        Authorization: "Bearer ${VLM_PIPELINE_API_KEY}"
```

| Key | Meaning |
|---|---|
| `name` | results folder under `output/`; use one name per Docling configuration you compare |
| `url` | docling-serve base URL, without a user name or password |
| `api_key` | key, normally `${DOCLING_SERVE_API_KEY}`; without the line, `$DOCLING_SERVE_API_KEY` is used |
| `api_key_header` | header for the key: `X-Api-Key` (default, docling-serve's own auth) or e.g. `Authorization` |
| `api_key_format` | `bearer` (`Bearer <key>`, the default for Authorization) or `raw` (the bare key) |
| `timeout` | seconds per document (default 600) |
| `max_concurrent` | documents in flight (default 4) |
| `options` | docling-serve's `options` object, sent as is, except that `to_formats` is always `[json]` and `pipeline`, `include_images` and `image_export_mode` default to `standard`, `false` and `placeholder` (ParseBench's values) |

Environment variables are filled in `url`, `api_key` and every string inside `options`: `${VAR}`,
`${VAR:-default}` and also a bare `$VAR`. There is no escape, so a literal `$` followed by a letter cannot be
sent. Other keys are taken literally, and unknown keys are ignored, so check the spelling.

Saved results never contain keys: `url` and `options` are saved with their `${VAR}` references in place. During
a run, the key and the resolved options sit in a private temporary folder that is deleted when the run ends.

## Output

```
output/<config name>/<dataset>/docling_serve/
  <category>/<doc>.raw.json    docling-serve's reply (text_content and text_formatting share text/)
  <category>/<doc>.result.json ParseBench's conversion
  <category>/<doc>.md          the Markdown, for reading
  summary.json                 config, dataset, docling_core, documents, failed, not_evaluated, scores, overall
  _errors.json                 why documents failed in the last run
  _metadata.json               settings and docling versions of the replies
  _evaluation_report_dashboard.html, <category>/...   ParseBench's reports
```

## Behaviour

- **Requests:** async (submit, poll, fetch). Network errors, 5xx, 408, 425 and 429 are retried 5 times
  (2, 4, 8, 16, 32 s); other errors are not. Redirects are not followed. When the server answers a poll at once
  instead of waiting, the next poll waits 2 s.
- **Dataset:** downloaded into `./data` on the first run. When files are missing (an interrupted download), the
  script downloads again before sending anything.
- **Resume:** documents with a saved reply are skipped, so an interrupted run continues where it stopped.
  `--force` parses everything again. Use a new config `name` when you change settings.
- **docling-core:** ParseBench reads the replies with the docling-core the server runs (from `/version`, saved in
  `_metadata.json`), because the version ParseBench pins is older and rejects newer documents.
- **Exit codes:** 0 when the run is complete; 2 for usage and config errors (checked before anything is
  downloaded); 130 when interrupted; 1 for any other failure, such as more failed documents than `--max-failed`,
  a missing report, nothing scored, or a failed dataset download.

**Small score changes between runs.** ParseBench leaves documents whose evaluation fails out of that category's
average, mostly documents that stall for 8 minutes. A few very slow documents sit near that limit, so two runs
over the same replies can differ by about 0.001. The summary lists such documents as
`NOT SCORED <category>: <document>`, and `summary.json` as `not_evaluated`.

## Extending

`main()` at the bottom of the script calls one function per step, in the order a run goes. Steps share UPPER CASE
global variables; everything else is local to a function.

| Function | What to change there |
|---|---|
| top of the file | `METRIC`: the categories and the leaderboard metric of each; Overall is their mean. `PARSEBENCH_VERSION`: the ParseBench release to clone; after changing it, re-score a saved run once and compare the scores |
| `parse_flags` | a new flag that takes a value: add `--my-flag` to the value-flag list, give `MY_FLAG` a default on the defaults line (the script runs with `set -u`), and add it to the usage comment at the top, which `--help` prints. Choose a name the script does not use already (not `--timeout`, `--name`, `--url` or `--config`). To let a flag override a config key, copy `--max-concurrent`: `X=${MY_FLAG:-$(cfg_get '.key // default')}` |
| `load_config` | read a new config key: `NEW=$(cfg_get '.new_key // "default"')`, or `cfg_expand new_key` to fill `${VAR}` |
| `call`, `convert_once`, `convert_doc` | one HTTP call and its retry decision; submit, poll and fetch one document; retries and the saved reply |
| `get_parsebench`, `list_documents` | where ParseBench comes from; which dataset documents are sent (`JQ_DOCUMENTS` reads ParseBench's `*.jsonl`) |
| `send_documents`, `convert_replies`, `score` | the run itself; ParseBench is called through `pb` |
| `print_summary`, `finish` | the printed summary, `summary.json` (`JQ_SUMMARY`) and the exit code |

To fail a CI job on a low score, check `summary.json`, for example `jq -e '.overall >= 0.64' summary.json`.
