#!/usr/bin/env bash
# run-parsebench.sh: score a docling-serve deployment on ParseBench, with the Docling options in a YAML config.
# usage: run-parsebench.sh --dataset parsebench|parsebench-test --docling-serve-config FILE [--group NAME]
#          [--output-dir DIR] [--max-concurrent N] [--force | --skip-inference] [--log-requests]
#          [--parsebench-dir DIR] [--docling-core X.Y.Z] [--max-failed N]
# Sends every dataset page to docling-serve, then converts and scores the replies with ParseBench's own code.
# --max-failed accepts up to N documents that docling-serve or ParseBench could not convert (default 0).
# Needs bash 4.4+, curl, git, jq 1.7+, yq v4 (mikefarah), uv, flock, and GNU coreutils, findutils and sed.
set -euo pipefail # stop on a failed command, an unset variable, or a failed part of a pipe

# How to read this file: main() at the bottom calls the steps of a run in order. The steps share plain global
# variables (UPPER CASE); variables inside a function are lower case and local.

# ./.env holds KEY=value lines, so the keys stay out of the config; set -a exports them. It is read first, so the
# definitions below always win over anything it sets.
if [[ -f .env ]]; then
  set -a
  source ./.env
  set +a
fi

# The categories ParseBench v1 scores, each with the metric its leaderboard ranks by. Overall is their mean.
declare -A METRIC=(
  [table]=grits_trm_composite
  [chart]=rule_pass_rate
  [text_content]=content_faithfulness
  [text_formatting]=semantic_formatting
  [layout]=layout_element_rule_pass_rate
)

# The ParseBench release this script is tested with. It is cloned once into a cache folder, unless PARSEBENCH_DIR
# (or --parsebench-dir) names a checkout to use instead.
PARSEBENCH_REPO=https://github.com/run-llama/ParseBench
PARSEBENCH_VERSION=v2.2.4

fail() { # fail MESSAGE [EXIT_CODE]: print the message and stop (exit 1, or 2 for usage and config errors)
  echo "run-parsebench: $1" >&2
  exit "${2:-1}"
}

banner() { # banner TITLE: print TITLE between two lines of '='
  local line
  line=$(printf '=%.0s' {1..70})
  printf '\n%s\n%s\n%s\n' "$line" "$1" "$line"
}

# ---- step 1: flags

parse_flags() { # a flag with a value sets the variable of the same name: --max-failed 5 sets MAX_FAILED=5
  DATASET="" DOCLING_SERVE_CONFIG="" GROUP="" OUTPUT_DIR=output MAX_CONCURRENT="" DOCLING_CORE="" MAX_FAILED=0
  FORCE=0 SKIP=0 LOG=0 # PARSEBENCH_DIR (optional) keeps its value from the environment or .env
  local name
  while (($# > 0)); do
    case $1 in
      --force) FORCE=1 ;;
      --skip-inference) SKIP=1 ;;
      --log-requests) LOG=1 ;;
      --dataset | --docling-serve-config | --group | --output-dir | --max-concurrent | --parsebench-dir | \
        --docling-core | --max-failed)
        if (($# < 2)); then fail "$1 needs a value" 2; fi
        name=$(tr a-z- A-Z_ <<<"${1#--}") # --max-failed -> MAX_FAILED
        printf -v "$name" '%s' "$2"       # MAX_FAILED=<value>
        shift
        ;;
      -h | --help)
        sed -n '2,/^set /s/^# \{0,1\}//p' "$0" # the comment block at the top of this file
        exit 0
        ;;
      *) fail "unexpected argument $1 (see --help)" 2 ;;
    esac
    shift
  done

  if [[ $DATASET != parsebench && $DATASET != parsebench-test ]]; then
    fail "--dataset must be parsebench or parsebench-test" 2
  fi
  if [[ ! -f $DOCLING_SERVE_CONFIG ]]; then fail "--docling-serve-config must name a config file" 2; fi
  if ((FORCE && SKIP)); then fail "--force and --skip-inference contradict each other" 2; fi
  if [[ ! $MAX_FAILED =~ ^(0|[1-9][0-9]{0,8})$ ]]; then fail "--max-failed must be a whole number" 2; fi
  if [[ -n $GROUP && ! -v METRIC[$GROUP] ]]; then fail "--group must be one of: ${!METRIC[*]}" 2; fi
  if [[ -n ${PARSEBENCH_DIR:-} && ! -f $PARSEBENCH_DIR/pyproject.toml ]]; then
    fail "PARSEBENCH_DIR (or --parsebench-dir) is not a ParseBench checkout: $PARSEBENCH_DIR" 2
  fi
}

# ---- step 2: the config

# The options to send: ParseBench's defaults where the config is silent, then the config's options, and always
# to_formats json, because ParseBench reads the DoclingDocument JSON.
JQ_MERGE_OPTIONS='{pipeline: "standard", include_images: false, image_export_mode: "placeholder"}
  + (. // {}) + {to_formats: ["json"]}'

cfg_get() { # cfg_get JQ_FILTER: a config value as written, e.g. cfg_get '.timeout // 600' (600 when missing)
  jq -r "$1" <<<"$CFG"
}

cfg_expand() { # cfg_expand KEY: a config value with ${VAR} filled in from the environment
  if ! yq ".$1 // \"\" | envsubst(nu)" "$CONFIG"; then fail "config error: $1 uses a variable that is not set" 2; fi
}

load_config() {
  CONFIG=$(realpath -s "$DOCLING_SERVE_CONFIG")
  if ! CFG=$(yq -o=json -I=0 . "$CONFIG"); then fail "config error: $CONFIG is not valid YAML" 2; fi

  NAME=$(cfg_get '.name // ""') # names the results folder
  if [[ -z $NAME ]]; then
    local file=${CONFIG##*/}    # nemotron-baseline.yaml
    NAME=docling_serve_${file%.*} # docling_serve_nemotron-baseline
  fi

  if ((SKIP)); then
    URL=$(cfg_get '.url // ""') # re-scoring sends nothing, so it needs no variables
  else
    URL=$(cfg_expand url)
  fi
  URL=${URL%/}                        # a trailing /
  URL=${URL%/v1/convert/source/async} # the endpoint pasted instead of the base URL
  URL=${URL%/v1/convert/source}
  if ((!SKIP)) && [[ ! $URL =~ ^https?://[^/?#@]+([/?#]|$) ]]; then
    fail "config error: url must be http(s)://host[:port][/path], without a user name or password" 2
  fi

  TIMEOUT=$(cfg_get '.timeout // 600')                           # seconds per document
  PARALLEL=${MAX_CONCURRENT:-$(cfg_get '.max_concurrent // 4')} # documents at a time; the flag wins
  if [[ ! $TIMEOUT =~ ^[1-9][0-9]*$ || ! $PARALLEL =~ ^[1-9][0-9]*$ ]]; then
    fail "config error: timeout and max_concurrent must be whole numbers above 0" 2
  fi

  KEY_HEADER=$(cfg_get '.api_key_header // "X-Api-Key"')
  KEY_FORMAT=$(cfg_get '.api_key_format // "" | ascii_downcase')
  if [[ -z $KEY_FORMAT && ${KEY_HEADER,,} == authorization ]]; then KEY_FORMAT=bearer; fi # ${X,,}: lower case

  # Printed and saved in _metadata.json, so ${VAR} stays unresolved (no secrets); prepare_request resolves them.
  OPTIONS=$(jq -c ".options | $JQ_MERGE_OPTIONS" <<<"$CFG")

  ROOT=$PWD/data
  if [[ $DATASET == parsebench-test ]]; then ROOT=$PWD/data/test; fi
  RUN=$(realpath -sm "$OUTPUT_DIR")/$NAME/$DATASET # output/<name>/<dataset>
  PIPE=$RUN/docling_serve                          # every result goes here
}

# ---- step 3: the private temporary folder W (the key, the resolved options, the request bodies)

make_temp_folder() {
  W=$(mktemp -d) # readable by this user only
  trap 'rm -rf "$W"' EXIT
  trap on_interrupt INT TERM
}

on_interrupt() { # Ctrl+C or kill: stop everything this run started; replies saved so far are complete and kept
  trap '' INT TERM                    # the kill below reaches this script too
  if ! kill -- -$$ 2>/dev/null; then # this run's process group (the normal case when started from a terminal)
    # shellcheck disable=SC2046 # unquoted on purpose: kill needs one argument per PID
    kill $(jobs -p) 2>/dev/null || true # otherwise at least its background jobs
  fi
  echo "Interrupted. Replies saved so far are kept; run the same command to continue." >&2
  exit 130
}

prepare_request() { # the HTTP headers with the key, and the options with every ${VAR} filled in
  AUTH="not used"
  if ((SKIP)); then return; fi

  local key
  key=$(cfg_expand api_key)
  if [[ $(cfg_get .api_key) == null ]]; then key=${DOCLING_SERVE_API_KEY:-}; fi # api_key missing or without a value
  if [[ $KEY_FORMAT == bearer && -n $key && ${key,,} != "bearer "* ]]; then key="Bearer $key"; fi

  # curl reads the headers from a file, so the key never shows in the process list (ps)
  printf 'Accept: application/json\nContent-Type: application/json\n' >"$W/headers"
  AUTH=none
  if [[ -n $key ]]; then
    printf '%s: %s\n' "$KEY_HEADER" "$key" >>"$W/headers"
    AUTH="$KEY_HEADER header (${KEY_FORMAT:-raw} key)"
  fi

  if ! yq -o=json -I=0 '.options | (.. | select(tag == "!!str")) |= envsubst(nu)' "$CONFIG" |
    jq -c "$JQ_MERGE_OPTIONS" >"$W/options.json"; then
    fail "config error: options use a variable that is not set" 2
  fi
}

print_header() {
  echo "run-parsebench: ParseBench with your docling-serve"
  echo "  config   $CONFIG (results: $NAME)"
  echo "  docling  $URL   timeout=${TIMEOUT}s parallel=$PARALLEL   auth: $AUTH"
  echo "  options  $OPTIONS"
  echo "  output   $PIPE"
}

# ---- talking to docling-serve
# convert_doc sets these for each document (read_server_versions sets B and DOC for its one /version request). Every
# document runs as its own background process (see send_documents), so documents in parallel never share them:
#   DOC  the document id, shown in log lines
#   B    the file that receives each reply
#   P    the file holding the request body

# call METHOD PATH [BODY_FILE] [SECONDS]: one HTTP request; the reply goes to $B.
# Returns 0 on success (2xx), 2 when trying again may help, 1 when it cannot. On failure it prints why on stdout,
# which the caller captures (err=$(convert_once), msg=$(call ...)); --log-requests lines go to stderr.
call() {
  local method=$1 path=$2 body=${3:-} seconds=${4:-$TIMEOUT} code rc=0
  local args=(-sS --tlsv1.2 -o "$B" -w '%{http_code}' -X "$method" -H "@$W/headers" --max-time "$seconds")
  if [[ -n $body ]]; then args+=(--data-binary "@$body"); fi

  code=$(curl "${args[@]}" "$URL$path" 2>"$B.err") || rc=$? # code: the HTTP status; rc: curl's own exit code
  if ((LOG)); then echo "$(date +%T)  docling  $DOC  $method $path -> $code" >&2; fi

  if ((rc != 0)); then # no HTTP answer at all
    echo "$method $path failed: $(<"$B.err")"
    if ((rc == 60)); then return 1; fi # untrusted TLS certificate: trying again cannot help
    return 2
  fi
  if [[ $code == 2?? ]]; then return 0; fi
  echo "docling-serve $method $path returned HTTP $code: $(head -c 300 "$B")"
  case $code in
    408 | 425 | 429 | 5??) return 2 ;; # busy or broken for now
    404) if [[ $path == /v1/status/* || $path == /v1/result/* ]]; then return 2; fi ;; # the server lost the task
  esac
  return 1
}

# convert_once: one attempt at the document in $P. Submit it, wait until docling-serve has finished, fetch the reply
# into $B and check it holds a DoclingDocument. Returns 0 done, 2 worth another try, 1 give up.
convert_once() {
  local deadline=$((SECONDS + TIMEOUT)) task status polled # SECONDS: seconds since the script started (bash)

  call POST /v1/convert/source/async "$P" || return # `|| return` hands call's 1 or 2 back to the caller
  if ! task=$(jq -r '.task_id // empty' "$B" 2>/dev/null) || [[ -z $task ]]; then
    echo "no task_id: $(head -c 200 "$B")"
    return 1
  fi

  status=$(jq -r '.task_status // ""' "$B")
  while [[ $status != success && $status != failure ]]; do
    if ((SECONDS >= deadline)); then
      echo "task $task still $status after ${TIMEOUT}s: raise timeout"
      return 1
    fi
    polled=$SECONDS
    call GET "/v1/status/poll/$task?wait=10" "" 70 || return
    status=$(jq -r '.task_status // ""' "$B" 2>/dev/null) || status=""
    # A server that ignores wait=10 answers at once: pause, so the polls do not flood it.
    if ((SECONDS - polled < 2)) && [[ $status != success && $status != failure ]]; then sleep 2; fi
  done
  if [[ $status == failure ]]; then
    echo "task $task failed: $(jq -r '.error_message // "no message"' "$B")"
    return 1
  fi

  call GET "/v1/result/$task" || return
  local check='type == "object" and .status != "failure" and .status != "skipped" and .document.json_content != null'
  if ! jq -e "$check" "$B" >/dev/null 2>&1; then
    echo "docling-serve returned no DoclingDocument: $(head -c 300 "$B")"
    return 1
  fi
}

# progress TEXT: print "[n/N] TEXT". Every finished document adds a line to $W/done, so n is its line count;
# flock on file descriptor 9 (the file opened by 9>>) keeps two documents from counting at the same moment.
progress() {
  {
    flock 9
    echo >&9
    printf '[%d/%d] %s\n' "$(wc -l <"$W/done")" "$N" "$1"
  } 9>>"$W/done"
}

# The layout of <id>.raw.json in ParseBench's own docling_serve pipeline; docling's reply goes in raw_output.
JQ_RAW_REPLY='{
  request: {example_id: $id, source_file_path: $file, product_type: "parse"},
  pipeline: {pipeline_name: "docling_serve", provider_name: "docling_serve", product_type: "parse",
    config: {endpoint_url: "", timeout: 120}, per_file_timeout: null},
  pipeline_name: "docling_serve", product_type: "parse",
  raw_output: ., started_at: $started, completed_at: $completed, latency_in_ms: $ms
}'

# convert_doc ID FILE: send one document, try again after 2, 4, 8, 16 and 32 s when that may help (as ParseBench
# does), and save the reply as <id>.raw.json.
convert_doc() {
  local id=$1 file=$2 safe=${1//\//__} upload attempt rc err start_ms started ms # safe: table/x -> table__x
  DOC=$id
  B=$W/$safe.reply
  P=$W/$safe.request

  # The request: the file in base64 plus the options, uploaded under a random name (the real name stays private)
  upload=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n').${file##*.} # e.g. 3f9c...e1.pdf
  base64 -w0 "$file" | jq -Rs --slurpfile options "$W/options.json" --arg name "$upload" \
    '{sources: [{kind: "file", base64_string: ., filename: $name}], options: $options[0]}' >"$P"

  start_ms=$(date +%s%3N)
  started=$(date +%FT%T.%6N)
  for attempt in 0 1 2 3 4 5; do
    rc=0
    err=$(convert_once) || rc=$? # err: why the attempt failed
    if ((rc == 0)); then
      ms=$(($(date +%s%3N) - start_ms)) # how long the document took
      mkdir -p "$(dirname "$PIPE/$id")"
      jq -c --arg id "$id" --arg file "$file" --arg started "$started" --arg completed "$(date +%FT%T.%6N)" \
        --argjson ms "$ms" "$JQ_RAW_REPLY" "$B" >"$PIPE/$id.tmp"
      mv "$PIPE/$id.tmp" "$PIPE/$id.raw.json" # in one step, so a half-written reply never exists
      rm -f "$PIPE/$id.result.json" "$PIPE/$id.md" "$B" "$B.err" "$P" # the old conversion belongs to the old reply
      progress "ok      $id ($((ms / 1000))s)"
      return
    fi
    if ((rc != 2 || attempt == 5)); then break; fi # give up
    sleep $((2 << attempt))                        # 2, 4, 8, 16, 32 s
  done

  jq -cn --arg id "$id" --arg error "$err" '{example_id: $id, error: $error}' >"$W/failed/$safe"
  if ((FORCE)); then rm -f "$PIPE/$id.raw.json" "$PIPE/$id.result.json" "$PIPE/$id.md"; fi # never score a stale reply
  progress "FAILED  $id: ${err:0:300}"
}

# ---- running ParseBench (used by steps 5, 7 and 8)

get_parsebench() { # sets PARSEBENCH_DIR: the checkout given, else the tested release, cloned once into a cache folder
  if [[ -z ${PARSEBENCH_DIR:-} ]]; then
    PARSEBENCH_DIR=${XDG_CACHE_HOME:-$HOME/.cache}/run-parsebench/ParseBench-$PARSEBENCH_VERSION
  fi
  if [[ ! -f $PARSEBENCH_DIR/pyproject.toml ]]; then # only the cache folder can be empty; parse_flags checked the rest
    echo "  cloning  $PARSEBENCH_REPO $PARSEBENCH_VERSION (first run only)"
    local partial=$PARSEBENCH_DIR.partial # cloned under another name first, so an interrupted clone is never used
    rm -rf "$partial"
    mkdir -p "$(dirname "$PARSEBENCH_DIR")"
    if ! git clone --quiet --depth 1 --branch "$PARSEBENCH_VERSION" "$PARSEBENCH_REPO" "$partial"; then
      fail "could not clone $PARSEBENCH_REPO; check the network, or set PARSEBENCH_DIR to a ParseBench checkout"
    fi
    mv "$partial" "$PARSEBENCH_DIR"
  fi
  echo "  bench    ParseBench in $PARSEBENCH_DIR"
}

# pb ARGS: run "parse-bench ARGS" in the ParseBench checkout's environment but in the current folder, so the dataset
# lands in ./data (see ROOT). Its docling_serve provider insists on an endpoint URL that converting and scoring never
# call, hence the dummy. Running it in the background and waiting lets Ctrl+C stop it at once.
pb() {
  echo
  echo "\$ parse-bench $*"
  local with=(--with requests)
  if [[ -n $DOCLING_CORE ]]; then with+=(--with "docling-core==$DOCLING_CORE"); fi
  DOCLING_SERVE_ENDPOINT_URL=http://not-used.invalid \
    uv run --quiet --project "$PARSEBENCH_DIR" --extra docling "${with[@]}" parse-bench "$@" &
  wait $!
}

# ---- step 4: docling versions. ParseBench must read the replies with the docling-core the server runs, because the
# version it pins is older and rejects newer documents. They are saved in _metadata.json for re-scoring.

read_server_versions() {
  SERVER=null
  if ((!SKIP)); then
    local msg
    B=$W/version
    DOC=version
    if msg=$(call GET /version "" 15) && jq -e 'type == "object"' "$B" >/dev/null 2>&1; then
      SERVER=$(jq -c 'with_entries(select(.key | startswith("docling")))' "$B") # not the host's OS and kernel
    else
      echo "  version  /version not available: ${msg:-not a JSON object}"
    fi
  fi
  if [[ $SERVER == null && -f $PIPE/_metadata.json ]]; then
    SERVER=$(jq -c '.server // null' "$PIPE/_metadata.json")
  fi
  if [[ -z $DOCLING_CORE ]]; then DOCLING_CORE=$(jq -r '.["docling-core"] // empty' <<<"$SERVER"); fi
  echo "  server   $SERVER"
  echo "  convert  with docling-core ${DOCLING_CORE:-pinned by ParseBench}"
}

# ---- step 5: the documents

# One output line per document: "<id> TAB <file> TAB <categories>", for example
#   table/222876fb_page22  <ROOT>/docs/table/222876fb_page22.pdf  table
# The id is <category>/<file name without extension>, except that text_content and text_formatting share "text/":
# ParseBench keeps their results in one folder, so a document graded in both is sent once.
JQ_DOCUMENTS='[inputs | select((.pdf // "") != "")
    | (.category // (input_filename | split("/")[-1] | rtrimstr(".jsonl"))) as $c
    | {pdf, $c, id: ((if $c | IN("text_content", "text_formatting") then "text" else $c end) + "/"
                     + (.pdf | split("/")[-1] | sub("\\.[^.]*$"; "")))}]
  | group_by(.id)[]
  | select($group == "" or any(.c == $group))
  | [.[0].id, "\($root)/\(.[0].pdf)", (map(.c) | unique | join(","))]
  | @tsv'

list_documents() { # downloads the dataset into ./data when needed and fills DOCS
  local download=(download) missing
  if [[ $DATASET == parsebench-test ]]; then download+=(--test); fi
  if ! pb "${download[@]}"; then fail "downloading the dataset to $ROOT failed"; fi # quick when already there
  read_documents

  # ParseBench counts the dataset as downloaded once each folder holds one file, so files lost to an interrupted
  # download go unnoticed. Download again (the files already there are kept) before sending anything.
  missing=$(count_missing_files)
  if ((missing > 0)); then
    echo "  dataset  $missing document file(s) missing under $ROOT: downloading again"
    if ! pb "${download[@]}" --force; then fail "downloading the dataset to $ROOT failed"; fi
    read_documents
    missing=$(count_missing_files)
    if ((missing > 0)); then fail "$missing document file(s) are still missing under $ROOT"; fi
  fi
}

read_documents() { # fills DOCS from the dataset's *.jsonl files
  mapfile -t DOCS < <(jq -nr --arg root "$ROOT" --arg group "$GROUP" "$JQ_DOCUMENTS" "$ROOT"/*.jsonl)
  if ((${#DOCS[@]} == 0)); then fail "no documents${GROUP:+ in group $GROUP} under $ROOT"; fi
}

count_missing_files() { # prints how many documents in DOCS have no file on disk
  local line file missing=0
  for line in "${DOCS[@]}"; do
    IFS=$'\t' read -r _ file _ <<<"$line" # the file is the second field
    if [[ ! -f $file ]]; then missing=$((missing + 1)); fi
  done
  echo "$missing"
}

# ---- step 6: send the documents that have no saved reply yet (all of them with --force), PARALLEL at a time

send_documents() {
  mkdir -p "$PIPE" "$W/failed"
  local line id file todo=() launched=0
  for line in "${DOCS[@]}"; do
    IFS=$'\t' read -r id _ <<<"$line" # split the line at the tabs; only the id is needed here
    if ((FORCE)) || [[ ! -s $PIPE/$id.raw.json ]]; then todo+=("$line"); fi
  done

  N=${#todo[@]} # documents to send in this run; progress prints [n/N]
  banner "Parsing $N document(s) with docling-serve ($((${#DOCS[@]} - N)) already done, $PARALLEL in parallel)"
  for line in "${todo[@]}"; do
    if ((launched >= PARALLEL)); then wait -n || true; fi # a slot frees up when any document finishes
    IFS=$'\t' read -r id file _ <<<"$line"
    convert_doc "$id" "$file" & # & runs it in the background
    launched=$((launched + 1))
  done
  wait # for the last ones

  write_errors_file
  write_metadata_file
}

write_errors_file() { # _errors.json: why each document failed in this run; deleted when none failed
  find "$W/failed" -type f -exec cat {} + | jq -cs 'sort_by(.example_id) | select(length > 0)' >"$W/errors.json"
  if [[ -s $W/errors.json ]]; then
    mv "$W/errors.json" "$PIPE/_errors.json"
  else
    rm -f "$PIPE/_errors.json"
  fi
}

# _metadata.json: how the replies were made. url and options stay as written (${VAR} unresolved), because ParseBench
# copies this file into its HTML reports. server holds the docling versions that re-scoring reads back.
JQ_METADATA='{
  pipeline: {pipeline_name: "docling_serve",
    config: {tool: "run-parsebench.sh", config_name: $name, config_file: $file, url: $url, options: $options}},
  server: $server
}'

write_metadata_file() {
  jq -cn --arg name "$NAME" --arg file "$CONFIG" --arg url "$(cfg_get '.url // ""')" --argjson options "$OPTIONS" \
    --argjson server "$SERVER" "$JQ_METADATA" >"$PIPE/_metadata.json"
}

# ---- step 7: convert the replies. Old conversions go first, so a reply that fails to convert again is never scored
# from an old one.

convert_replies() {
  if [[ ! -d $PIPE ]]; then fail "no saved replies in $PIPE"; fi
  banner "Converting replies to Markdown (ParseBench)"
  find "$PIPE" -type f \( -name '*.result.json' -o -name '*.md' \) -delete
  if ! pb inference renormalize --output_dir "$PIPE" --pipeline_name docling_serve --force; then
    echo "run-parsebench: ParseBench could not convert some replies; they count as 0" >&2
  fi

  local line id result
  UNCONVERTED=()
  for line in "${DOCS[@]}"; do
    IFS=$'\t' read -r id _ <<<"$line"
    result=$PIPE/$id.result.json
    if [[ -f $result ]] && jq -ej '.output.markdown // empty' "$result" >"$PIPE/$id.md" 2>/dev/null; then
      continue # saved the Markdown, for reading
    fi
    rm -f "$PIPE/$id.md"
    UNCONVERTED+=("$id")
  done
}

# ---- step 8: score. ParseBench scores the categories whose folders hold conversions ("text" counts for both text
# categories). With one category (or --group) it writes the report at the pipeline root, else in <category>/.

score() {
  local present
  present=$(find "$PIPE" -mindepth 2 -type f -name '*.result.json' -printf '%h\n' |
    sed 's|.*/||; s/^text$/text_content\ntext_formatting/' | sort -u) # one category per line
  if [[ -n $GROUP ]]; then
    WANTED=$GROUP
  else
    WANTED=$(printf '%s\n' "${DOCS[@]}" | cut -f3 | tr , '\n' | sort -u) # the categories of the documents
  fi
  SCORED=$(comm -12 <(echo "$WANTED") <(echo "$present")) # the lines in both lists
  SINGLE=0
  if [[ -n $GROUP || $(grep -c . <<<"$present") == 1 ]]; then SINGLE=1; fi
  touch "$W/started" # reports newer than this file come from this run
  PROBLEMS=()

  if [[ -z $SCORED ]]; then return; fi
  banner "Scoring (ParseBench)"
  local args=(run docling_serve --skip_inference --input_dir "$ROOT" --output_dir "$RUN" --open_report False)
  if [[ -n $GROUP ]]; then args+=(--group "\"$GROUP\""); fi # quoted: ParseBench's CLI reads Python literals
  if ! pb "${args[@]}"; then PROBLEMS+=("parse-bench run failed"); fi
}

# ---- step 9: the summary, on screen and in summary.json

# summary.json, with ParseBench's full-precision averages, for example
#   {"config":"nemotron_baseline","dataset":"parsebench","docling_core":"2.104.0","documents":2078,
#    "failed":["text/text_ocr__article"],"not_evaluated":["table: table/x"],"scores":{"chart":0.49},"overall":0.649}
JQ_SUMMARY='{
  config: $config, dataset: $dataset, docling_core: $core, documents: $documents,
  failed: [inputs | select(. != "")],
  not_evaluated: $ARGS.positional,
  scores: $scores,
  overall: (if ($scores | length) == $n then ([$scores[]] | add / $n) else null end)
}'

print_summary() {
  # Documents ParseBench could not evaluate (mostly its 8-minute limit) are left out of that category's average. Their
  # rows in this run's _evaluation_results.csv carry the error, and the folder names the category.
  local depth=2 one="" not_evaluated
  if ((SINGLE)); then # one category: its results are at the pipeline root
    depth=1
    one=$SCORED
  fi
  mapfile -t not_evaluated < <(find "$PIPE" -mindepth "$depth" -maxdepth "$depth" -name _evaluation_results.csv \
    -newer "$W/started" -exec awk -F, -v one="$one" '/Worker error|Evaluation error|Task execution error/ {
      n = split(FILENAME, part, "/")
      print (one != "" ? one : part[n - 1]) ": " $1 # "table: table/1 timetable (1)_page27"
    }' {} +)

  banner Summary
  echo "Parsed $((${#DOCS[@]} - ${#UNCONVERTED[@]}))/${#DOCS[@]} document(s) with config '$NAME'"
  local id reason skipped
  for id in "${UNCONVERTED[@]}"; do
    reason=$(jq -r --arg id "$id" 'first(.[] | select(.example_id == $id) | .error[:300])' "$PIPE/_errors.json" \
      2>/dev/null || true)
    echo "  FAILED  $id: ${reason:-no saved reply, or ParseBench could not convert it}"
  done
  for skipped in "${not_evaluated[@]}"; do
    echo "  NOT SCORED $skipped (ParseBench could not evaluate it, so it is left out)"
  done

  echo
  echo "Scores (0-1; the metric ParseBench's leaderboard uses for each category):"
  local category metric report value values=() overall scores='{}'
  for category in $WANTED; do
    metric=${METRIC[$category]:-no metric in METRIC}
    report=$PIPE/$category/_evaluation_report.json
    if ((SINGLE)); then report=$PIPE/_evaluation_report.json; fi

    if ! grep -qx "$category" <<<"$SCORED"; then
      value="n/a  (not scored: nothing converted)"
    elif [[ ! $report -nt $W/started ]]; then # missing, or left from an earlier run
      value="n/a  (no report from ParseBench)"
      PROBLEMS+=("no report for $category")
    else
      value=$(jq -r --arg m "avg_$metric" '.aggregate_metrics[$m] | numbers' "$report")
      if [[ -n $value ]]; then
        values+=("$value")
        scores=$(jq -c --arg c "$category" --argjson v "$value" '.[$c] = $v' <<<"$scores")
        value=$(awk -v v="$value" 'BEGIN { printf "%.3f", v }') # 3 decimals
      fi
      value="${value:-n/a}  ($(jq .total_examples "$report") document(s))"
    fi
    printf '  %-16s %-32s %s\n' "$category" "$metric" "$value"
  done
  if ((${#values[@]} == ${#METRIC[@]})); then
    overall=$(printf '%s\n' "${values[@]}" | awk -v n=${#METRIC[@]} '{ s += $1 } END { printf "%.3f", s / n }')
    printf '  %-16s %-32s %s\n' Overall "mean of the ${#METRIC[@]} (leaderboard rule)" "$overall"
  fi

  echo
  echo "Reports: $PIPE/_evaluation_report*.html"
  echo "Markdown: $PIPE/<category>/<name>.md (both text categories use text/)"

  # failed arrives as input lines (an empty list still prints one empty line, hence the select); not_evaluated as --args
  printf '%s\n' "${UNCONVERTED[@]}" | jq -Rn --arg config "$NAME" --arg dataset "$DATASET" --arg core "$DOCLING_CORE" \
    --argjson documents "${#DOCS[@]}" --argjson scores "$scores" --argjson n ${#METRIC[@]} "$JQ_SUMMARY" \
    --args "${not_evaluated[@]}" >"$PIPE/summary.json"
}

# ---- step 10: the exit code, 1 when anything went wrong

finish() {
  if ((${#UNCONVERTED[@]} > MAX_FAILED)); then
    PROBLEMS+=("${#UNCONVERTED[@]} document(s) were not converted (--max-failed $MAX_FAILED)")
  fi
  if [[ -z $SCORED ]]; then PROBLEMS+=("nothing was scored"); fi
  if ((${#PROBLEMS[@]} > 0)); then
    local joined
    joined=$(printf '%s; ' "${PROBLEMS[@]}")
    fail "${joined%; }" # without the last "; "
  fi
}

main() {
  parse_flags "$@"
  load_config
  make_temp_folder
  prepare_request
  print_header
  get_parsebench
  read_server_versions
  list_documents
  if ((!SKIP)); then send_documents; fi
  convert_replies
  score
  print_summary
  finish
}

# Bash reads a script while it runs it. With main and exit on one line, bash never reads past this line, so
# editing the file during a run cannot break it.
main "$@"; exit
