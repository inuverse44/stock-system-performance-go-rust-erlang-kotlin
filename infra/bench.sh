#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(dirname "$HERE")"
CMD="${1:?usage: bench.sh bootstrap|plan|start|collect|abort|discard|destroy}"
PROJECT="${PROJECT:?}"
BLOCKED_ACCOUNT_DOMAIN="${BLOCKED_ACCOUNT_DOMAIN:?}"
GCLOUD_CONFIG="${GCLOUD_CONFIG:-personal-bench}"
SRC_PATHS="${SRC_PATHS:-compare go rust kotlin erlang scripts synth deploy}"
SKIP="${SKIP:-compare/REPORT.md}"
SRC_TGZ="${SRC_TGZ:-/tmp/src.tgz}"
VARS=(-var "project=$PROJECT" -var "blocked_account_domain=$BLOCKED_ACCOUNT_DOMAIN" -var "src_tgz=$SRC_TGZ")
BUCKET="gs://$PROJECT-bench"
STATE_BUCKET="$PROJECT-tfstate"
STATE_PREFIX="${STATE_PREFIX:-bench}"
REGION="${REGION:-us-central1}"
GC=(gcloud --configuration "$GCLOUD_CONFIG" --project "$PROJECT")

sha256_of() {
  if command -v sha256sum > /dev/null 2>&1; then
    sha256sum "$@"
  else
    shasum -a 256 "$@"
  fi
}

sha256_check() {
  if command -v sha256sum > /dev/null 2>&1; then
    sha256sum -c "$1"
  else
    shasum -a 256 -c "$1"
  fi
}

tf() {
  local token
  token="$("${GC[@]}" auth print-access-token)"
  GOOGLE_OAUTH_ACCESS_TOKEN="$token" terraform -chdir="$HERE" "$@"
}

tf_init() {
  tf init -input=false -backend-config="bucket=$STATE_BUCKET" -backend-config="prefix=$STATE_PREFIX" "$@"
}

check_account() {
  local acct proj
  acct="$(gcloud --configuration "$GCLOUD_CONFIG" config get-value account 2>/dev/null)"
  proj="$(gcloud --configuration "$GCLOUD_CONFIG" config get-value project 2>/dev/null)"
  [[ -n "$acct" ]] || { echo "gcloud configuration $GCLOUD_CONFIG has no account"; exit 1; }
  shopt -s nocasematch
  if [[ "$acct" == *"@$BLOCKED_ACCOUNT_DOMAIN" ]]; then
    echo "refusing to run with account in the blocked domain $acct"
    exit 1
  fi
  shopt -u nocasematch
  [[ "$proj" == "$PROJECT" ]] || { echo "project $proj of configuration $GCLOUD_CONFIG differs from $PROJECT"; exit 1; }
  echo "account=$acct project=$proj"
}

ID_FILE="$REPO/.bench-run-id"

compute_run_id() {
  [[ -f "$SRC_TGZ" ]] || { echo "$SRC_TGZ is missing. Run start first"; exit 1; }
  sha256_of "$SRC_TGZ" | cut -c1-8
}

run_id() {
  if [[ -n "${RUN_ID:-}" ]]; then
    echo "$RUN_ID"
  elif [[ -f "$ID_FILE" ]]; then
    cat "$ID_FILE"
  else
    echo "run_id is unknown. Run start first or pass RUN_ID"
    exit 1
  fi
}

list_files() {
  git -C "$REPO" ls-tree -r -l HEAD -- $SRC_PATHS | awk -F'\t' -v skip="$SKIP" 'BEGIN{n=split(skip,s," "); for(i=1;i<=n;i++) x[s[i]]=1} !($2 in x)'
}

prepare_src() {
  check_account
  LIST="$(list_files)"
  echo "$LIST"
  BAD="$(echo "$LIST" | awk -F'\t' '{n=split($1,a," "); p=tolower($2); if (a[n]+0 > 1048576 || p !~ /(\.(go|rs|erl|hrl|kt|kts|py|sh|toml|mod|sum|lock|yaml|yml|md)|(^|\/)(makefile|dockerfile|rebar\.config)|^erlang\/stock-erl|^scripts\/stock-kt)$/) print $2}')"
  [[ -z "$BAD" ]] || { echo "files that cannot be sent:"; echo "$BAD"; exit 1; }
  read -r -p "Send this list to $PROJECT. Type yes to continue: " OK
  [[ "$OK" == yes ]] || exit 1
  FILES=()
  while IFS= read -r f; do [[ -z "$f" ]] || FILES+=("$f"); done < <(echo "$LIST" | cut -f2)
  [[ ${#FILES[@]} -gt 0 ]] || { echo "the list to send is empty. Check SRC_PATHS"; exit 1; }
  GIT_LITERAL_PATHSPECS=1 git -C "$REPO" archive --format=tar.gz -o "$SRC_TGZ" HEAD -- "${FILES[@]}"
  diff <(tar tzf "$SRC_TGZ" | grep -v '/$' | sort) <(printf '%s\n' "${FILES[@]}" | sort) || { echo "the tar contents differ from the list. Not sending"; exit 1; }
}

case "$CMD" in
bootstrap)
  check_account
  if "${GC[@]}" storage buckets describe "gs://$STATE_BUCKET" > /dev/null 2>&1; then
    echo "gs://$STATE_BUCKET already exists"
  else
    read -r -p "Create the state bucket gs://$STATE_BUCKET in $REGION (versioned, not public). Type yes to continue: " OK
    [[ "$OK" == yes ]] || exit 1
    "${GC[@]}" storage buckets create "gs://$STATE_BUCKET" --location="$REGION" --uniform-bucket-level-access --public-access-prevention
    "${GC[@]}" storage buckets update "gs://$STATE_BUCKET" --versioning
  fi
  STATE_URL="gs://$STATE_BUCKET/$STATE_PREFIX/default.tfstate"
  if "${GC[@]}" storage ls "$STATE_URL" > /dev/null 2>&1; then
    if [[ -s "$HERE/terraform.tfstate" ]]; then
      echo "$STATE_URL already exists and a local terraform.tfstate is present. Not migrating."
      echo "Rename or delete the local file after checking that the bucket copy is the one to keep."
      exit 1
    fi
    tf_init
  elif [[ -s "$HERE/terraform.tfstate" ]]; then
    echo "Moving the local terraform.tfstate to $STATE_URL"
    tf init -backend-config="bucket=$STATE_BUCKET" -backend-config="prefix=$STATE_PREFIX" -migrate-state
    mv "$HERE/terraform.tfstate" "$HERE/terraform.tfstate.migrated"
    echo "Moved. The local file is now terraform.tfstate.migrated."
  else
    tf_init
  fi
  ;;
start)
  prepare_src
  RID="$(compute_run_id)"
  if [[ -n "$("${GC[@]}" storage ls "$BUCKET/results/$RID/" 2>/dev/null || true)" ]]; then
    echo "results of a previous run remain in $BUCKET/results/$RID/. Run collect, then start"
    exit 1
  fi
  echo "$RID" > "$ID_FILE"
  tf_init
  tf apply "${VARS[@]}" -var run=true ${TF_EXTRA_ARGS:-}
  echo "run_id=$RID"
  ;;
plan)
  prepare_src
  tf_init
  tf plan "${VARS[@]}" -var run=false
  tf plan "${VARS[@]}" -var run=true
  ;;
collect)
  check_account
  tf_init
  RID="$(run_id)"
  OUT="$REPO/results/$RID-$(date +%Y%m%d-%H%M%S)"
  mkdir -p "$OUT"
  STATE=""
  until [[ -n "$STATE" ]]; do
    if "${GC[@]}" storage ls "$BUCKET/results/$RID/DONE" > /dev/null 2>&1; then
      STATE=DONE
    elif "${GC[@]}" storage ls "$BUCKET/results/$RID/FAILED" > /dev/null 2>&1; then
      STATE=FAILED
    else
      VMS="$("${GC[@]}" compute instances list --format="value(name)")" || { echo "failed to list VMs. Stopping"; exit 1; }
      [[ -n "$VMS" ]] || { echo "no VM (aborted or timed out)"; STATE=GONE; }
      [[ -n "$STATE" ]] || sleep 60
    fi
  done
  COPIED=0
  if "${GC[@]}" storage cp -r "$BUCKET/results/$RID/*" "$OUT"/ && [[ -n "$(ls -A "$OUT")" ]]; then
    COPIED=1
  else
    echo "copy failed. Keeping the results in the bucket"
  fi
  if [[ "$STATE" == FAILED ]]; then
    echo "the VM failed to write its results. Keeping the VM and the bucket results. results: $OUT"
    exit 1
  fi
  if [[ "$COPIED" == 1 && "$STATE" == DONE ]]; then
    (cd "$OUT" && sha256_check SHA256SUMS) || { echo "sha256 mismatch. Keeping the VM and the bucket results. abort deletes the VM"; exit 1; }
  fi
  tf apply "${VARS[@]}" -var run=false
  if [[ "$COPIED" == 1 && "$STATE" == DONE ]]; then
    "${GC[@]}" storage rm -r "$BUCKET/results/$RID"
  fi
  "${GC[@]}" compute instances list --format="value(name)"
  "${GC[@]}" compute disks list --format="value(name)"
  echo "state=$STATE results: $OUT"
  ;;
abort)
  check_account
  tf_init
  tf apply "${VARS[@]}" -var run=false
  "${GC[@]}" compute instances list --format="value(name)"
  "${GC[@]}" compute disks list --format="value(name)"
  ;;
discard)
  check_account
  tf_init
  RID="$(run_id)"
  read -r -p "Discard $BUCKET/results/$RID. Type yes to continue: " OK
  [[ "$OK" == yes ]] || exit 1
  "${GC[@]}" storage rm -r "$BUCKET/results/$RID"
  rm -f "$ID_FILE"
  ;;
destroy)
  check_account
  tf_init
  if [[ -n "$("${GC[@]}" storage ls "$BUCKET/results/" 2>/dev/null || true)" && "${FORCE:-}" != 1 ]]; then
    echo "results remain in $BUCKET/results/. Run collect, then destroy. To discard them, set FORCE=1"
    exit 1
  fi
  tf destroy "${VARS[@]}"
  ;;
*)
  echo "usage: bench.sh bootstrap|plan|start|collect|abort|discard|destroy"
  exit 1
  ;;
esac
