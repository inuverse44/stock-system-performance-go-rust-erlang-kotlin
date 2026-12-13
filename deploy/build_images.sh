#!/bin/sh
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
langs=${LANGS:-"go rust kotlin"}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
printf 'lang\tsize_bytes\tsave_gzip_bytes\n'
for lang in $langs; do
  tag="stock-bench/$lang:local"
  docker build -q -f "$here/$lang/Dockerfile" -t "$tag" "$root" >/dev/null
  size=$(docker image inspect "$tag" --format '{{.Size}}')
  docker save -o "$tmp/$lang.tar" "$tag"
  gz=$(gzip -c "$tmp/$lang.tar" | wc -c)
  printf '%s\t%s\t%s\n' "$lang" "$size" "$gz"
done
printf '\nbase\tdigest\n' >&2
for lang in $langs; do
  for base in $(sed -n 's/^FROM \([^ ]*\).*/\1/p' "$here/$lang/Dockerfile"); do
    d=$(docker image inspect "$base" --format '{{index .RepoDigests 0}}' 2>/dev/null || echo unknown)
    printf '%s\t%s\n' "$base" "$d" >&2
  done
done
printf '\ntool\tversion\n' >&2
for lang in $langs; do
  case "$lang" in
    go) v=$(docker run --rm --entrypoint go "$(sed -n 's/^FROM \([^ ]*\) AS build/\1/p' "$here/go/Dockerfile")" version) ;;
    rust) v=$(docker run --rm --entrypoint rustc "$(sed -n 's/^FROM \([^ ]*\) AS build/\1/p' "$here/rust/Dockerfile")" --version) ;;
    kotlin) v=$(docker run --rm --entrypoint java "$(sed -n 's/^FROM \([^ ]*\)$/\1/p' "$here/kotlin/Dockerfile" | tail -1)" -version 2>&1 | tr '\n' ' ') ;;
    *) v=unknown ;;
  esac
  printf '%s\t%s\n' "$lang" "$v" >&2
done
