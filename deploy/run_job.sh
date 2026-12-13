#!/bin/sh
set -eu
here=$(cd "$(dirname "$0")" && pwd)
lang=${1:?usage: run_job.sh <lang> <data_dir>}
data=${2:?usage: run_job.sh <lang> <data_dir>}
name="stock-$lang"
sed -e "s|__LANG__|$lang|g" -e "s|__DATA_DIR__|$data|g" "$here/k8s/job.yaml" >"/tmp/$name.yaml"
kubectl delete job "$name" --ignore-not-found --wait=true >/dev/null
start=$(date +%s%N)
kubectl apply -f "/tmp/$name.yaml" >/dev/null
kubectl wait --for=condition=complete "job/$name" --timeout=300s >/dev/null
end=$(date +%s%N)
printf '%s\t%s\n' "$lang" $(( (end - start) / 1000000 ))
