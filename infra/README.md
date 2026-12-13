# infra: cloud benchmarks

```
gcloud config configurations create personal-bench
PROJECT=<your-project> BLOCKED_ACCOUNT_DOMAIN=<domain to refuse> infra/bench.sh bootstrap
PROJECT=<your-project> BLOCKED_ACCOUNT_DOMAIN=<domain to refuse> infra/bench.sh plan
PROJECT=<your-project> BLOCKED_ACCOUNT_DOMAIN=<domain to refuse> infra/bench.sh start
PROJECT=<your-project> BLOCKED_ACCOUNT_DOMAIN=<domain to refuse> infra/bench.sh collect
```

To stop a run midway, delete the VM with `infra/bench.sh abort`; discard the results in the bucket with `infra/bench.sh discard`.

| Topic | Details |
|---|---|
| Prerequisite | Create the gcloud configuration `personal-bench` with a personal account and project. It stops if the account is in the blocked domain. Terraform runs with the token from `gcloud auth print-access-token` |
| Terraform state | Kept in `gs://<project>-tfstate` (versioned, not public). Run `infra/bench.sh bootstrap` once to create the bucket and move a local `terraform.tfstate` into it (the local file is renamed to `terraform.tfstate.migrated`). It stops if the bucket already holds a state and a local one is present. `plan`, `start`, `collect`, `abort` and `destroy` then work from any machine with the personal gcloud configuration. The bucket is not managed by Terraform, so `destroy` leaves it |
| Where results go | `results/<first 8 hex digits of the sha256 of the source tar>/` in the bucket. `start` stops if results of a previous run remain. `collect` copies them locally and deletes them from the bucket only if the sha256 matches |
| Quota | For c3d, look at the C3D vCPU limit for us-central1 in the console, not `CPUS`. 16 or more are needed. If `PREEMPTIBLE_CPUS` has ever been requested, spot VMs may use only that allocation [unverified] |
| When refused | If spot is refused for lack of capacity or quota, run `start` again with `TF_VAR_zone=us-central1-b` or `TF_VAR_spot=false` |
| Forgotten VMs | The VM deletes itself after 8 hours. `destroy` stops if `results/` is not empty. To discard, use `FORCE=1` |
| Phases | `TF_VAR_phases="install build scenes"` (or `"install build rampd"` for the doubling scene) limits what `compare/run_cloud.sh` runs on the VM (words from install, build, startup, memory, tput, rate, scenes, rampd; anything else is refused). Empty, the default, runs every phase except rampd, which is run only when named |
| Settings | `TF_VAR_bench_env='{"RATE_QUEUES":"32 256 2048 8192","MIN_STAGE_SECONDS":"32"}'` is exported on the VM before `compare/run_cloud.sh` starts. Keys must be names `compare/run_cloud.sh` reads (not `PHASES`, which has `phases`); values may hold only letters, digits, spaces, dots, underscores and hyphens. Empty, the default, leaves every default of `compare/run_cloud.sh` as it is |
