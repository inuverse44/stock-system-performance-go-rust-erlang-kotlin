# deploy

Definitions for measuring startup time: Dockerfiles for `go/`, `rust/` and `kotlin/`, the k3s Job `k8s/job.yaml`, `build_images.sh` (records image sizes, base image digests and tool versions), `one_event.sh` (a one-event TSV) and `run_job.sh` (replaces the Job, runs it, and prints the milliseconds until completion).

```
deploy/one_event.sh /tmp/stock-proto/one
script -q -c "deploy/build_images.sh" build_images.log
deploy/run_job.sh go /tmp/stock-proto/one
```

| Topic | Details |
|---|---|
| Usage | Images are built with Docker, imported into k3s, then the Job is run. `build_images.sh` prints the base image digests and the go, rustc and java versions to stderr; keep them in the record |
| Note | The Rust image is built with musl, so speed and memory differ from the gnu build used for bench. Use the musl image only for startup measurements, and measure memory under load with the gnu binary |
