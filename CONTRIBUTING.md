# Contributing

Check every change with `cargo test`, `cargo clippy --all-targets` and `cargo fmt --check`.

`cargo test` compares the emulator with the transcripts in `tests/recordings`. To record them again, install `cloudflared` and run:

```sh
CLOUD_TASKS_PROJECT=<id> CLOUD_TASKS_LOCATION=<id> CLOUD_TASKS_SERVICE_ACCOUNT=<email> CLOUD_TASKS_TOKEN=$(gcloud auth print-access-token) cargo test --test conformance -- --ignored record
```

Record in a sandbox project, since a run creates and deletes queues there. The service account must be in that project, and you need permission to act as it.
