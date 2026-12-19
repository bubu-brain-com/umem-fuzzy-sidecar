# umem-fuzzy-sidecar

**Find the right word even when a letter is missing.**

A query for `levnshtein` can find `levenshtein`. The service reads one tenant's timeline over HTTP, tokenizes content and builds a finite state transducer in memory. It never writes to the kernel.

## Try a search

Install stable Rust and Cargo. Use a private test tenant containing a note with the word `levenshtein`. Export SIDECAR_KERNEL_TOKEN privately before starting the process. The service requires both a tenant and a token.

```sh
cargo build --release --locked
SIDECAR_TENANT=demo SIDECAR_KERNEL_URL=http://127.0.0.1:18791 \
  ./target/release/umem-fuzzy-sidecar
```

In another terminal, request one edit of tolerance.

```sh
curl -fsS 'http://127.0.0.1:28792/fuzzy?q=levnshtein&k=1'
```

Inspect `results` and `total_matched_docs`. Each hit includes content, available source and session metadata, entry hash and the pair `twigId` and `twigPos`. Use the original hash to check a hit before relying on it. Run `bash scripts/smoke-test.sh` for a read-only readiness check.

## How it works

- The kernel must support `GET /timeline?limit=1000000` and `GET /stats` with `X-Tenant-ID` and `X-UMEM-Internal-Token`. This version needs a complete single-response snapshot that fits in memory. Missing or duplicate positions fail the build. Deleted entries are skipped at rebuild time.
- The sidecar polls message counts and replaces the index after a successful rebuild. A same-count change requires restarting the service. During an upstream outage the last good index can remain available. Health describes the local service.
- `GET /fuzzy?q=...&k=0..3` accepts an explicit distance. A swapped pair normally costs two standard Levenshtein edits. Optional adaptive mode uses 0 for 1–2 characters, 1 for 3–5 and 2 for longer queries.
- Matching query terms rank first by count, then by the sum of their best distances and finally by physical position. The result cap limits returned documents. The total is computed before truncation. Compare normalized responses after removing `took_ms`.
- `GET /health` reports the service version, tenant and index size. `GET /stats` reports index counts and rebuild duration.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `SIDECAR_TENANT` | `required` | Dedicated tenant |
| `SIDECAR_KERNEL_URL` | `http://127.0.0.1:18791` | Kernel URL |
| `SIDECAR_KERNEL_TOKEN` | `required` | Internal HTTP token |
| `SIDECAR_LISTEN` | `127.0.0.1:28792` | Local bind address |
| `SIDECAR_K` | `2` | Default distance from 0 to 3 |
| `SIDECAR_K_ADAPTIVE` | `0` | Set to 1 to adapt by length |
| `SIDECAR_MAX_RESULTS` | `50` | Positive document limit |
| `SIDECAR_SYNC_MS` | `2000` | Positive polling interval in ms |

## Linux user service

Use a trusted single-user host. Keep HTTP listeners private. From the crate directory, place the release executable in `~/.local/bin/` and the [unit](systemd/umem-fuzzy-sidecar.service) in `~/.config/systemd/user/`. Copy the [environment template](systemd/.env.example) to `~/.config/umem-fuzzy-sidecar.env`, set permissions to 0600 and supply the required values. Then run `systemctl --user daemon-reload` and `systemctl --user enable --now umem-fuzzy-sidecar.service`.

## Tests

Run these commands in the crate directory. The last line requires a compatible disposable kernel executable with initialization, timeline, stats and full verification support. The test starts its own processes on loopback with temporary storage.

```sh
cargo test --locked
cargo build --release --locked
KERNEL_BIN=/path/to/test-kernel python3 scripts/e2e.py
```

See [contributing](CONTRIBUTING.md), [security](SECURITY.md) and [release notes](CHANGELOG.md).

## License

[MIT](LICENSE). See [dependency notices](THIRD_PARTY_NOTICES.md) for the locked dependencies. The external memory kernel is distributed separately.
