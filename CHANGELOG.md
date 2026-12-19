# Changelog

All notable changes to the agent, the GPU node and the relay are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.4.1] - 2026-12-19

### Changed

- **Breaking:** GPU resources are no longer tied to teams. `gpu://<team-slug>`
  is gone; a node is a resource `gpu://u-<user>/<name>` where the name comes
  from `GPU_NAME` (or `<hostname>-<random>` by default). `GPU_TEAM` is removed
  from `reverse-gpu`; `deploy-gpu.sh` takes `--name` instead of `--team`.
  Sharing is handled by grants on the resource in auth-service, exactly like
  models; pricing and the device cap are per resource.
- Relay: the job API is now `POST /gpu/v1/jobs` with the resource in the body
  (`resource`, plus optional `context`: `mine` (default), `worldwide` or
  `org:<id>`). `gpu://auto` ranks every online resource the caller is allowed to
  use that can serve the job — cheapest first, then least loaded — and falls back
  to the next one when the first fills up; a resource whose owner allows fewer
  devices than the job asks is not ranked. No accessible resource at all answers
  `403 no_accessible_gpu`, a resource list whose decisions all deny the job
  answers `403 denied`, a resource that could not be checked answers
  `502 authorization_unavailable` and no capacity answers `503 gpu_unavailable`.
  Explicit resources answer as before. `GpuApiState`/errors: `pool_busy` → `resource_busy`,
  `pool_unavailable` → `resource_unavailable`, `gpus_exceed_pool_limit` →
  `gpus_exceed_resource_limit`.
- Relay: the provider usage record is no longer posted to auth-service. A job
  that accrued a cost now emits a signed usage event to raiversed
  (`POST <usage URL>`; the inventory URL with its last path segment replaced by
  `usage`, or `RELAY_USAGE_URL`) carrying `leaseId`, `resourceUri`, `nodeId`,
  `gpus`, `startedAtMs`, `endedAtMs`, `billedSeconds` and `costUsd`; the event
  reports the window of the final debit. A job that accrued no cost emits no
  event, so a free job never enters the provider usage ledger. Delivery is
  retried and spooled to `RELAY_GPU_USAGE_SPOOL`, which is now required (an
  absolute path in a durable volume, 1 MiB cap) when GPU sharing is enabled.
  Wallet debit amounts are unchanged; debits now carry
  `metadata {kind, resource, gpuSeconds, gpus}`.
- The inventory answer carries per-resource settings (`gpuSettings[].resourceUri`)
  and nodes report `resourceName`/`resourceUri`; settings are keyed and validated
  per resource.
- auth-service is not required for GPU metering; it only authorizes the resource
  URI and debits the wallet as before.
- `reverse-gpu`: a generated node name is now kept next to the credential, so a
  restart keeps the same `gpu://u-<user>/<name>` resource instead of publishing
  a new one; the name is still overridable with `GPU_NAME`.
- Relay: a node built before resources replaced teams still attaches — its
  `teamSlug` becomes its resource name — and the alias is removed once no such
  node is deployed.
- CI no longer publishes `jupyverse-base` from a pull request: the base job only
  validates the recipe, the sandbox jobs build on the published base by digest,
  and the release and nightly builds consume the base they just pushed by
  digest.

### Fixed

- `reverse-core`: an origin with port `0` or outside `1..65535` is refused by
  `BaseUrl` (relay, issuer, engine, hub) instead of silently using the scheme default.
- `deploy.sh`: `--upstream` validates `AGENT_UPSTREAM_URL` before configuration is
  written: the engine must be plain HTTP (TLS is refused), and a non-loopback
  plain-HTTP engine requires `--insecure` at install time instead of failing when
  the agent starts. Loopback is matched on the exact host (`localhost`, `::1`,
  `127.x.y.z`), so `localhost.evil` or `127.evil.com` still require `--insecure`.
  Origins that carry credentials, a path, a query or a malformed host or port are
  refused for the relay, the issuer and the engine, as the agent itself refuses them.
- `reverse-agent`: llama.cpp model facts and engine slots are read even when
  `/props` is larger than the small probe cap, because the response embeds the
  full chat template (hundreds of KiB on recent builds), up to a 4 MiB cap; such
  engines were previously left unclassified with no context window and unknown
  slot count.
- `reverse-gpu`: a job killed by its timeout no longer leaves the sandbox
  running — the podman container is removed explicitly when the run future is
  dropped (`--rm` never ran because `kill_on_drop` only signals the podman
  process).
- `reverse-gpu`: when the tunnel to the relay drops, the node now cancels every
  running job before reconnecting, so the relay — which drops the node and its
  leases — never re-grants GPUs that a still-running job occupies.
- `reverse-gpu` image runner: the kernel now writes the result JSON to the
  sandbox filesystem and the runner reads it back, instead of parsing the
  kernel's repr of the payload, which produced unparseable frames.
- `reverse-gpu`: a `gpu:serve` scope list missing `gpu:serve` or containing
  `tunnel:serve` is refused at startup; a zero `GPU_*` limit now names the
  offending variable; `GPU_MAX_JOB_BYTES` now defaults to the size of the
  base64-encoded args cap plus the code cap.
- `reverse-gpu`: `nvidia-smi` is time-bounded and its failures no longer fall
  back to fabricated devices; a GB10 (`[N/A]` memory) still gets its share of
  system memory, and malformed rows are skipped, not fatal.
- Relay: GPU tunnels count against `RELAY_MAX_TUNNELS_PER_USER` while they are
  still registering, not only after registration; the GPU scope must be a single
  token different from `RELAY_AUTH_SCOPE`; GPU pool settings in the inventory
  answer are validated independently of the model settings (an invalid entry is
  dropped, model pricing still applies), and a missing `gpuSettings` leaves the
  pool prices untouched.
- Relay: a debit that fails and is retried charges the same idempotency window,
  so a window is never charged twice; the lease counter excludes nothing and the
  usage record sums the rounded amounts actually debited.
- `reverse-gpu`: a terminal event that cannot be delivered within the send
  timeout is logged instead of vanishing silently, the host probe runs off the
  async workers, and a crashed probe is reported as such.
- Relay: a job whose submit fails after the node may have started it is now
  cancelled on the node; a body read timeout returns 408 (only a body larger
  than the cap returns 413); cancellation waits for the node to stop the sandbox,
  and a cancel the node never confirms retains the lease instead of releasing
  the GPUs.
- Reconnecting a GPU node keeps the leases it held (they are released when they
  would have expired, or when the job reports back), and a job that never reports
  is reclaimed once the lease TTL passes, instead of freeing the device under a
  running job.
- Relay: a job whose wallet debit keeps failing (three consecutive ticks) is
  cancelled and its GPUs released, instead of running on unpaid; a single
  transient failure no longer stops a job.
- Relay: the usage event now reports the window the final debit charged, the
  spool no longer holds its lock across HTTP retries, runs its filesystem work
  off the async workers, counts the newline against its 1 MiB cap, keeps the
  events appended during a flush and bounds the flush that runs at shutdown.
- Relay: an invalid `gpuSettings` entry (a legacy `teamSlug`, a missing
  `resourceUri`, a price that is not a plain decimal) drops only the GPU
  settings instead of rejecting the whole inventory answer; an attach that
  answers with another resource's URI and an accessible-resource list holding an
  invalid URI are refused instead of being accepted or silently filtered.
- `reverse-gpu`: a failure to draw random bytes for the node name is a startup
  error instead of a name made of zeros.

## [0.4.0] - 2026-12-07

### Added

- `reverse-gpu`: a node that joins the GPU pool of a team (`gpu://<team-slug>`),
  validates `GPU_*` at startup, authenticates through the device flow with the
  `gpu:serve` scope, serves `/_agent/gpu` and `/_agent/gpu/jobs[/{id}/cancel]` as
  bounded NDJSON, enforces per-pool capacity, per-user limits, device indexes,
  timeout and cancellation, and starts one rootless Podman container per job with
  no network, no host mount, no capability and only the granted
  `nvidia.com/gpu=<idx>` devices. A fake runtime supports dry runs; the pinned
  CUDA/Jupyter image, installer and systemd unit live in `deploy/gpu*`.
- Relay: GPU tunnel kind from the token scope, `/_agent/gpu` probe and auth-service
  attach/pool sync at tunnel open, a pool registry with leases and prices, the
  public `POST /gpu/v1/pools/{slug}/jobs` and `DELETE /gpu/v1/jobs/{id}` routes,
  offline `gpu:execute` verification, wallet `canSpend` and debits, one provider
  usage record per paid job that accrued cost, including jobs cancelled by timeout,
  tunnel loss or repeated debit failure (free pools are not billed and record no
  usage), and GPU nodes/prices in the signed inventory.
- `reverse-core`: GPU wire types (`GpuInfo`, `GpuJobRequest`, `GpuEvent`,
  `GpuJobSubmission`), `TunnelKind` and the GPU inventory fields.

### Changed

- `reverse-agent`: the device flow and tunnel are generic over a `NodeConfig` and
  a `TunnelHandler` (`tunnel::run_with`), so the GPU node reuses them without
  copying the connection loop. The agent path is unchanged.

### Security

- The GPU sandbox never receives the user's token, identity or IP; its routes are
  relay-initiated and absent from the model proxy allowlist. The node runs as an
  unprivileged user (exception E4 in `AGENTS.md`) and never mounts a runtime socket.
