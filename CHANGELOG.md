# Changelog

All notable changes to the agent, the GPU node and the relay are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Fixed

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
- Relay: a job whose wallet debit keeps failing (three consecutive ticks) is
  cancelled and its GPUs released, instead of running on unpaid; a single
  transient failure no longer stops a job.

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
  usage record per completed paid job (free pools are not billed and record no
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
