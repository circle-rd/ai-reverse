#!/usr/bin/env bash
# Install the reverse-gpu node for the current user (systemd --user + rootless Podman).
#
# The agent installer next to this directory targets a docker-compose deployment;
# the GPU node must start containers, so it runs on the host as an unprivileged
# user instead (AGENTS.md exception E4).
set -euo pipefail
umask 077
IFS=$'\n\t'

readonly SCRIPT_NAME="deploy/gpu/install.sh"
readonly PREFIX="${PREFIX:-$HOME/.local}"
readonly BIN_DIR="$PREFIX/bin"
readonly CONF_DIR="$HOME/.config/reverse-gpu"
readonly DATA_DIR="$HOME/.local/share/reverse-gpu"
readonly UNIT_DIR="$HOME/.config/systemd/user"

die() { printf '%s: %s\n' "$SCRIPT_NAME" "$*" >&2; exit 1; }
say() { printf '%s\n' "$*"; }

usage() {
    cat <<EOF
$SCRIPT_NAME - install the reverse-gpu node for the current user

Usage: $SCRIPT_NAME --team SLUG --image IMAGE [options]

  --team SLUG       team (organization) slug; the pool is gpu://<SLUG>
  --image IMAGE     sandbox image pinned by digest (image@sha256:<64 hex>)
  --relay URL       relay origin (default: https://relay.circle-cyber.com)
  --issuer URL      identity-provider origin (default: https://auth.circle-cyber.com)
  --binary PATH     reverse-gpu binary (default: target/release/reverse-gpu)
  --indexes LIST    comma-separated NVIDIA indexes (default: 0)
  --max-jobs N      concurrent jobs (default: 2)
  --dry-run         print what would be installed
EOF
}

TEAM=""
IMAGE=""
RELAY="https://relay.circle-cyber.com"
ISSUER="https://auth.circle-cyber.com"
BINARY="target/release/reverse-gpu"
INDEXES="0"
MAX_JOBS="2"
DRY_RUN=0

while [ $# -gt 0 ]; do
    case "$1" in
        --team) TEAM="${2:?--team needs a value}"; shift ;;
        --image) IMAGE="${2:?--image needs a value}"; shift ;;
        --relay) RELAY="${2:?--relay needs a value}"; shift ;;
        --issuer) ISSUER="${2:?--issuer needs a value}"; shift ;;
        --binary) BINARY="${2:?--binary needs a value}"; shift ;;
        --indexes) INDEXES="${2:?--indexes needs a value}"; shift ;;
        --max-jobs) MAX_JOBS="${2:?--max-jobs needs a value}"; shift ;;
        --dry-run) DRY_RUN=1 ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown option: $1 (try --help)" ;;
    esac
    shift
done

[ -n "$TEAM" ] || die "--team is required"
[ -n "$IMAGE" ] || die "--image is required"
if [[ ! "$IMAGE" =~ ^[A-Za-z0-9][A-Za-z0-9._/-]*@sha256:[0-9a-f]{64}$ ]]; then
    die "--image must be a pinned image reference (image@sha256:<64 lowercase hex>)"
fi
[ "$(id -u)" -ne 0 ] || die "run as your own user, not as root"
[ -x "$BINARY" ] || die "binary not found: $BINARY (build with cargo build --release --locked -p reverse-gpu)"
command -v podman >/dev/null 2>&1 || die "rootless Podman is required"
podman_info="$(podman info --format json)"
compact="$(printf '%s' "$podman_info" | tr -d ' \n')"
case "$compact" in
    *'"rootless":true'*) ;;
    *) die "podman does not report itself rootless for this user" ;;
esac

run() {
    if [ "$DRY_RUN" -eq 1 ]; then
        printf '+ %s\n' "$*"
    else
        "$@"
    fi
}

run mkdir -p "$BIN_DIR" "$CONF_DIR" "$DATA_DIR" "$UNIT_DIR"
run install -m 755 "$BINARY" "$BIN_DIR/reverse-gpu"
UNIT_DST="$UNIT_DIR/reverse-gpu.service"
if [ "$DRY_RUN" -eq 1 ]; then
    printf '+ render %s -> %s\n' "$(dirname "$0")/reverse-gpu.service" "$UNIT_DST"
else
    sed "s|@BIN_DIR@|$BIN_DIR|g" "$(dirname "$0")/reverse-gpu.service" > "$UNIT_DST"
    chmod 644 "$UNIT_DST"
fi

if [ -f "$CONF_DIR/env" ]; then
    say "keeping existing $CONF_DIR/env"
else
    if [ "$DRY_RUN" -eq 1 ]; then
        printf '+ write %s\n' "$CONF_DIR/env"
    else
        cat >"$CONF_DIR/env" <<EOF
GPU_TEAM=$TEAM
GPU_RELAY_URL=$RELAY
GPU_AUTH_ISSUER=$ISSUER
GPU_AUTH_CLIENT_ID=reverse-agent
GPU_AUTH_SCOPE=openid profile offline_access gpu:serve
GPU_CREDENTIAL_FILE=$DATA_DIR/credential
GPU_IMAGE=$IMAGE
GPU_ALLOWED_INDEXES=$INDEXES
GPU_MAX_JOBS=$MAX_JOBS
GPU_RUNTIME=podman
EOF
        chmod 600 "$CONF_DIR/env"
    fi
fi

run systemctl --user daemon-reload
run systemctl --user enable --now reverse-gpu
if [ "$DRY_RUN" -eq 0 ]; then
    loginctl enable-linger "$USER" || say "warning: enable lingering with: sudo loginctl enable-linger $USER"
fi

say ""
say "reverse-gpu is installed."
say "  Status:  systemctl --user status reverse-gpu"
say "  Logs:    journalctl --user -u reverse-gpu -f"
say "  Approve: the first start prints a verification URL and code in the logs."
say ""
say "NVIDIA CDI must expose devices to rootless Podman, e.g. run as root:"
say "  nvidia-ctk cdi generate --output=/etc/cdi/nvidia.yaml"
