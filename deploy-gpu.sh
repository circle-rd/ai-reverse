#!/usr/bin/env bash
# RAIVERSED GPU node deployment.
#
# Installs and starts the reverse-gpu node on one machine. The node dials out to
# the relay; it publishes no port. Run as a non-root user with sudo rights:
#
#   curl -fsSL https://github.com/circle-rd/ai-reverse/releases/latest/download/deploy-gpu.sh -o deploy-gpu.sh
#   chmod +x deploy-gpu.sh
#   ./deploy-gpu.sh --name my-rig
#
set -euo pipefail
umask 077
IFS=$'\n\t'

readonly SCRIPT_NAME="deploy-gpu.sh"
readonly DEFAULT_NODE_IMAGE="ghcr.io/circle-rd/ai-reverse-gpu:nightly"
# A tag is accepted here because the installer resolves it to its immutable
# @sha256 digest before writing the stack; reverse-gpu rejects tag-only images.
readonly SANDBOX_IMAGE_REGISTRY="ghcr.io/circle-rd/jupyverse-gpu"
readonly SUPPORTED_PYTHON="3.12 3.13 3.14"
readonly DEFAULT_SANDBOX_VERSIONS="3.14"
readonly DEFAULT_RELAY="https://relay.circle-cyber.com"
readonly DEFAULT_ISSUER="https://auth.circle-cyber.com"
readonly DEFAULT_CLIENT_ID="reverse-agent"
readonly DEFAULT_SCOPE="openid profile offline_access gpu:serve"
readonly MIN_DOCKER="27.0.0"
readonly MIN_COMPOSE="2.20.0"

GPU_NAME="${GPU_NAME:-}"
GPU_HOSTNAME="${GPU_HOSTNAME:-}"
GPU_MACHINE_ID="${GPU_MACHINE_ID:-}"
GPU_MACHINE_ID_FILE="${GPU_MACHINE_ID_FILE:-}"
NODE_IMAGE="${GPU_NODE_IMAGE:-$DEFAULT_NODE_IMAGE}"
SANDBOX_VERSIONS="$DEFAULT_SANDBOX_VERSIONS"
declare -A SANDBOX_IMAGE_OVERRIDES=()
DEFAULT_PYTHON=""
RELAY="$DEFAULT_RELAY"
ISSUER="$DEFAULT_ISSUER"
CLIENT_ID="$DEFAULT_CLIENT_ID"
ALLOWED_INDEXES="0"
MAX_JOBS=2
GPU_MEMORY_MB=16384
GPU_CPUS=8
GPU_PIDS=2048
GPU_TMPFS_MB=8192
GPU_MAX_TIMEOUT_SECS=3600
GPU_MAX_CODE_BYTES=4194304
INSTALL_DIR=""
TARGET_USER=""
DRY_RUN=0
SKIP_PULL=0
SKIP_PACKAGES=0

log() { printf '%s\n' "$*" >&2; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

usage() {
    cat <<EOF
$SCRIPT_NAME - deploy the RAIVERSED reverse-gpu node on one machine

Usage: $SCRIPT_NAME [--name NAME] [options]

  --name NAME            resource name (default: <hostname>-<random>)
  --hostname NAME        local hostname to report in your private inventory (default: not reported)
  --machine-id-file PATH file holding the 32-hex machine id (e.g. /etc/machine-id);
                         its content is copied into the node's .env (default: not reported)
  --image IMAGE          node image (default: $DEFAULT_NODE_IMAGE)
  --sandbox-images LIST  comma-separated Python runtimes to install (default: $DEFAULT_SANDBOX_VERSIONS)
  --sandbox-image V=IMG  override the image for one runtime, repeatable (V in 3.12,3.13,3.14)
  --default-python V     runtime for requests without pythonVersion (default: highest selected)
  --indexes LIST         comma-separated NVIDIA indexes (default: 0)
  --max-jobs N           concurrent jobs (default: 2)
  --memory-mb N          memory limit per sandbox in MiB (default: 16384)
  --cpus N               CPUs allocated per sandbox (default: 8)
  --pids N               PID limit per sandbox (default: 2048)
  --tmpfs-mb N           sandbox temporary storage in MiB (default: 8192)
  --max-timeout-secs N   maximum job duration in seconds (default: 3600)
  --max-code-bytes N     maximum Python source size in bytes (default: 4194304)
  --relay URL            relay origin (default: $DEFAULT_RELAY)
  --issuer URL           identity-provider origin (default: $DEFAULT_ISSUER)
  --client-id ID         OAuth device-flow client id (default: $DEFAULT_CLIENT_ID)
  --install-dir DIR      install directory (default: ~/.reverse-gpu)
  --skip-packages        do not install or upgrade Debian packages
  --skip-pull            reuse the node image in Docker and sandbox images in the user's Podman store
  --user USER            run as this user (only when invoked as root)
  --dry-run              show what would be done, change nothing
  -h, --help             this help

Environment: GPU_NAME, GPU_HOSTNAME, GPU_MACHINE_ID_FILE, GPU_NODE_IMAGE, sudo rights for system packages.
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --name) GPU_NAME="${2:?--name needs a value}"; shift ;;
        --hostname) GPU_HOSTNAME="${2:?--hostname needs a value}"; shift ;;
        --machine-id-file) GPU_MACHINE_ID_FILE="${2:?--machine-id-file needs a value}"; shift ;;
        --image) NODE_IMAGE="${2:?--image needs a value}"; shift ;;
        --sandbox-images) SANDBOX_VERSIONS="${2:?--sandbox-images needs a value}"; shift ;;
        --sandbox-image)
            entry="${2:?--sandbox-image needs VERSION=IMAGE}"
            version="${entry%%=*}"
            image="${entry#*=}"
            [ "$version" != "$entry" ] || die "--sandbox-image needs VERSION=IMAGE"
            SANDBOX_IMAGE_OVERRIDES["$version"]="$image"
            shift
            ;;
        --default-python) DEFAULT_PYTHON="${2:?--default-python needs a value}"; shift ;;
        --indexes) ALLOWED_INDEXES="${2:?--indexes needs a value}"; shift ;;
        --max-jobs) MAX_JOBS="${2:?--max-jobs needs a value}"; shift ;;
        --memory-mb) GPU_MEMORY_MB="${2:?--memory-mb needs a value}"; shift ;;
        --cpus) GPU_CPUS="${2:?--cpus needs a value}"; shift ;;
        --pids) GPU_PIDS="${2:?--pids needs a value}"; shift ;;
        --tmpfs-mb) GPU_TMPFS_MB="${2:?--tmpfs-mb needs a value}"; shift ;;
        --max-timeout-secs) GPU_MAX_TIMEOUT_SECS="${2:?--max-timeout-secs needs a value}"; shift ;;
        --max-code-bytes) GPU_MAX_CODE_BYTES="${2:?--max-code-bytes needs a value}"; shift ;;
        --relay) RELAY="${2:?--relay needs a value}"; shift ;;
        --issuer) ISSUER="${2:?--issuer needs a value}"; shift ;;
        --client-id) CLIENT_ID="${2:?--client-id needs a value}"; shift ;;
        --install-dir) INSTALL_DIR="${2:?--install-dir needs a value}"; shift ;;
        --skip-packages) SKIP_PACKAGES=1 ;;
        --skip-pull) SKIP_PULL=1 ;;
        --user) TARGET_USER="${2:?--user needs a value}"; shift ;;
        --dry-run) DRY_RUN=1 ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown option: $1 (try --help)" ;;
    esac
    shift
done

if [ -n "$GPU_NAME" ]; then
    case "$GPU_NAME" in
        *[!a-z0-9-]*|-*|*-) die "--name must be 1-63 lowercase letters, digits or dashes, starting with a letter or digit" ;;
    esac
    [ "${#GPU_NAME}" -le 63 ] || die "--name must be at most 63 characters"
fi

if [ -n "$GPU_HOSTNAME" ]; then
    case "$GPU_HOSTNAME" in
        *[!a-zA-Z0-9-]*|-*|*-) die "--hostname must be a local name: letters, digits and dashes, not starting or ending with a dash" ;;
    esac
    [ "${#GPU_HOSTNAME}" -le 63 ] || die "--hostname must be at most 63 characters"
    case "$GPU_HOSTNAME" in
        *[a-zA-Z]*) ;;
        *) die "--hostname must contain at least one letter" ;;
    esac
    numeric_groups=$(printf '%s' "$GPU_HOSTNAME" | tr '-' '\n' | grep -c -E '^[0-9]+$' || true)
    [ "$numeric_groups" -lt 4 ] || die "--hostname looks like an IP address; use a local name, not an address"
fi
if [ -n "$GPU_MACHINE_ID_FILE" ]; then
    machine_id=$(tr -d '[:space:]' < "$GPU_MACHINE_ID_FILE" 2>/dev/null || true)
    case "$machine_id" in
        *[!0-9a-f]*|"") die "--machine-id-file must contain 32 lowercase hex characters (e.g. /etc/machine-id)" ;;
    esac
    [ "${#machine_id}" -eq 32 ] || die "--machine-id-file must contain exactly 32 lowercase hex characters (e.g. /etc/machine-id)"
    case "$machine_id" in
        00000000000000000000000000000000) die "--machine-id-file must not be all zeroes" ;;
    esac
    GPU_MACHINE_ID="$machine_id"
    unset machine_id
fi
case "$ALLOWED_INDEXES" in
    ''|*[!0-9,]*) die "--indexes must be a comma-separated list of NVIDIA indexes" ;;
esac
for v in MAX_JOBS GPU_MEMORY_MB GPU_CPUS GPU_PIDS GPU_TMPFS_MB GPU_MAX_TIMEOUT_SECS GPU_MAX_CODE_BYTES; do
    eval "case \"\${$v}\" in ''|*[!0-9]*) die \"$v must be a whole number\" ;; esac"
done
[ "$MAX_JOBS" -ge 1 ] && [ "$MAX_JOBS" -le 64 ] || die "--max-jobs must be between 1 and 64"
[ "$GPU_MAX_TIMEOUT_SECS" -ge 1 ] && [ "$GPU_MAX_TIMEOUT_SECS" -le 86400 ] || die "--max-timeout-secs out of range"

normalized_versions=""
for version in $(printf '%s' "$SANDBOX_VERSIONS" | tr ',' '\n'); do
    case " $SUPPORTED_PYTHON " in
        *" $version "*) ;;
        *) die "--sandbox-images: unsupported Python $version (expected 3.12, 3.13 or 3.14)" ;;
    esac
    case " $normalized_versions " in
        *" $version "*) ;;
        *) normalized_versions="$normalized_versions $version" ;;
    esac
done
SANDBOX_VERSIONS="${normalized_versions# }"
[ -n "$SANDBOX_VERSIONS" ] || die "--sandbox-images needs at least one runtime"
for version in "${!SANDBOX_IMAGE_OVERRIDES[@]}"; do
    case " $SUPPORTED_PYTHON " in
        *" $version "*) ;;
        *) die "--sandbox-image: unsupported Python $version (expected 3.12, 3.13 or 3.14)" ;;
    esac
    case " $SANDBOX_VERSIONS " in
        *" $version "*) ;;
        *) die "--sandbox-image $version is not selected by --sandbox-images" ;;
    esac
    [ -n "${SANDBOX_IMAGE_OVERRIDES[$version]}" ] || die "--sandbox-image $version needs an image"
done
if [ -n "$DEFAULT_PYTHON" ]; then
    case " $SANDBOX_VERSIONS " in
        *" $DEFAULT_PYTHON "*) ;;
        *) die "--default-python must be one of: $SANDBOX_VERSIONS" ;;
    esac
else
    DEFAULT_PYTHON=$(printf '%s' "$SANDBOX_VERSIONS" | tr ' ' '\n' | sort -V | tail -n1)
fi

# Reject unusable origins before touching packages or host configuration. The
# node repeats this check at startup, but failing in the installer is clearer.
normalize_origin() {
    local name=$1 url=$2 rest hostport host port
    case "$url" in
        *[[:space:]]*|*'@'*|*'?'*|*'#'*) die "$name must be an http(s) origin without credentials, query or fragment" ;;
        http://*) url=${url%/}; rest=${url#http://} ;;
        https://*) url=${url%/}; rest=${url#https://} ;;
        *) die "$name must start with https:// (http:// is only accepted for loopback)" ;;
    esac
    case "$rest" in ''|*/*) die "$name must be an origin without a path" ;; esac
    hostport=$rest
    case "$hostport" in
        \[*\]:*)
            host="${hostport%%]:*}"; host="${host#\[}"
            port="${hostport##*]:}"
            ;;
        \[*\])
            host="${hostport#\[}"; host="${host%\]}"
            port=""
            ;;
        *:*)
            host="${hostport%:*}"; port="${hostport##*:}"
            ;;
        *)
            host=$hostport; port=""
            ;;
    esac
    [ -n "$host" ] || die "$name is missing a host"
    case "$host" in *[!A-Za-z0-9.:-]*) die "$name has an invalid host" ;; esac
    if [ -n "$port" ]; then
        case "$port" in *[!0-9]*) die "$name has an invalid port" ;; esac
    fi
    case "$url" in
        http://*)
            case "$host" in
                localhost|127.0.0.1|::1) ;;
                *) die "$name must use https:// outside loopback" ;;
            esac
            ;;
    esac
    printf '%s' "$url"
}
RELAY=$(normalize_origin --relay "$RELAY")
ISSUER=$(normalize_origin --issuer "$ISSUER")

if [ "$(id -u)" -eq 0 ]; then
    [ -n "$TARGET_USER" ] || TARGET_USER="${SUDO_USER:-}"
    [ -n "$TARGET_USER" ] || die "running as root; pass --user NAME of the (non-root) user that will run the node"
else
    [ -z "$TARGET_USER" ] || [ "$TARGET_USER" = "$(id -un)" ] || die "--user can only be used with sudo/root"
    TARGET_USER="$(id -un)"
fi
id "$TARGET_USER" >/dev/null 2>&1 || die "user does not exist: $TARGET_USER"
TARGET_UID=$(id -u "$TARGET_USER")
TARGET_GID=$(id -g "$TARGET_USER")
[ "$TARGET_UID" -ne 0 ] || die "--user must name a non-root user"
TARGET_HOME=$(getent passwd "$TARGET_USER" | cut -d: -f6)
[ -d "$TARGET_HOME" ] || die "home directory not found for $TARGET_USER"
INSTALL_DIR="${INSTALL_DIR:-$TARGET_HOME/.reverse-gpu}"
case "$ALLOWED_INDEXES" in *,*) : ;; *) PRIMARY_INDEX="$ALLOWED_INDEXES" ;; esac
if [[ "$ALLOWED_INDEXES" == *,* ]]; then PRIMARY_INDEX="${ALLOWED_INDEXES%%,*}"; fi
[ -n "${PRIMARY_INDEX:-}" ] || PRIMARY_INDEX="${ALLOWED_INDEXES%%,*}"

if [ "$DRY_RUN" -eq 1 ]; then
    log "dry run: would install packages and configure CDI/Docker for user $TARGET_USER, write $INSTALL_DIR and start reverse-gpu (resource name '${GPU_NAME:-<generated>}', hostname '${GPU_HOSTNAME:-<not reported>}'${GPU_MACHINE_ID:+, with machine id}) with Python $SANDBOX_VERSIONS (default $DEFAULT_PYTHON)"
    exit 0
fi

if [ "$(id -u)" -eq 0 ]; then
    SUDO=()
else
    command -v sudo >/dev/null 2>&1 || die "sudo is required"
    sudo -v || die "sudo access is required to install packages and configure the GPU"
    SUDO=(sudo -n)
fi
as_user() {
    # Run a command as the target user (current user, or root switching down).
    if [ "$(id -u)" -eq "$TARGET_UID" ]; then
        env "HOME=$TARGET_HOME" "XDG_RUNTIME_DIR=/run/user/$TARGET_UID" "$@"
    else
        runuser -u "$TARGET_USER" -- env "HOME=$TARGET_HOME" "XDG_RUNTIME_DIR=/run/user/$TARGET_UID" "$@"
    fi
}

have() { command -v "$1" >/dev/null 2>&1; }
STEP() { printf '\n==> %s\n' "$*"; }

# Resolves a tag to its registry digest so the written stack is immutable.
# `store` is docker for the node image and podman for the sandbox images.
pin_image() {
    local store=$1 image=$2 repo ref digest store_name
    local -a inspect
    if [ "$store" = "podman" ]; then
        store_name="Podman"
        inspect=(as_user podman)
    else
        store_name="Docker"
        inspect=(${SUDO[@]} docker)
    fi
    case "$image" in
        *@sha256:*)
            digest=${image##*@sha256:}
            case "$digest" in
                ''|*[!0-9a-f]*) die "image $image must be pinned by a 64-character sha256 digest" ;;
            esac
            [ "${#digest}" -eq 64 ] || die "image $image must be pinned by a 64-character sha256 digest"
            if [ "$SKIP_PULL" -eq 1 ] && ! "${inspect[@]}" image inspect "$image" >/dev/null 2>&1; then
                die "image $image is not in the $store_name store; rerun without --skip-pull"
            fi
            printf '%s' "$image"
            return
            ;;
    esac
    case "${image##*/}" in
        *:*) : ;;
        *) die "image $image must carry a tag or a digest" ;;
    esac
    repo=${image%:*}
    if [ "$SKIP_PULL" -eq 0 ]; then
        ${SUDO[@]} docker buildx version >/dev/null 2>&1 \
            || die "docker buildx is required to resolve image digests; install docker-buildx-plugin or pass --skip-pull"
        digest=$(${SUDO[@]} docker buildx imagetools inspect --format '{{.Manifest.Digest}}' "$image" 2>/dev/null) \
            || die "cannot resolve a digest for $image"
        case "$digest" in
            sha256:[0-9a-f]*) ;;
            *) die "cannot resolve a digest for $image" ;;
        esac
        printf '%s' "$repo@$digest"
        return
    fi
    "${inspect[@]}" image inspect "$image" >/dev/null 2>&1 \
        || die "image $image is not in the $store_name store; rerun without --skip-pull"
    ref=$("${inspect[@]}" image inspect "$image" --format '{{range .RepoDigests}}{{println .}}{{end}}' 2>/dev/null | sed -n '1p')
    [ -n "$ref" ] || die "image $image has no registry digest; pass a digest-pinned image or omit --skip-pull"
    case "$ref" in
        *'@sha256:'*) printf '%s' "$repo@${ref#*@}" ;;
        *) die "cannot resolve a digest for $image" ;;
    esac
}

STEP "Preparing the operating system"
if [ "$SKIP_PACKAGES" -eq 0 ]; then
    [ -r /etc/os-release ] || die "/etc/os-release is missing; this installer supports Debian and Ubuntu"
    # shellcheck disable=SC1091
    . /etc/os-release
    case "${ID:-} ${ID_LIKE:-}" in
        *debian*|*ubuntu*) ;;
        *) die "unsupported distribution: ${PRETTY_NAME:-unknown}; only Debian and Ubuntu are supported" ;;
    esac
    ${SUDO[@]} apt-get -o Acquire::Retries=10 update -qq
    ${SUDO[@]} apt-get -o Acquire::Retries=10 install -y -qq --no-install-recommends \
        ca-certificates curl gnupg podman uidmap fuse-overlayfs iproute2 iputils-ping
    if ! have docker || ! ${SUDO[@]} docker compose version >/dev/null 2>&1 || ! ${SUDO[@]} docker buildx version >/dev/null 2>&1 || ! have nvidia-ctk; then
        case "${ID:-}" in
            ubuntu) docker_repo="ubuntu" ;;
            debian) docker_repo="debian" ;;
            *)
                case " ${ID_LIKE:-} " in
                    *ubuntu*) docker_repo="ubuntu" ;;
                    *debian*) docker_repo="debian" ;;
                    *) die "cannot choose a Docker repository for ${PRETTY_NAME:-unknown}" ;;
                esac
                ;;
        esac
        if [ "$docker_repo" = "ubuntu" ]; then
            codename="${UBUNTU_CODENAME:-${VERSION_CODENAME:-}}"
        else
            codename="${VERSION_CODENAME:-bookworm}"
        fi
        [ -n "$codename" ] || die "cannot determine the distribution codename from /etc/os-release"
        arch=$(dpkg --print-architecture)
        docker_line="deb [arch=$arch signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/$docker_repo $codename stable"
        if [ ! -f /etc/apt/sources.list.d/docker.list ] || ! grep -qxF "$docker_line" /etc/apt/sources.list.d/docker.list; then
            ${SUDO[@]} install -m 0755 -d /etc/apt/keyrings
            curl -fsSL "https://download.docker.com/linux/$docker_repo/gpg" | ${SUDO[@]} gpg --dearmor -o /etc/apt/keyrings/docker.gpg
            ${SUDO[@]} chmod a+r /etc/apt/keyrings/docker.gpg
            printf '%s\n' "$docker_line" | ${SUDO[@]} tee /etc/apt/sources.list.d/docker.list >/dev/null
        fi
        if [ ! -f /etc/apt/sources.list.d/nvidia-container-toolkit.list ]; then
            curl -fsSL https://nvidia.github.io/libnvidia-container/gpgkey \
                | ${SUDO[@]} gpg --dearmor -o /etc/apt/keyrings/nvidia-container-toolkit-keyring.gpg
            ${SUDO[@]} chmod a+r /etc/apt/keyrings/nvidia-container-toolkit-keyring.gpg
            curl -fsSL https://nvidia.github.io/libnvidia-container/stable/deb/nvidia-container-toolkit.list \
                | ${SUDO[@]} tee /etc/apt/sources.list.d/nvidia-container-toolkit.list >/dev/null
        fi
        ${SUDO[@]} apt-get -o Acquire::Retries=10 update -qq
        ${SUDO[@]} apt-get -o Acquire::Retries=10 install -y -qq --no-install-recommends \
            docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin \
            nvidia-container-toolkit
    fi
    ${SUDO[@]} systemctl enable --now docker >/dev/null 2>&1 || ${SUDO[@]} service docker start
fi

# Rootless Podman cannot map UIDs without these helpers; fail here instead of
# deep inside the image pre-pull.
if ! as_user sh -c 'command -v podman >/dev/null && command -v newuidmap >/dev/null && command -v newgidmap >/dev/null'; then
    die "rootless Podman is missing newuidmap/newgidmap; install the uidmap package (Debian/Ubuntu: apt-get install uidmap)"
fi

have nvidia-smi || die "nvidia-smi not found; install the NVIDIA driver first (e.g. apt install nvidia-driver) and reboot"
have nvidia-ctk || die "nvidia-ctk not found after installation; check the NVIDIA Container Toolkit repository"

docker_version=$(${SUDO[@]} docker version --format '{{.Server.Version}}' 2>/dev/null || true)
[ -n "$docker_version" ] || die "cannot reach the Docker daemon (is it running?)"
version_ge() {
    [ "$(printf '%s\n%s\n' "$2" "$1" | sort -V | head -n1)" = "$2" ]
}
docker_clean=$(printf '%s' "$docker_version" | sed 's/+.*//')
version_ge "$docker_clean" "$MIN_DOCKER" || die "Docker Engine $MIN_DOCKER or newer is required for CDI device requests (found $docker_version)"
compose_version=$(${SUDO[@]} docker compose version --short 2>/dev/null | sed -e 's/^v//' -e 's/+.*//' || true)
[ -n "$compose_version" ] || die "Docker Compose v2 is required"
version_ge "$compose_version" "$MIN_COMPOSE" || die "Docker Compose $MIN_COMPOSE or newer is required (found $compose_version)"

STEP "Generating the NVIDIA CDI specification"
${SUDO[@]} mkdir -p /etc/cdi
[ ! -f /etc/cdi/nvidia.yaml ] || ${SUDO[@]} cp -a /etc/cdi/nvidia.yaml "/etc/cdi/nvidia.yaml.bak.$(date +%Y%m%d%H%M%S)"
if ! ${SUDO[@]} nvidia-ctk cdi generate --output=/etc/cdi/nvidia.yaml \
    --device-name-strategy=index,type-index --feature-flag=no-additional-gids-for-device-nodes; then
    die "nvidia-ctk could not generate a Podman-compatible CDI spec; check the toolkit installation"
fi
if ${SUDO[@]} grep -q 'additionalGids' /etc/cdi/nvidia.yaml; then
    die "the generated CDI spec still carries additionalGids (unsupported by Podman < 5.1); regenerate with: nvidia-ctk cdi generate --feature-flag=no-additional-gids-for-device-nodes"
fi
grep -qm1 'cdiVersion' /etc/cdi/nvidia.yaml || die "the generated CDI spec is missing cdiVersion"
log "CDI spec written to /etc/cdi/nvidia.yaml (devices: $(grep -oE 'name: [^ ]+' /etc/cdi/nvidia.yaml | awk '{print $2}' | paste -sd, -))"

STEP "Pinning the node image digest"
NODE_IMAGE=$(pin_image docker "$NODE_IMAGE")

STEP "Enabling the rootless Podman socket for $TARGET_USER"
${SUDO[@]} loginctl enable-linger "$TARGET_USER" || die "could not enable linger for $TARGET_USER; podman.socket would stop at logout"
as_user systemctl --user daemon-reload || die "systemd user manager unavailable for $TARGET_USER"
as_user systemctl --user enable --now podman.socket || die "could not enable podman.socket for $TARGET_USER" 
SOCKET="/run/user/$TARGET_UID/podman/podman.sock"
for _ in 1 2 3 4 5; do
    [ -S "$SOCKET" ] && break
    sleep 1
done
[ -S "$SOCKET" ] || die "Podman socket did not appear at $SOCKET"
if ! as_user podman info >/dev/null 2>&1; then
    die "rootless Podman cannot initialise its store for user ${TARGET_USER}; check: podman info (Debian/Ubuntu: apt-get install uidmap fuse-overlayfs)"
fi

STEP "Pinning the sandbox image digests for the Podman store of $TARGET_USER"
GPU_IMAGES_ENV=""
for version in $(printf '%s' "$SANDBOX_VERSIONS" | tr ' ' '\n'); do
    if [ -n "${SANDBOX_IMAGE_OVERRIDES[$version]:-}" ]; then
        image="${SANDBOX_IMAGE_OVERRIDES[$version]}"
    else
        image="${SANDBOX_IMAGE_REGISTRY}:${version}-nightly"
    fi
    pinned=$(pin_image podman "$image")
    if [ -n "$GPU_IMAGES_ENV" ]; then
        GPU_IMAGES_ENV="${GPU_IMAGES_ENV},"
    fi
    GPU_IMAGES_ENV="${GPU_IMAGES_ENV}${version}=${pinned}"
done

STEP "Pre-pulling the sandbox images into the Podman store of $TARGET_USER"
if [ "$SKIP_PULL" -eq 0 ]; then
    for entry in $(printf '%s' "$GPU_IMAGES_ENV" | tr ',' '\n'); do
        ref="${entry#*=}"
        log "pulling $ref"
        as_user podman pull "$ref" >/dev/null \
            || die "could not pull $ref into the Podman store of $TARGET_USER"
    done
else
    log "--skip-pull: reusing the sandbox images already in the Podman store"
fi

STEP "Writing the deployment in $INSTALL_DIR"
mkdir -p "$INSTALL_DIR/gpu-state"
chmod 700 "$INSTALL_DIR/gpu-state"
if [ "$(id -u)" -eq 0 ]; then
    chown -R "$TARGET_UID:$TARGET_GID" "$INSTALL_DIR"
fi

DEVICES=""
IFS=',' read -ra INDEXES <<< "$ALLOWED_INDEXES"
for index in "${INDEXES[@]}"; do
    case "$index" in ''|*[!0-9]*) die "--indexes must be comma-separated NVIDIA indexes" ;; esac
    DEVICES="${DEVICES}      - nvidia.com/gpu=gpu${index}
"
done

{
    printf 'name: reverse-gpu\nservices:\n  reverse-gpu:\n'
    printf '    image: %s\n' "$NODE_IMAGE"
    printf '    container_name: reverse-gpu\n'
    printf '    restart: unless-stopped\n'
    printf '    stop_grace_period: 40s\n'
    printf '    user: "%s:%s"\n' "$TARGET_UID" "$TARGET_GID"
    printf '    env_file:\n      - .env\n'
    printf '    environment:\n      CONTAINER_HOST: unix:///run/podman/podman.sock\n      HOME: /tmp\n'
    printf '    volumes:\n'
    printf '      - %s:/run/podman/podman.sock\n' "$SOCKET"
    printf '      - ./gpu-state:/state\n'
    printf '    devices:\n%s' "$DEVICES"
    printf '    read_only: true\n'
    printf '    tmpfs:\n      - /tmp:rw,nosuid,nodev,size=64m\n'
    printf '    pids_limit: 256\n    mem_limit: 1g\n    cpus: 2\n'
    printf '    cap_drop:\n      - ALL\n    security_opt:\n      - no-new-privileges:true\n'
    printf '    logging:\n      driver: json-file\n      options:\n        max-size: "10m"\n        max-file: "5"\n'
} > "$INSTALL_DIR/compose.yml"
chmod 644 "$INSTALL_DIR/compose.yml"

: > "$INSTALL_DIR/.env"
if [ -n "$GPU_NAME" ]; then
    printf 'GPU_NAME=%s\n' "$GPU_NAME" >> "$INSTALL_DIR/.env"
fi
if [ -n "$GPU_HOSTNAME" ]; then
    printf 'GPU_HOSTNAME=%s\n' "$GPU_HOSTNAME" >> "$INSTALL_DIR/.env"
fi
if [ -n "$GPU_MACHINE_ID" ]; then
    printf 'GPU_MACHINE_ID=%s\n' "$GPU_MACHINE_ID" >> "$INSTALL_DIR/.env"
fi
cat >> "$INSTALL_DIR/.env" <<EOF
GPU_RELAY_URL=$RELAY
GPU_AUTH_ISSUER=$ISSUER
GPU_AUTH_CLIENT_ID=$CLIENT_ID
GPU_AUTH_SCOPE=$DEFAULT_SCOPE
GPU_CREDENTIAL_FILE=/state/credential
GPU_IMAGES=$GPU_IMAGES_ENV
GPU_DEFAULT_PYTHON=$DEFAULT_PYTHON
GPU_ALLOWED_INDEXES=$ALLOWED_INDEXES
GPU_MAX_JOBS=$MAX_JOBS
GPU_MEMORY_MB=$GPU_MEMORY_MB
GPU_CPUS=$GPU_CPUS
GPU_PIDS=$GPU_PIDS
GPU_TMPFS_MB=$GPU_TMPFS_MB
GPU_MAX_TIMEOUT_SECS=$GPU_MAX_TIMEOUT_SECS
GPU_MAX_CODE_BYTES=$GPU_MAX_CODE_BYTES
GPU_RUNTIME=podman
EOF
chmod 600 "$INSTALL_DIR/.env"

STEP "Pulling the images"
if [ "$SKIP_PULL" -eq 0 ]; then
    (cd "$INSTALL_DIR" && ${SUDO[@]} docker compose pull)
fi

STEP "Starting reverse-gpu"
(cd "$INSTALL_DIR" && ${SUDO[@]} docker compose up -d --force-recreate)

printf '\nWaiting for the enrolment link...\n'
for _ in $(seq 1 60); do
    logs=$(${SUDO[@]} docker logs --since 120s reverse-gpu 2>&1 || true)
    if printf '%s' "$logs" | grep -q 'auth.waiting_for_approval'; then
        url=$(printf '%s' "$logs" | sed -n 's/.*"url":"\([^"]*\)".*/\1/p' | tail -n1)
        code=$(printf '%s' "$logs" | sed -n 's/.*"code":"\([^"]*\)".*/\1/p' | tail -n1)
        printf '\nAuthorization required\n  Open: %s\n' "${url:-<see docker logs>}"
        [ -n "${code:-}" ] && printf '  Code: %s\n' "$code"
        exit 0
    fi
    if printf '%s' "$logs" | grep -qE 'tunnel.connected|auth.enrolled'; then
        printf '\nreverse-gpu is enrolled and running.\n'
        exit 0
    fi
    sleep 2
done
${SUDO[@]} docker logs --tail 30 reverse-gpu 2>&1 || true
die "no enrolment link appeared; see the logs above"
