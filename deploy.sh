#!/usr/bin/env bash
# RAIVERSED tunnel deployment.
#
# Installs and starts the reverse-agent next to one local OpenAI-compatible inference
# server. The agent dials out only; it publishes no port.
set -euo pipefail
umask 077
IFS=$'\n\t'

readonly SCRIPT_NAME="deploy.sh"
readonly AGENT_IMAGE="ghcr.io/circle-rd/ai-reverse-agent:${RAIVERSED_IMAGE_TAG:-latest}"
readonly DEFAULT_RELAY="https://relay.circle-cyber.com"
readonly DEFAULT_ISSUER="https://auth.circle-cyber.com"
readonly DEFAULT_CLIENT_ID="reverse-agent"
readonly ENROLL_TIMEOUT="${RAIVERSED_ENROLL_TIMEOUT:-120}"
readonly APPROVAL_TIMEOUT="${RAIVERSED_APPROVAL_TIMEOUT:-300}"
readonly MIN_DOCKER="20.10.0"
readonly MIN_COMPOSE="2.20.0"

AUTO=0
MODEL=""
UPSTREAM=""
RELAY=""
ISSUER=""
CLIENT_ID=""
INSTALL_DIR=""
IMAGE=""
ENGINE_KEY_FILE=""
ENGINE_SECRET=""
ENGINE_KEY_SOURCE=""
FORCE_GPU=0
NO_GPU=0
INSECURE=0
DRY_RUN=0
RECONFIGURE=0
SKIP_PULL=0
USER_SERVICE=0
PROMPT_ANSWER=""
SELECTED_PORT=""
SELECTED_PROCESS=""
SELECTED_URL=""
SELECTED_AUTH=0
LOG_START=""

if [ -t 1 ] && [ -z "${NO_COLOR:-}" ]; then
    CYAN=$'\033[36m'
    GREEN=$'\033[32m'
    YELLOW=$'\033[33m'
    RED=$'\033[31m'
    DIM=$'\033[2m'
    RESET=$'\033[0m'
else
    CYAN=""
    GREEN=""
    YELLOW=""
    RED=""
    DIM=""
    RESET=""
fi

usage() {
    cat <<EOF
$SCRIPT_NAME - deploy the RAIVERSED reverse-agent next to an inference server

Usage: $SCRIPT_NAME [options]

  --auto                 non-interactive: print only the enrolment URL on stdout
  --model NAME           select the server that serves NAME (with --auto)
  --upstream URL         use this engine instead of discovering one
  --relay URL            relay origin (default: $DEFAULT_RELAY)
  --issuer URL           identity-provider origin (default: $DEFAULT_ISSUER)
  --client-id ID         OAuth device-flow client id (default: $DEFAULT_CLIENT_ID)
  --install-dir DIR      deployment directory (default: /opt/reverse-agent as root)
  --image IMAGE          override the container image
  --engine-key-file FILE engine bearer key, stored as a Docker secret
  --secret KEY           engine bearer key (visible in the shell history; prefer
                         --engine-key-file or AGENT_UPSTREAM_API_KEY)
  --gpu / --no-gpu       force or disable GPU device access (the image is the same)
  --insecure             allow plain HTTP to a non-loopback relay, issuer or engine
  --reconfigure          rediscover the engine even if a deployment exists
  --no-pull              use a local image without pulling it
  --user-service         install and start raiversed-agent.service with systemd --user
  --dry-run              show the detected server and generated files, change nothing
  -h, --help             this help

Environment: AGENT_UPSTREAM_API_KEY (engine key), RAIVERSED_IMAGE_TAG,
RAIVERSED_ENROLL_TIMEOUT, RAIVERSED_APPROVAL_TIMEOUT.
EOF
}

say() { [ "$AUTO" -eq 1 ] || printf '%s\n' "$*"; }
step() { [ "$AUTO" -eq 1 ] || printf '\n%s*%s %s\n' "$CYAN" "$RESET" "$*"; }
warn() { [ "$AUTO" -eq 1 ] || printf '%swarning:%s %s\n' "$YELLOW" "$RESET" "$*" >&2; }
die() {
    printf '%serror:%s %s\n' "$RED" "$RESET" "$*" >&2
    exit 1
}

cleanup() {
    [ -n "${WORK_DIR:-}" ] && rm -rf "$WORK_DIR"
}
trap cleanup EXIT

while [ $# -gt 0 ]; do
    case "$1" in
        --auto) AUTO=1 ;;
        --model) MODEL="${2:?--model needs a value}"; shift ;;
        --upstream) UPSTREAM="${2:?--upstream needs a value}"; shift ;;
        --relay) RELAY="${2:?--relay needs a value}"; shift ;;
        --issuer) ISSUER="${2:?--issuer needs a value}"; shift ;;
        --client-id) CLIENT_ID="${2:?--client-id needs a value}"; shift ;;
        --install-dir) INSTALL_DIR="${2:?--install-dir needs a value}"; shift ;;
        --image) IMAGE="${2:?--image needs a value}"; shift ;;
        --engine-key-file) ENGINE_KEY_FILE="${2:?--engine-key-file needs a value}"; shift ;;
        --secret) ENGINE_SECRET="${2:?--secret needs a value}"; shift ;;
        --gpu) FORCE_GPU=1 ;;
        --no-gpu) NO_GPU=1 ;;
        --insecure) INSECURE=1 ;;
        --reconfigure) RECONFIGURE=1 ;;
        --no-pull) SKIP_PULL=1 ;;
        --user-service) USER_SERVICE=1 ;;
        --dry-run) DRY_RUN=1 ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown option: $1 (try --help)" ;;
    esac
    shift
done
[ "$FORCE_GPU" -eq 1 ] && [ "$NO_GPU" -eq 1 ] && die "--gpu and --no-gpu are exclusive"
[ -n "$ENGINE_KEY_FILE" ] && [ -n "$ENGINE_SECRET" ] && die "--engine-key-file and --secret are exclusive"
[ "$USER_SERVICE" -eq 1 ] && [ "$(id -u)" -eq 0 ] && die "--user-service must run as the target user, not root"

banner() {
    [ "$AUTO" -eq 1 ] && return
    printf '\n%s' "$CYAN"
    cat <<'EOF'
  ####   ###  ##### #   # ##### ####  ##### ##### ####
  #   # #   #   #   #   # #     #   # #     #     #   #
  ####  #####   #   #   # ####  ####  ####  ####  #   #
  #  #  #   #   #    # #  #     #  #      # #     #   #
  #   # #   # #####   #   ##### #   # ##### ##### ####
EOF
    printf '%s' "$RESET"
    printf '%s  PRIVATE P2P AI PROVIDER - OFFICIAL TUNNEL%s\n' "$DIM" "$RESET"
}

version_ge() {
    [ "$(printf '%s\n%s\n' "$2" "$1" | sort -V | head -n1)" = "$2" ]
}

check_prereqs() {
    step "Checking prerequisites"
    [ "$(uname -s)" = "Linux" ] || die "a Linux host is required"
    case "$(uname -m)" in
        x86_64|amd64|aarch64|arm64) ;;
        *) die "unsupported architecture: $(uname -m) (images target amd64 and arm64)" ;;
    esac

    if [ -r /etc/os-release ]; then
        # shellcheck disable=SC1091
        . /etc/os-release
        case " ${ID:-} ${ID_LIKE:-} " in
            *" ubuntu "*|*" debian "*) ;;
            *) warn "tested on Ubuntu and Debian; continuing on ${PRETTY_NAME:-this Linux}" ;;
        esac
    fi

    for tool in docker curl ss sort sed grep awk timeout; do
        command -v "$tool" >/dev/null 2>&1 || die "missing required tool: $tool"
    done
    docker compose version >/dev/null 2>&1 \
        || die "Docker Compose v2 is required (docker compose)"
    timeout 15 docker info >/dev/null 2>&1 \
        || die "cannot reach the Docker daemon (start Docker or join the docker group)"
    say "  Docker $(docker version --format '{{.Server.Version}}' 2>/dev/null || echo unknown), Compose $(docker compose version --short 2>/dev/null || echo unknown)"

    docker_version=$(docker version --format '{{.Server.Version}}' 2>/dev/null | sed 's/+.*//')
    compose_version=$(docker compose version --short 2>/dev/null | sed -e 's/^v//' -e 's/+.*//')
    version_ge "$docker_version" "$MIN_DOCKER" \
        || die "Docker Engine $MIN_DOCKER or newer is required (found $docker_version)"
    version_ge "$compose_version" "$MIN_COMPOSE" \
        || die "Docker Compose $MIN_COMPOSE or newer is required (found $compose_version)"
    if [ "$USER_SERVICE" -eq 1 ]; then
        command -v systemctl >/dev/null 2>&1 || die "systemd is required for --user-service"
        command -v loginctl >/dev/null 2>&1 || die "loginctl is required for --user-service"
        systemctl --user show-environment >/dev/null 2>&1 \
            || die "no systemd user manager; log in normally or use a system service"
    fi
}

env_value() {
    [ -f "$INSTALL_DIR/.env" ] || return 0
    sed -n "s/^$1=//p" "$INSTALL_DIR/.env" | tail -n1 | sed -e 's/^"//' -e 's/"$//'
}

resolve_install_dir() {
    if [ -z "$INSTALL_DIR" ]; then
        if [ "$(id -u)" -eq 0 ]; then
            INSTALL_DIR=/opt/reverse-agent
        else
            INSTALL_DIR="$HOME/.reverse-agent"
        fi
    fi
    if [ "$DRY_RUN" -eq 1 ]; then
        INSTALL_DIR=$(printf '%s' "$INSTALL_DIR" | sed 's#/*$##')
        return
    fi
    mkdir -p "$INSTALL_DIR" || die "cannot create $INSTALL_DIR"
    INSTALL_DIR=$(cd "$INSTALL_DIR" && pwd)
    mkdir -p "$INSTALL_DIR/secrets"
    chmod 700 "$INSTALL_DIR/secrets" 2>/dev/null || true
}

normalize_url() {
    printf '%s' "${1%/}"
}

url_origin() {
    printf '%s' "$1" | sed -E 's#^([a-zA-Z][a-zA-Z0-9+.-]*://[^/]+).*#\1#'
}

url_host() {
    local rest=${1#*://}
    rest=${rest%%/*}
    case "$rest" in
        \[*) rest=${rest#\[}; printf '%s' "${rest%%]*}" ;;
        *) printf '%s' "${rest%%:*}" ;;
    esac
}

is_loopback_url() {
    local host octet
    host=$(url_host "$1" | tr '[:upper:]' '[:lower:]')
    case "$host" in
        localhost|::1) return 0 ;;
    esac
    octet='(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])'
    printf '%s' "$host" | grep -Eq "^127\.$octet\.$octet\.$octet\$"
}

authority_ok() {
    local port
    printf '%s' "$1" | grep -Eq '^(\[[0-9A-Fa-f]*:[0-9A-Fa-f:.]*\]|[A-Za-z0-9._-]+)(:[0-9]{1,5})?$' || return 1
    port=$(printf '%s' "$1" | sed -n 's/.*:\([0-9]*\)$/\1/p')
    [ -z "$port" ] || { [ "$port" -ge 1 ] && [ "$port" -le 65535 ]; }
}

validate_url() {
    key=$1
    value=$2
    local rest authority path
    case "$value" in
        https://?*) rest=${value#https://} ;;
        http://?*) rest=${value#http://} ;;
        *) die "$key must be an http(s) origin (got '$value')" ;;
    esac
    authority=${rest%%[/?#]*}
    path=${rest#"$authority"}
    case "$authority" in
        *@*) die "$key must not carry credentials" ;;
    esac
    authority_ok "$authority" || die "$key has a malformed host or port (got '$value')"
    case "$path" in
        ''|/) ;;
        *) die "$key must be an origin without path, query or fragment (got '$value')" ;;
    esac
    case "$value" in
        https://*) return 0 ;;
    esac
    is_loopback_url "$value" || [ "$INSECURE" -eq 1 ] \
        || die "$key uses plain HTTP to a non-loopback host; pass --insecure to allow it"
}

discover_servers() {
    step "Discovering local inference servers"
    [ "$(id -u)" -eq 0 ] || warn "process names require root; run with sudo to see them"
    : >"$WORK_DIR/candidates"
    ss -H -ltnp 2>/dev/null | while IFS=' ' read -r _state _recvq _sendq local_addr _peer proc; do
        [ -n "${local_addr:-}" ] || continue
        port=${local_addr##*:}
        case "$port" in ''|*[!0-9]*) continue ;; esac
        case "$local_addr" in
            127.*|0.0.0.0:*|'*:'*|'[::1]':*|'[::]':*|':::'*) ;;
            *) continue ;;
        esac
        case "$local_addr" in
            '[::1]':*) host='[::1]' ;;
            *) host=127.0.0.1 ;;
        esac
        grep -qx "$port" "$WORK_DIR/ports" 2>/dev/null && continue
        printf '%s\n' "$port" >>"$WORK_DIR/ports"

        name=$(printf '%s' "$proc" | sed -n 's/.*users:(("\([^"]*\)".*/\1/p')
        pid=$(printf '%s' "$proc" | sed -n 's/.*pid=\([0-9]*\).*/\1/p')
        if [ -z "$name" ] && [ -n "$pid" ]; then
            name=$(tr -d '\n' <"/proc/$pid/comm" 2>/dev/null || true)
        fi
        [ -n "$name" ] || name="port $port"

        auth_args=()
        if [ -n "$ENGINE_KEY" ]; then
            printf 'header = "Authorization: Bearer %s"\n' "$ENGINE_KEY" >"$WORK_DIR/curlrc"
            chmod 600 "$WORK_DIR/curlrc"
            auth_args=(--config "$WORK_DIR/curlrc")
        fi
        body="$WORK_DIR/body.$port"
        status=$(curl -sS -o "$body" -w '%{http_code}' --max-time 2 \
            "${auth_args[@]}" "http://$host:$port/v1/models" 2>/dev/null || printf '000')
        case "$status" in
            200)
                grep -Eq '"object"[[:space:]]*:|"data"[[:space:]]*\[|"models"[[:space:]]*\[' "$body" 2>/dev/null || continue
                models=$(extract_models "$body")
                [ -n "$models" ] || continue
                printf '%s\t%s\t%s\t%s\n' "$port" "$name" "$models" "0" >>"$WORK_DIR/candidates"
                ;;
        esac
    done
    if [ ! -s "$WORK_DIR/candidates" ]; then
        die "no OpenAI-compatible server found on a local TCP port; start one or pass --upstream"
    fi
}

extract_models() {
    {
        grep -o '"id"[[:space:]]*:[[:space:]]*"[^"]*"' "$1" 2>/dev/null || true
        grep -o '"name"[[:space:]]*:[[:space:]]*"[^"]*"' "$1" 2>/dev/null || true
    } | sed -e 's/.*:[[:space:]]*"//' -e 's/"$//' | awk 'NF && !seen[$0]++' | tr '\n' ',' \
        | sed -e 's/,$//' -e 's/,/, /g'
}

candidate_field() {
    awk -F'\t' -v n="$1" -v f="$2" 'NR==n {print $f}' "$WORK_DIR/candidates"
}

choose_server() {
    if [ -n "$UPSTREAM" ]; then
        SELECTED_URL=$(normalize_url "$UPSTREAM")
        case "$SELECTED_URL" in
            http://?*) validate_url "AGENT_UPSTREAM_URL" "$SELECTED_URL" ;;
            *) die "AGENT_UPSTREAM_URL must use plain HTTP (TLS to the engine is not supported)" ;;
        esac
        SELECTED_PORT=$(printf '%s' "$SELECTED_URL" | sed -n 's/.*:\([0-9][0-9]*\)$/\1/p')
        SELECTED_PROCESS="${SELECTED_PORT:+port $SELECTED_PORT}"
        return
    fi
    discover_servers
    count=$(wc -l <"$WORK_DIR/candidates" | tr -d ' ')

    if [ -n "$MODEL" ]; then
        awk -F'\t' -v m="$MODEL" '
            { n=split($3, a, ", "); for (i=1; i<=n; i++) if (a[i]==m) { print; break } }
        ' "$WORK_DIR/candidates" >"$WORK_DIR/matches"
        matches=$(wc -l <"$WORK_DIR/matches" | tr -d ' ')
        [ "$matches" -ge 1 ] || die "no local server serves model '$MODEL'"
        if [ "$matches" -gt 1 ]; then
            [ "$AUTO" -eq 1 ] && die "several local servers serve '$MODEL'; pass --upstream"
            cp "$WORK_DIR/matches" "$WORK_DIR/candidates"
            count=$matches
        else
            cp "$WORK_DIR/matches" "$WORK_DIR/candidates"
            count=1
        fi
    fi

    if [ "$count" -eq 1 ]; then
        select_candidate 1
        say "  Using ${GREEN}${SELECTED_PROCESS}${RESET} on ${SELECTED_URL}"
        return
    fi

    if [ "$AUTO" -eq 1 ]; then
        die "several inference servers found; pass --model or --upstream"
    fi

    printf '\n  %-3s %-16s %-24s %s\n' "#" "PROCESS" "ADDRESS" "MODEL(S)"
    n=1
    while IFS=$'\t' read -r port name models _; do
        printf '  %-3s %-16s %-24s %s\n' "$n" "${name:0:16}" "127.0.0.1:$port" "$models"
        n=$((n + 1))
    done <"$WORK_DIR/candidates"
    printf '\nSelect the server to expose [1-%s]: ' "$count"
    if [ -r /dev/tty ]; then
        IFS= read -r PROMPT_ANSWER < /dev/tty
    else
        IFS= read -r PROMPT_ANSWER
    fi
    case "$PROMPT_ANSWER" in
        ''|*[!0-9]*) die "invalid selection" ;;
    esac
    [ "$PROMPT_ANSWER" -ge 1 ] && [ "$PROMPT_ANSWER" -le "$count" ] || die "invalid selection"
    select_candidate "$PROMPT_ANSWER"
    say "  Using ${GREEN}${SELECTED_PROCESS}${RESET} on ${SELECTED_URL}"
}

select_candidate() {
    SELECTED_PORT=$(candidate_field "$1" 1)
    SELECTED_PROCESS=$(candidate_field "$1" 2)
    SELECTED_AUTH=$(candidate_field "$1" 4)
    SELECTED_URL="http://127.0.0.1:$SELECTED_PORT"
    if [ "$SELECTED_AUTH" = "1" ]; then
        warn "the engine requires an API key; pass --engine-key-file if it is not already stored"
    fi
    return 0
}

resolve_settings() {
    step "Configuring the tunnel"
    [ -n "$RELAY" ] || RELAY=$(env_value AGENT_RELAY_URL)
    [ -n "$RELAY" ] || RELAY=$DEFAULT_RELAY
    [ -n "$ISSUER" ] || ISSUER=$(env_value AGENT_AUTH_ISSUER)
    [ -n "$ISSUER" ] || ISSUER=$DEFAULT_ISSUER
    [ -n "$CLIENT_ID" ] || CLIENT_ID=$(env_value AGENT_AUTH_CLIENT_ID)
    [ -n "$CLIENT_ID" ] || CLIENT_ID=$DEFAULT_CLIENT_ID
    RELAY=$(normalize_url "$RELAY")
    ISSUER=$(normalize_url "$ISSUER")
    validate_url "AGENT_RELAY_URL" "$RELAY"
    validate_url "AGENT_AUTH_ISSUER" "$ISSUER"
    RESOURCE=$(env_value AGENT_AUTH_RESOURCE)
    [ -n "$RESOURCE" ] || RESOURCE=$(url_origin "$RELAY")
    SCOPE=$(env_value AGENT_AUTH_SCOPE)
    [ -n "$SCOPE" ] || SCOPE="openid profile offline_access tunnel:serve"
}

load_engine_key() {
    SECRET=0
    ENGINE_KEY=""
    ENGINE_KEY_SOURCE=""
    if [ -n "$ENGINE_KEY_FILE" ]; then
        [ -r "$ENGINE_KEY_FILE" ] || die "cannot read $ENGINE_KEY_FILE"
        ENGINE_KEY=$(cat "$ENGINE_KEY_FILE")
        ENGINE_KEY_SOURCE='file'
        SECRET=1
    elif [ -n "$ENGINE_SECRET" ]; then
        ENGINE_KEY=$ENGINE_SECRET
        ENGINE_KEY_SOURCE='arg'
        SECRET=1
    elif [ -n "${AGENT_UPSTREAM_API_KEY:-}" ]; then
        ENGINE_KEY=$AGENT_UPSTREAM_API_KEY
        ENGINE_KEY_SOURCE='env'
        SECRET=1
    elif [ -s "$INSTALL_DIR/secrets/upstream_api_key" ]; then
        ENGINE_KEY=$(cat "$INSTALL_DIR/secrets/upstream_api_key")
        ENGINE_KEY_SOURCE='existing'
        SECRET=1
    elif [ -n "$(env_value AGENT_UPSTREAM_API_KEY)" ]; then
        ENGINE_KEY=$(env_value AGENT_UPSTREAM_API_KEY)
        ENGINE_KEY_SOURCE='inline'
    fi
    if [ -n "$ENGINE_KEY" ]; then
        case "$ENGINE_KEY" in
            *$'\n'*|*'"'*) die "the engine key must be a single line without quotes" ;;
        esac
    fi
}

check_identity() {
    step "Checking the identity provider"
    discovery=$(curl -fsS --max-time 10 "$ISSUER/.well-known/openid-configuration" 2>/dev/null) \
        || die "cannot read $ISSUER/.well-known/openid-configuration"
    endpoint=$(printf '%s' "$discovery" | sed -n 's/.*"device_authorization_endpoint":"\([^"]*\)".*/\1/p')
    [ -n "$endpoint" ] || die "$ISSUER does not advertise a device authorization endpoint"
    status=$(curl -sS -o "$WORK_DIR/device.json" -w '%{http_code}' --max-time 10 \
        -X POST "$endpoint" -H "content-type: application/x-www-form-urlencoded" \
        --data-urlencode "client_id=$CLIENT_ID" \
        --data-urlencode "scope=$SCOPE" \
        --data-urlencode "resource=$RESOURCE" 2>/dev/null || printf '000')
    if [ "$status" != "200" ]; then
        detail=$(sed -n 's/.*"error_description":"\([^"]*\)".*/\1/p' "$WORK_DIR/device.json" 2>/dev/null)
        die "the device-flow client '$CLIENT_ID' was refused (HTTP $status${detail:+: $detail}); register it as a public client (token_endpoint_auth_method=none) or pass --client-id"
    fi
}

detect_gpu() {
    GPU=none
    if [ "$NO_GPU" -eq 1 ]; then
        return
    fi
    if [ "$FORCE_GPU" -eq 1 ] || { command -v nvidia-smi >/dev/null 2>&1 && nvidia-smi -L 2>/dev/null | grep -q '^GPU'; }; then
        GPU=nvidia
        docker info --format '{{json .Runtimes}}' 2>/dev/null | grep -qi nvidia \
            || die "NVIDIA GPU found but the NVIDIA Container Toolkit is not configured for Docker; install nvidia-container-toolkit, run 'nvidia-ctk runtime configure --runtime=docker', restart Docker, or pass --no-gpu"
        return
    fi
    if [ -e /dev/dri/renderD128 ] || [ -e /dev/dri/card0 ]; then
        GPU=dri
    fi
}

write_config() {
    step "Writing configuration"
    [ -n "$IMAGE" ] || IMAGE=$AGENT_IMAGE
    HOSTNAME_VALUE=$(env_value AGENT_HOSTNAME)
    [ -n "$HOSTNAME_VALUE" ] || HOSTNAME_VALUE=$(hostname -s 2>/dev/null || hostname 2>/dev/null || true)
    case "$HOSTNAME_VALUE" in
        ''|[0-9]*|[0-9]*.*|*[!A-Za-z0-9-]*) HOSTNAME_VALUE="" ;;
    esac
    if [ "${#HOSTNAME_VALUE}" -gt 63 ] \
        || ! printf '%s' "$HOSTNAME_VALUE" | grep -Eq '^[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?$' \
        || ! printf '%s' "$HOSTNAME_VALUE" | grep -q '[A-Za-z]'; then
        HOSTNAME_VALUE=""
    fi

    MACHINE_MOUNT=0
    if [ -s /etc/machine-id ] && [ "$(tr -d '\n' </etc/machine-id)" != "00000000000000000000000000000000" ]; then
        MACHINE_MOUNT=1
    fi

    {
        printf 'AGENT_RELAY_URL=%s\n' "$RELAY"
        printf 'AGENT_UPSTREAM_URL=%s\n' "$SELECTED_URL"
        printf 'AGENT_AUTH_ISSUER=%s\n' "$ISSUER"
        printf 'AGENT_AUTH_CLIENT_ID=%s\n' "$CLIENT_ID"
        printf 'AGENT_AUTH_RESOURCE=%s\n' "$RESOURCE"
        printf 'AGENT_AUTH_SCOPE=%s\n' "$SCOPE"
        [ -n "$HOSTNAME_VALUE" ] && printf 'AGENT_HOSTNAME=%s\n' "$HOSTNAME_VALUE"
        [ "$MACHINE_MOUNT" -eq 1 ] && printf 'AGENT_MACHINE_ID_FILE=/run/host-machine-id\n'
        printf 'AGENT_CREDENTIAL_FILE=/var/lib/reverse-agent/credential\n'
        [ "$SECRET" -eq 1 ] && printf 'AGENT_UPSTREAM_API_KEY_FILE=/run/secrets/upstream_api_key\n'
        [ "$INSECURE" -eq 1 ] && printf 'AGENT_INSECURE_TRANSPORT=true\n'
        LOG_LEVEL=$(env_value RUST_LOG)
        printf 'RUST_LOG=%s\n' "${LOG_LEVEL:-info}"
    } >"$WORK_DIR/env"
    MANAGED="AGENT_RELAY_URL AGENT_UPSTREAM_URL AGENT_AUTH_ISSUER AGENT_AUTH_CLIENT_ID AGENT_AUTH_RESOURCE AGENT_AUTH_SCOPE AGENT_HOSTNAME AGENT_MACHINE_ID_FILE AGENT_CREDENTIAL_FILE AGENT_UPSTREAM_API_KEY_FILE AGENT_INSECURE_TRANSPORT RUST_LOG"
    [ "$SECRET" -eq 1 ] && MANAGED="$MANAGED AGENT_UPSTREAM_API_KEY"
    if [ -f "$INSTALL_DIR/.env" ]; then
        while IFS= read -r line; do
            key=${line%%=*}
            case " $MANAGED " in
                *" $key "*) ;;
                *) printf '%s\n' "$line" >>"$WORK_DIR/env" ;;
            esac
        done <"$INSTALL_DIR/.env"
    fi

    {
        printf 'name: reverse-agent\n'
        printf 'services:\n'
        printf '  reverse-agent:\n'
        printf '    image: %s\n' "$IMAGE"
        printf '    container_name: reverse-agent\n'
        printf '    restart: unless-stopped\n'
        printf '    network_mode: host\n'
        printf '    read_only: true\n'
        printf '    cap_drop: [ALL]\n'
        printf '    security_opt: ["no-new-privileges:true"]\n'
        printf '    ulimits:\n      core: 0\n'
        printf '    stop_grace_period: 10s\n'
        printf '    logging:\n      driver: json-file\n      options:\n        max-size: "10m"\n        max-file: "5"\n'
        printf '    env_file:\n      - .env\n'
        printf '    volumes:\n      - agent-state:/var/lib/reverse-agent\n'
        [ "$MACHINE_MOUNT" -eq 1 ] && printf '      - /etc/machine-id:/run/host-machine-id:ro\n'
        [ "$SECRET" -eq 1 ] && printf '    secrets:\n      - upstream_api_key\n'
        case "$GPU" in
            nvidia)
                printf '    pid: host\n'
                printf '    deploy:\n      resources:\n        reservations:\n          devices:\n            - driver: nvidia\n              count: all\n              capabilities: [gpu]\n'
                ;;
            dri)
                gid=$(stat -c '%g' /dev/dri/renderD128 2>/dev/null || stat -c '%g' /dev/dri/card0 2>/dev/null || echo 0)
                printf '    pid: host\n'
                printf '    devices:\n      - /dev/dri:/dev/dri\n'
                printf '    group_add:\n      - "%s"\n' "$gid"
                ;;
        esac
        printf 'volumes:\n  agent-state:\n'
        [ "$SECRET" -eq 1 ] && printf 'secrets:\n  upstream_api_key:\n    file: ./secrets/upstream_api_key\n'
    } >"$WORK_DIR/compose.yml"
    if [ "$USER_SERVICE" -eq 1 ]; then
        write_user_unit
    fi

    if [ "$DRY_RUN" -eq 1 ]; then
        printf '\n%s--- %s/compose.yml ---%s\n' "$DIM" "$INSTALL_DIR" "$RESET"
        cat "$WORK_DIR/compose.yml"
        printf '\n%s--- %s/.env (secrets omitted) ---%s\n' "$DIM" "$INSTALL_DIR" "$RESET"
        sed 's/^AGENT_UPSTREAM_API_KEY_FILE=.*/AGENT_UPSTREAM_API_KEY_FILE=<secret>/' "$WORK_DIR/env"
        if [ "$USER_SERVICE" -eq 1 ]; then
            printf '\n%s--- %s ---%s\n' "$DIM" "$(unit_path)" "$RESET"
            cat "$WORK_DIR/raiversed-agent.service"
        fi
        exit 0
    fi

    case "$ENGINE_KEY_SOURCE" in
        file) install -m 600 "$ENGINE_KEY_FILE" "$INSTALL_DIR/secrets/upstream_api_key" ;;
        arg|env) printf '%s' "$ENGINE_KEY" >"$INSTALL_DIR/secrets/upstream_api_key"; chmod 600 "$INSTALL_DIR/secrets/upstream_api_key" ;;
    esac
    install -m 600 "$WORK_DIR/env" "$INSTALL_DIR/.env"
    install -m 644 "$WORK_DIR/compose.yml" "$INSTALL_DIR/compose.yml"
    say "  Deployment: $INSTALL_DIR"
    say "  Engine:     $SELECTED_URL"
    say "  Image:      $IMAGE"
}

unit_path() {
    printf '%s/systemd/user/raiversed-agent.service' "${XDG_CONFIG_HOME:-$HOME/.config}"
}

write_user_unit() {
    docker_bin=$(command -v docker)
    {
        printf '[Unit]\n'
        printf 'Description=RAIVERSED reverse-agent\n\n'
        printf '[Service]\n'
        printf 'Type=simple\n'
        printf 'WorkingDirectory=%s\n' "$INSTALL_DIR"
        printf 'ExecStart=%s compose up\n' "$docker_bin"
        printf 'ExecStop=%s compose down\n' "$docker_bin"
        printf 'Restart=on-failure\n'
        printf 'RestartSec=10\n'
        printf 'TimeoutStopSec=30\n\n'
        printf '[Install]\n'
        printf 'WantedBy=default.target\n'
    } >"$WORK_DIR/raiversed-agent.service"
}

run_compose() {
    if [ "$AUTO" -eq 1 ]; then
        (cd "$INSTALL_DIR" && "$@" >>"$LOG_FILE" 2>&1) \
            || die "docker compose failed; see $LOG_FILE"
    else
        (cd "$INSTALL_DIR" && "$@")
    fi
}

run_service() {
    if [ "$AUTO" -eq 1 ]; then
        "$@" >>"$LOG_FILE" 2>&1 || die "systemd command failed: $*; see $LOG_FILE"
    else
        "$@"
    fi
}

install_user_unit() {
    unit=$(unit_path)
    install -d -m 755 "$(dirname "$unit")" || die "cannot create $(dirname "$unit")"
    install -m 644 "$WORK_DIR/raiversed-agent.service" "$unit" || die "cannot install $unit"
    run_service systemctl --user daemon-reload
    run_service systemctl --user enable raiversed-agent.service
    if ! loginctl show-user "$(id -un)" -p Linger 2>/dev/null | grep -q 'Linger=yes'; then
        loginctl enable-linger "$(id -un)" >/dev/null 2>&1 \
            || warn "linger is not enabled; the service starts at login only"
    fi
    run_service systemctl --user restart raiversed-agent.service
    say "  Service:    $unit"
}

start_agent() {
    step "Starting the agent"
    LOG_FILE="$INSTALL_DIR/deploy.log"
    : >"$LOG_FILE"
    chmod 600 "$LOG_FILE"
    LOG_START=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    [ "$SKIP_PULL" -eq 1 ] || run_compose docker compose pull
    if [ "$USER_SERVICE" -eq 1 ]; then
        install_user_unit
    else
        run_compose docker compose up -d --force-recreate
    fi
    wait_for_container
}

wait_for_container() {
    n=0
    while [ "$n" -lt 20 ]; do
        if docker inspect -f '{{.State.Running}}' reverse-agent 2>/dev/null | grep -q true; then
            return 0
        fi
        sleep 1
        n=$((n + 1))
    done
    if [ "$USER_SERVICE" -eq 1 ]; then
        systemctl --user status raiversed-agent.service --no-pager >&2 2>/dev/null || true
    fi
    die "the agent container did not start; see $LOG_FILE"
}

wait_for_enrolment() {
    step "Waiting for the enrolment link"
    deadline=$((SECONDS + ENROLL_TIMEOUT))
    while [ "$SECONDS" -lt "$deadline" ]; do
        logs=$(docker logs --since "$LOG_START" reverse-agent 2>&1 || true)
        line=$(printf '%s\n' "$logs" | grep -F 'auth.waiting_for_approval' | tail -n1 || true)
        if [ -n "$line" ]; then
            ENROL_URL=$(printf '%s' "$line" | sed -n 's/.*"url":"\([^"]*\)".*/\1/p')
            ENROL_CODE=$(printf '%s' "$line" | sed -n 's/.*"code":"\([^"]*\)".*/\1/p')
            [ -n "$ENROL_URL" ] && return 0
        fi
        if printf '%s' "$logs" | grep -q 'tunnel.connected\|auth.enrolled'; then
            return 2
        fi
        if ! docker inspect -f '{{.State.Running}}' reverse-agent 2>/dev/null | grep -q true; then
            printf '%s\n' "$logs" | tail -n 20 >&2
            die "the agent exited before enrolment; see $LOG_FILE"
        fi
        sleep 1
    done
    printf '%s\n' "$logs" | tail -n 20 >&2
    die "no enrolment link after ${ENROLL_TIMEOUT}s; see $LOG_FILE"
}

wait_for_approval() {
    deadline=$((SECONDS + APPROVAL_TIMEOUT))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if docker logs --since "$LOG_START" reverse-agent 2>&1 | grep -q 'tunnel.connected'; then
            return 0
        fi
        sleep 2
    done
    return 1
}

banner
check_prereqs
resolve_install_dir
WORK_DIR=$(mktemp -d)
trap cleanup EXIT
load_engine_key

if [ "$RECONFIGURE" -eq 0 ] && [ -z "$UPSTREAM" ] && [ -z "$MODEL" ]; then
    UPSTREAM=$(env_value AGENT_UPSTREAM_URL)
fi
choose_server
resolve_settings
check_identity
detect_gpu
write_config

start_agent
set +e
wait_for_enrolment
result=$?
set -e

if [ "$AUTO" -eq 1 ]; then
    case "$result" in
        0) printf '%s\n' "$ENROL_URL" ;;
        2) ;;
        *) exit 1 ;;
    esac
    exit 0
fi
case "$result" in
    0)
        printf '\n%sAuthorization required%s\n' "$CYAN" "$RESET"
        printf '  Open: %s\n' "$ENROL_URL"
        [ -n "$ENROL_CODE" ] && printf '  Code: %s\n' "$ENROL_CODE"
        printf '\nWaiting for approval...\n'
        if wait_for_approval; then
            printf '%sTunnel connected.%s\n' "$GREEN" "$RESET"
        else
            warn "approval is still pending; follow it with: docker logs -f reverse-agent"
        fi
        ;;
    2)
        printf '%sAgent already enrolled; tunnel is running.%s\n' "$GREEN" "$RESET"
        ;;
esac
printf '\nUseful commands:\n  docker logs -f reverse-agent\n  docker compose -f %s/compose.yml restart\n' "$INSTALL_DIR"
