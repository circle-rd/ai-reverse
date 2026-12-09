# Pinned CUDA runtime; the node configuration must reference this image by
# digest so a job always runs the bytes that were reviewed.
FROM nvidia/cuda:12.6.3-cudnn-runtime-ubuntu24.04@sha256:8aef630a54bc5c5146ae5ce68e6af5caa3df0fb690bb91544175c91f307e4356

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MPLBACKEND=agg \
    TMPDIR=/work \
    HOME=/work

# Ubuntu packages are pinned by pointing the archive at a dated snapshot; the
# whole package graph is then reproducible without per-package versions.
# Fails the build if the sources layout is not understood instead of
# silently installing unpinned packages.
# Note: snapshot.ubuntu.com requires no authentication for the `ubuntu` tree
# but requires a Launchpad login for `ubuntu-ports` (arm64), so the pinning
# applies to amd64 only; other architectures keep the live ports archive with a
# warning instead of failing.
RUN set -eu; \
    snapshot=20261101T000000Z; \
    arch="$(dpkg --print-architecture)"; \
    if [ "$arch" = "amd64" ]; then \
        target="https://snapshot.ubuntu.com/ubuntu/${snapshot}"; \
        sources=/etc/apt/sources.list.d/ubuntu.sources; \
        if [ -f "$sources" ]; then \
            sed -i -E "s|^URIs:.*|URIs: ${target}|" "$sources"; \
        elif [ -f /etc/apt/sources.list ]; then \
            sed -i -E -e "s|https?://archive.ubuntu.com/ubuntu|${target}|g" \
                      -e "s|https?://security.ubuntu.com/ubuntu|${target}|g" \
                /etc/apt/sources.list; \
        else \
            echo "no apt sources found; refusing to install unpinned packages" >&2; exit 1; \
        fi; \
        grep -r "snapshot.ubuntu.com/ubuntu/${snapshot}" /etc/apt/ >/dev/null || { echo "apt snapshot rewrite failed" >&2; exit 1; }; \
    else \
        echo "warning: no anonymous dated snapshot for $arch; using the live ports archive for this build" >&2; \
    fi; \
    apt-get -o Acquire::Retries=10 -o Acquire::http::Timeout=30 -o Acquire::https::Timeout=30 update \
    && apt-get -o Acquire::Retries=10 -o Acquire::http::Timeout=30 -o Acquire::https::Timeout=30 install --no-install-recommends --yes python3 python3-pip \
    && rm -rf /var/lib/apt/lists/*

# One resolved, hash-locked set: no package is installed outside requirements.txt.
# Wheels only: no source build, so no compiler is needed in the image.
COPY requirements.txt /opt/runner/requirements.txt
RUN pip3 install --no-cache-dir --no-compile --require-hashes --only-binary=:all: --break-system-packages \
        --extra-index-url https://download.pytorch.org/whl/cu126 \
        -r /opt/runner/requirements.txt

COPY runner.py /opt/runner/runner.py

RUN mkdir -p /work && chown 10001:10001 /work
USER 10001:10001
WORKDIR /work

ENTRYPOINT ["python3", "/opt/runner/runner.py"]
