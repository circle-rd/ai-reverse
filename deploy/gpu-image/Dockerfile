# Sandbox image for one Python runtime. The base is pinned and the build is
# intentionally apt-free: the previous release failed on a snapshot.ubuntu.com
# outage, and Python plus CUDA come from uv and wheels.
ARG BASE_IMAGE=ghcr.io/circle-rd/jupyverse-base:26.04
FROM ${BASE_IMAGE}

ARG PYTHON_VERSION=3.14

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MPLBACKEND=agg \
    TMPDIR=/work \
    HOME=/work \
    UV_NO_PROGRESS=1 \
    UV_PYTHON_INSTALL_DIR=/opt/python \
    PATH=/opt/venv/bin:$PATH

COPY --from=ghcr.io/astral-sh/uv:0.9.18@sha256:5713fa8217f92b80223bc83aac7db36ec80a84437dbc0d04bbc659cae030d8c9 /uv /usr/local/bin/uv

RUN mkdir -p /work && chown 10001:10001 /work

COPY requirements/${PYTHON_VERSION}/ /opt/requirements/${PYTHON_VERSION}/

RUN UV_CACHE_DIR=/tmp/uv-cache uv python install "${PYTHON_VERSION}" \
    && UV_CACHE_DIR=/tmp/uv-cache uv venv --python "${PYTHON_VERSION}" /opt/venv \
    && UV_CACHE_DIR=/tmp/uv-cache UV_PROJECT_ENVIRONMENT=/opt/venv uv sync \
        --frozen \
        --no-dev \
        --no-install-project \
        --project "/opt/requirements/${PYTHON_VERSION}" \
    && /opt/venv/bin/python -m ipykernel install --sys-prefix \
    && rm -rf /tmp/uv-cache

COPY runner.py /opt/runner/runner.py

USER 10001:10001
WORKDIR /work

ENTRYPOINT ["/opt/venv/bin/python", "/opt/runner/runner.py"]
