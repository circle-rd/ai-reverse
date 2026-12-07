# Pinned CUDA runtime; the node configuration must reference this image by
# digest so a job always runs the bytes that were reviewed.
FROM nvidia/cuda:12.6.3-cudnn-runtime-ubuntu24.04@sha256:8aef630a54bc5c5146ae5ce68e6af5caa3df0fb690bb91544175c91f307e4356

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TMPDIR=/work \
    HOME=/work

RUN apt-get update \
    && apt-get install --no-install-recommends --yes python3 python3-pip \
    && rm -rf /var/lib/apt/lists/* \
    && pip3 install --no-cache-dir --break-system-packages \
        "jupyter_client==8.6.3" \
        "ipykernel==6.29.5" \
        "numpy==2.1.3" \
        "safetensors==0.4.5"

COPY runner.py /opt/runner/runner.py

RUN mkdir -p /work && chown 10001:10001 /work
USER 10001:10001
WORKDIR /work

ENTRYPOINT ["python3", "/opt/runner/runner.py"]
