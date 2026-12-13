#!/usr/bin/env python3
"""GPU sandbox entrypoint: run one job in a local ipykernel and emit NDJSON.

The node starts this image with no network, no host mount and a read-only root.
This process never sees the caller's token or identity; it receives only the
function source, the safe-codec arguments and the granted GPU indexes.
"""

from __future__ import annotations

import base64
import json
import os
import sys
import tempfile
import traceback
from typing import Any

import numpy as np
from jupyter_client import KernelManager

MAX_TEXT = 64 * 1024
# The node drops any NDJSON frame larger than 1 MiB; the base64 form of the raw
# result must stay below that including the JSON envelope overhead.
MAX_RESULT_ENCODED = MAX_TEXT * 16 - 256
MAX_RESULT_RAW = (MAX_RESULT_ENCODED // 4) * 3

# Runs inside the kernel: turns the result into JSON with numpy arrays as .npy
# and bytes as base64. Pickle is never used.
ENCODER = r'''
import base64 as __ra_b64, io as __ra_io, json as __ra_json
import numpy as __ra_np

def __ra_encode(value):
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, bytes):
        return {"__bytes__": __ra_b64.urlsafe_b64encode(value).decode("ascii").rstrip("=")}
    if isinstance(value, __ra_np.ndarray):
        buffer = __ra_io.BytesIO()
        __ra_np.save(buffer, value, allow_pickle=False)
        return {
            "__ndarray__": __ra_b64.urlsafe_b64encode(buffer.getvalue()).decode("ascii").rstrip("="),
            "dtype": str(value.dtype),
            "shape": list(value.shape),
        }
    if isinstance(value, (list, tuple)):
        return [__ra_encode(item) for item in value]
    if isinstance(value, dict):
        return {str(key): __ra_encode(item) for key, item in value.items()}
    raise TypeError("unsupported result type: " + type(value).__name__)

__raiversed_result_json = __ra_json.dumps(__ra_encode(__raiversed_result))
with open("/work/.result.json", "w", encoding="utf-8") as __ra_fh:
    __ra_fh.write(__raiversed_result_json)
'''


def emit(event: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(event, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def b64decode(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def b64encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def encode(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, bytes):
        return {"__bytes__": base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")}
    if isinstance(value, np.ndarray):
        buffer = __import__("io").BytesIO()
        np.save(buffer, value, allow_pickle=False)
        return {
            "__ndarray__": base64.urlsafe_b64encode(buffer.getvalue()).decode("ascii").rstrip("="),
            "dtype": str(value.dtype),
            "shape": list(value.shape),
        }
    if isinstance(value, (list, tuple)):
        return [encode(item) for item in value]
    if isinstance(value, dict):
        return {str(key): encode(item) for key, item in value.items()}
    raise TypeError(f"unsupported argument type: {type(value).__name__}")


DECODER = r'''
import base64 as __ra_b64, json as __ra_json
import numpy as __ra_np

def __ra_decode(value):
    if isinstance(value, list):
        return [__ra_decode(item) for item in value]
    if isinstance(value, dict):
        if "__bytes__" in value:
            raw = str(value["__bytes__"])
            return __ra_b64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
        if "__ndarray__" in value:
            raw = str(value["__ndarray__"])
            data = __ra_b64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
            return __ra_np.load(__import__("io").BytesIO(data), allow_pickle=False)
        return {str(key): __ra_decode(item) for key, item in value.items()}
    return value
'''


def decode(value: Any) -> Any:
    if isinstance(value, list):
        return [decode(item) for item in value]
    if isinstance(value, dict):
        if "__bytes__" in value:
            return b64decode(str(value["__bytes__"]))
        if "__ndarray__" in value:
            import numpy as np

            return np.load(
                __import__("io").BytesIO(b64decode(str(value["__ndarray__"]))),
                allow_pickle=False,
            )
        return {key: decode(item) for key, item in value.items()}
    return value


def indent(code: str) -> str:
    lines = code.splitlines() or ["pass"]
    return "\n".join("    " + line for line in lines)


def program(job: dict[str, Any]) -> str:
    raw = json.loads(b64decode(job["args"]))
    if not isinstance(raw, list) or len(raw) != 2:
        raise ValueError("args must decode to [positional, keyword]")
    positional, keyword = decode(raw[0]), decode(raw[1])
    if not isinstance(positional, list):
        raise ValueError("positional arguments must be an array")
    if not isinstance(keyword, dict):
        raise ValueError("keyword arguments must be an object")
    encoded = json.dumps(encode([positional, keyword]))
    return (
        DECODER
        + "\n__raiversed_args = __ra_decode(__ra_json.loads("
        + repr(encoded)
        + "))\n"
        + "def __raiversed_call(*args, **kwargs):\n"
        + indent(job["code"])
        + "\n"
        + "__raiversed_result = __raiversed_call(*__raiversed_args[0], **__raiversed_args[1])\n"
        + ENCODER
    )


def run(job: dict[str, Any]) -> int:
    text = program(job)
    # /work is populated from the image with root-owned dot directories; give
    # IPython and Jupyter fresh writable paths before the kernel inherits them.
    os.environ.setdefault("IPYTHONDIR", "/work/ipython")
    os.environ.setdefault("JUPYTER_CONFIG_DIR", "/work/jupyter")
    # The container sees only the granted devices through CDI, renumbered from
    # zero. Setting CUDA_VISIBLE_DEVICES to host indexes would map to nothing.
    connection = os.path.join(tempfile.mkdtemp(prefix="kernel-"), "connection.json")
    manager = KernelManager(kernel_name="python3", transport="ipc")
    manager.connection_file = connection
    manager.start_kernel()
    client = manager.client()
    client.start_channels()

    failed = False
    try:
        client.wait_for_ready(timeout=60)
        message_id = client.execute(text)
        idle = False
        while not idle:
            message = client.get_iopub_msg(timeout=float(job["timeoutSecs"]))
            if message["parent_header"].get("msg_id") != message_id:
                continue
            kind = message["msg_type"]
            content = message["content"]
            if kind == "stream":
                name = content.get("name", "stdout")
                emit(
                    {
                        "type": "stderr" if name == "stderr" else "stdout",
                        "text": str(content.get("text", ""))[:MAX_TEXT],
                    }
                )
            elif kind == "error":
                failed = True
                emit(
                    {
                        "type": "error",
                        "ename": str(content.get("ename", "Error"))[:200],
                        "evalue": str(content.get("evalue", ""))[:2000],
                        "traceback": [
                            str(line)[:2000] for line in content.get("traceback", [])[-50:]
                        ],
                    }
                )
            elif kind == "status" and content.get("execution_state") == "idle":
                idle = True

        reply = client.get_shell_msg(timeout=30)
        if reply["content"].get("status") != "ok":
            failed = True
        if not failed:
            try:
                with open("/work/.result.json", "rb") as handle:
                    raw = handle.read(MAX_RESULT_RAW + 1)
            except OSError:
                failed = True
                emit(
                    {
                        "type": "error",
                        "ename": "ProtocolError",
                        "evalue": "the sandbox did not produce a result",
                        "traceback": [],
                    }
                )
            else:
                if len(raw) > MAX_RESULT_RAW:
                    failed = True
                    emit({"type": "error", "ename": "ResultTooLarge", "evalue": "the result exceeds the frame limit", "traceback": []})
                else:
                    encoded = b64encode(raw)
                    if len(encoded) > MAX_RESULT_ENCODED:
                        failed = True
                        emit({"type": "error", "ename": "ResultTooLarge", "evalue": "the result exceeds the frame limit", "traceback": []})
                    else:
                        emit({"type": "result", "data": encoded})
        return 0 if not failed else 1
    finally:
        client.stop_channels()
        manager.shutdown_kernel(now=True)


def main() -> int:
    try:
        job = json.load(sys.stdin)
        return run(job)
    except Exception as error:  # noqa: BLE001 - the sandbox must always answer
        emit(
            {
                "type": "error",
                "ename": type(error).__name__,
                "evalue": str(error)[:2000],
                "traceback": [line[-2000:] for line in traceback.format_exc().splitlines()[-50:]],
            }
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
