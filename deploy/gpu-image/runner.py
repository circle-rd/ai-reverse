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
import uuid
from typing import Any

from jupyter_client import KernelManager

MAX_TEXT = 64 * 1024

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
'''


def emit(event: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(event, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def b64decode(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def b64encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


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
    if not isinstance(keyword, dict):
        raise ValueError("keyword arguments must be an object")
    call = f"__raiversed_call(*{positional!r}, **{keyword!r})"
    return (
        "def __raiversed_call(*args, **kwargs):\n"
        + indent(job["code"])
        + "\n"
        + f"__raiversed_result = {call}\n"
        + ENCODER
    )


def run(job: dict[str, Any]) -> int:
    text = program(job)
    os.environ["CUDA_VISIBLE_DEVICES"] = ",".join(str(i) for i in job.get("gpuIndexes", []))
    connection = os.path.join(tempfile.mkdtemp(prefix="kernel-"), "connection.json")
    manager = KernelManager(kernel_name="python3")
    manager.connection_file = connection
    manager.start_kernel()
    client = manager.client()
    client.session.key = uuid.uuid4().hex.encode("ascii")
    client.start_channels()

    result_text: str | None = None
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
            elif kind == "execute_result":
                data = content.get("data", {})
                if isinstance(data, dict) and isinstance(data.get("text/plain"), str):
                    result_text = data["text/plain"]
            elif kind == "status" and content.get("execution_state") == "idle":
                idle = True

        reply = client.get_shell_msg(timeout=30)
        if reply["content"].get("status") != "ok":
            failed = True
        if not failed and result_text is not None:
            emit({"type": "result", "data": b64encode(result_text.encode("utf-8"))})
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
