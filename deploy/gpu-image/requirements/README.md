# Sandbox Python locks

One uv project per supported Python minor. Each project pins the direct
requirements of the sandbox and resolves them for both `x86_64` and `aarch64`
Linux. `uv.lock` is the source of truth; `requirements.txt` is the reviewable
export. The Dockerfile installs the lock with `uv sync --frozen`.

Direct set: `ipykernel`, `jupyter-client`, `numpy`, `torch` (cu130),
`cupy-cuda13x[ctk]`, `cuda-bindings==13.0.3` (aligned with the CUDA 13.0 runtime
and the DGX Spark R580 driver), `scipy`, `pandas`, `scikit-learn`, `xarray`,
`h5py`, `netCDF4`, `rasterio`, `pyproj`, `shapely`, `geopandas` and `matplotlib`
(Agg). `torch` comes from `https://download.pytorch.org/whl/cu130`; the source
mapping lives in `pyproject.toml`.

Regenerate a lock and its export:

```sh
cd deploy/gpu-image/requirements/3.14
uv lock --python 3.14
uv export --frozen --no-emit-project --format requirements-txt -o requirements.txt
```

The sandbox Dockerfile installs the lock with `uv sync --frozen`, so the build
never resolves dependencies. CI checks `uv lock --check` and re-exports each
lock to detect drift.
