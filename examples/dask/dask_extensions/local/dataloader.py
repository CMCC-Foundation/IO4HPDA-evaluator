import os.path
import re

import numpy as np
import xarray as xr
import dask
from dask.distributed import LocalCluster, Client
import dask.array as da
import pandas as pd

from IO4HPDA import IO4HPDADataLoader

DEFAULT_ZARR_VERSION = 2
_ZARR_VERSIONS = (2, 3)
_ZARR_LABEL_RE = re.compile(r'^\s*zarr\s*v(\d+)', re.IGNORECASE)


def _parse_zarr_version(value):
    """Normalise the 'zarr_version' configuration kwarg to 2, 3 or None."""
    if value is None:
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        parsed = None
    if parsed not in _ZARR_VERSIONS:
        raise ValueError(f"'zarr_version' must be one of {_ZARR_VERSIONS}, got {value!r}")
    return parsed


def _detect_zarr_version(path):
    """Zarr format version of the store at 'path', or None if it can't be determined.
    zarr-python prefers v3 when both metadata documents are present, so check
    zarr.json first."""
    if os.path.exists(os.path.join(path, 'zarr.json')):
        return 3
    if os.path.exists(os.path.join(path, '.zgroup')):
        return 2
    return None


def _resolve_zarr_version(path, declared, label=None):
    """Effective Zarr version of an existing store, checked against the
    configuration's 'zarr_version' and 'format' values."""
    detected = _detect_zarr_version(path)
    if detected is None:
        raise ValueError(f"'{path}' is not a Zarr store (no zarr.json, no .zgroup)")
    if declared is not None and declared != detected:
        raise ValueError(
            f"configuration declares zarr_version = {declared} but the store at "
            f"'{path}' is Zarr v{detected}; delete '{path}' to regenerate it"
        )
    match = _ZARR_LABEL_RE.match(str(label or ''))
    if match and int(match.group(1)) != detected:
        raise ValueError(
            f"configuration declares format = '{label}' but the store at "
            f"'{path}' is Zarr v{detected}"
        )
    return detected


class DaskDataGenerator(IO4HPDADataLoader):

    def __init__(self, name, **kwargs):
        super().__init__(name=name)
        self.path = kwargs.get('path')
        self.chunk_layout = kwargs.get('chunk_layout')
        self.shape = kwargs.get('shape')
        self.engine = kwargs.get('engine')
        self.dtype =  kwargs.get('dtype', 'np.float32')
        self.format = kwargs.get('format')
        self.zarr_version = _parse_zarr_version(kwargs.get('zarr_version'))

    def generate(self):
        if not os.path.exists(self.path):
            output_dir = os.path.dirname(self.path)
            if output_dir:
                os.makedirs(output_dir, exist_ok=True)

            dask_cluster = LocalCluster(
                n_workers=8,
                memory_limit=f'{32 // 8}G',
                threads_per_worker=1,
                local_directory='./dask_temp'
            )
            client = Client(dask_cluster)

            chunks = tuple(int(x.strip()) for x in self.chunk_layout.split(","))

            data = da.random.random(self.shape, chunks=chunks).astype(eval(self.dtype))
            times = pd.date_range("2000-01-01", periods=self.shape[0], freq="h")
            lats = np.linspace(-90, 90, self.shape[1])
            lons = np.linspace(-180, 180, self.shape[2])

            ds = xr.Dataset(
                {"T_2M": (["time", "lat", "lon"], data)},
                coords={
                    "time": times,
                    "lat": lats,
                    "lon": lons,
                }
            )

            if self.engine=='zarr':
                zarr_format = self.zarr_version if self.zarr_version is not None else DEFAULT_ZARR_VERSION
                x = ds.to_zarr(self.path, compute=False, mode='w',
                                zarr_format=zarr_format, consolidated=True)
            elif self.engine=='netcdf4' or self.engine=='h5netcdf':
                encoding = {
                    'lat': {'zlib': False, '_FillValue': None},
                    'lon': {'zlib': False, '_FillValue': None},
                    'time': {'zlib': False, '_FillValue': None},
                    'T_2M': {
                        'chunksizes': [chunks[0], chunks[1], chunks[2]],
                        'zlib': True,
                        'complevel': 3
                    }
                }
                x = ds.to_netcdf(self.path, mode='w', compute=False, engine=self.engine, encoding=encoding)

            x.compute()
            client.shutdown()

    def load(self):
        print('[*] Generating data...')
        self.generate()
        print('[+] Done.')
        print('[*] Loading data...')
        if self.engine == 'zarr':
            version = _resolve_zarr_version(self.path, self.zarr_version, self.format)
            print(f"[+] Zarr v{version} store at '{self.path}'")
        self.data = xr.open_mfdataset(self.path, engine=self.engine, combine='nested', chunks={})
        print('[+] Done.')

class DaskDataLoader(IO4HPDADataLoader):

    def __init__(self, name, **kwargs):
        super().__init__(name=name)
        self.path = kwargs.get('path')
        self.chunk_layout = kwargs.get('chunk_layout')
        self.shape = kwargs.get('shape')
        self.engine = kwargs.get('engine')
        self.format = kwargs.get('format')
        self.zarr_version = _parse_zarr_version(kwargs.get('zarr_version'))

    def load(self):
        print('[*] Loading data...')
        if self.engine == 'zarr':
            version = _resolve_zarr_version(self.path, self.zarr_version, self.format)
            print(f"[+] Zarr v{version} store at '{self.path}'")
        self.data = xr.open_mfdataset(self.path, engine=self.engine, combine='nested', chunks={})
        print('[+] Done.')