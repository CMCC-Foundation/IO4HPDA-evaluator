import os.path

import numpy as np
import xarray as xr
import dask
from dask.distributed import LocalCluster, Client
import dask.array as da
import pandas as pd

from IO4HPDA import IO4HPDADataLoader


class DaskDataGenerator(IO4HPDADataLoader):

    def __init__(self, name, **kwargs):
        super().__init__(name=name)
        self.path = kwargs.get('path')
        self.chunk_layout = kwargs.get('chunk_layout')
        self.shape = kwargs.get('shape')
        self.engine = kwargs.get('engine')
        self.dtype =  kwargs.get('dtype', 'np.float32')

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
                x = ds.to_zarr(self.path, compute=False, mode='w', consolidated=True)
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
        self.data = xr.open_mfdataset(self.path, engine=self.engine, combine='nested', chunks={})
        print('[+] Done.')

class DaskDataLoader(IO4HPDADataLoader):

    def __init__(self, name, **kwargs):
        super().__init__(name=name)
        self.path = kwargs.get('path')
        self.chunk_layout = kwargs.get('chunk_layout')
        self.shape = kwargs.get('shape')
        self.engine = kwargs.get('engine')

    def load(self):
        print('[*] Loading data...')
        self.data = xr.open_mfdataset(self.path, engine=self.engine, combine='nested', chunks={})
        print('[+] Done.')