import os

import numpy as np
import pandas as pd
import xarray as xr

from IO4HPDA import IO4HPDADataLoader

from .regrid import bounds_from_midpoints


def _cell_bounds(centres):
    """(n, 2) CF cell bounds from 1-D centres, via the same midpoint rule as xESMF."""
    edges = bounds_from_midpoints(centres)
    return np.stack([edges[:-1], edges[1:]], axis=1)


class DaskWindDataGenerator(IO4HPDADataLoader):
    """Synthetic psl/uas/vas with an analytically known relative vorticity.

    uas = A(t)*U0*sin(M*lon)*cos(N*lat), vas = A(t)*V0*cos(M*lon)*cos(N*lat)
    (lon/lat in radians), so that the field VorticityTask computes has a closed form:

        zeta = A(t)*sin(M*lon)/R(lat) * (U0*N*sin(N*lat) - V0*M*cos(N*lat)/cos(lat))

    with R(lat) the WGS84 geocentric radius -- lets VorticityTask be validated without
    downloading anything. The grid is deliberately not aligned with the task's lat/lon
    subset nor with its regrid target, so both the subset and the regrid are exercised
    against genuine partial coverage, as they would be on real CMIP6 data.
    """

    def __init__(self, name, **kwargs):
        super().__init__(name=name)
        self.path = kwargs.get('path')
        self.engine = kwargs.get('engine', 'netcdf4')
        self.dtype = kwargs.get('dtype', 'np.float32')
        self.chunk_layout = kwargs.get('chunk_layout', '-1, -1, -1')

        self.lat_range = kwargs.get('lat_range', '-6:76')
        self.lon_range = kwargs.get('lon_range', '94:326')
        self.lat_step = float(kwargs.get('lat_step', 0.75))
        self.lon_step = float(kwargs.get('lon_step', 1.5))

        self.time_steps = int(kwargs.get('time_steps', 365))
        self.time_start = kwargs.get('time_start', '2015-01-01')
        self.freq = kwargs.get('freq', 'D')

        self.pressure_variable = kwargs.get('pressure_variable', 'psl')
        self.u_variable = kwargs.get('u_variable', 'uas')
        self.v_variable = kwargs.get('v_variable', 'vas')

        self.u_amplitude = float(kwargs.get('u_amplitude', 10.0))
        self.v_amplitude = float(kwargs.get('v_amplitude', 5.0))
        self.zonal_wavenumber = float(kwargs.get('zonal_wavenumber', 2.0))
        self.meridional_wavenumber = float(kwargs.get('meridional_wavenumber', 3.0))
        self.amplitude_variation = float(kwargs.get('amplitude_variation', 0.1))

        self.write_bounds = bool(kwargs.get('write_bounds', True))

    def generate(self):
        if os.path.exists(self.path):
            return
        output_dir = os.path.dirname(self.path)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)

        lat_first, lat_last = (float(v) for v in self.lat_range.split(':'))
        lon_first, lon_last = (float(v) for v in self.lon_range.split(':'))
        lat = np.arange(lat_first, lat_last + self.lat_step / 2, self.lat_step)
        lon = np.arange(lon_first, lon_last + self.lon_step / 2, self.lon_step)
        time = pd.date_range(self.time_start, periods=self.time_steps, freq=self.freq)

        phi = np.deg2rad(lat)[None, :, None]
        lam = np.deg2rad(lon)[None, None, :]
        step = np.arange(self.time_steps)[:, None, None]
        amplitude = 1.0 + self.amplitude_variation * np.sin(2 * np.pi * step / self.time_steps)

        sin_m_lam = np.sin(self.zonal_wavenumber * lam)
        cos_m_lam = np.cos(self.zonal_wavenumber * lam)
        cos_n_phi = np.cos(self.meridional_wavenumber * phi)

        dtype = eval(self.dtype)
        uas = (amplitude * self.u_amplitude * sin_m_lam * cos_n_phi).astype(dtype)
        vas = (amplitude * self.v_amplitude * cos_m_lam * cos_n_phi).astype(dtype)
        psl = (101325.0 + 500.0 * amplitude * sin_m_lam * cos_n_phi).astype(dtype)

        ds = xr.Dataset(
            {
                self.pressure_variable: (['time', 'lat', 'lon'], psl),
                self.u_variable: (['time', 'lat', 'lon'], uas),
                self.v_variable: (['time', 'lat', 'lon'], vas),
            },
            coords={'time': time, 'lat': lat, 'lon': lon},
        )
        ds['lat'].attrs = {'standard_name': 'latitude', 'units': 'degrees_north'}
        ds['lon'].attrs = {'standard_name': 'longitude', 'units': 'degrees_east'}

        if self.write_bounds:
            ds['lat_bnds'] = (['lat', 'bnds'], _cell_bounds(lat))
            ds['lon_bnds'] = (['lon', 'bnds'], _cell_bounds(lon))
            ds['lat'].attrs['bounds'] = 'lat_bnds'
            ds['lon'].attrs['bounds'] = 'lon_bnds'

        chunks = self._resolve_chunks({'time': self.time_steps, 'lat': lat.size, 'lon': lon.size})

        encoding = {
            'time': {'zlib': False, '_FillValue': None},
            'lat': {'zlib': False, '_FillValue': None},
            'lon': {'zlib': False, '_FillValue': None},
        }
        for name in (self.pressure_variable, self.u_variable, self.v_variable):
            encoding[name] = {
                'chunksizes': [chunks['time'], chunks['lat'], chunks['lon']],
                'zlib': True,
                'complevel': 3,
            }
        if self.write_bounds:
            encoding['lat_bnds'] = {'_FillValue': None}
            encoding['lon_bnds'] = {'_FillValue': None}

        # Unlike DaskDataGenerator, this writes synchronously with no private
        # LocalCluster: the dataset is tens of MB, and a dedicated cluster here would
        # only compete for ./dask_temp scratch space with a real one already running.
        ds.to_netcdf(self.path, mode='w', engine=self.engine, encoding=encoding)

    def _resolve_chunks(self, sizes):
        layout = [c.strip() for c in self.chunk_layout.split(',')]
        resolved = {}
        for dim, spec in zip(('time', 'lat', 'lon'), layout):
            n = sizes[dim]
            resolved[dim] = n if spec in ('-1', 'None', '') else min(int(spec), n)
        return resolved

    def load(self):
        print('[*] Generating data...')
        self.generate()
        print('[+] Done.')
        print('[*] Loading data...')
        self.data = xr.open_mfdataset(self.path, engine=self.engine, combine='nested', chunks={})
        print('[+] Done.')
