import importlib.util
import os

import numpy as np
import xarray as xr

from IO4HPDA import IO4HPDATask

from .regrid import conservative_regrid, grid_with_bounds, parse_range, target_grid_from_ranges

# IO4HPDAFramework._get_task_from_config passes task kwargs and environment kwargs from
# the same dict (see framework.py), so a VorticityTask kwarg with one of these names
# would silently override the matching DaskEnv kwarg instead of raising.
_ENV_KWARGS = {'cores', 'local', 'nodes', 'memory_limit', 'local_directory'}


class VorticityTask(IO4HPDATask):
    """Relative vorticity from surface wind components.

    Reads a pressure field and the two wind components from `self.dataloader.data`,
    subsets a lat/lon box, divides each wind component by a WGS84 metric factor
    derived from latitude, differentiates along lat/lon, and writes a NetCDF with the
    pressure field (renamed) and the vorticity.

    Source-agnostic by design: it works with any dataloader whose `.data` exposes the
    three variables, whether synthetic (DaskWindDataGenerator) or FDO-discovered
    (DaskFDODataLoader configured with variable = [pressure, u, v]).
    """

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name, dataloader)

        collisions = _ENV_KWARGS & kwargs.keys()
        if collisions:
            raise ValueError(
                f"VorticityTask kwargs {sorted(collisions)} collide with DaskEnv kwargs; "
                "the framework threads task and environment kwargs from the same dict "
                "(see IO4HPDAFramework._get_task_from_config), so these names cannot be reused."
            )

        self.pressure_variable = kwargs.get('pressure_variable', 'psl')
        self.u_variable = kwargs.get('u_variable', 'uas')
        self.v_variable = kwargs.get('v_variable', 'vas')
        self.output_pressure_variable = kwargs.get('output_pressure_variable', 'msl')
        self.output_variable = kwargs.get('output_variable', 'vo_10m')

        self.lat_range = kwargs.get('lat_range', '0:70')
        self.lon_range = kwargs.get('lon_range', '100:320')

        # WGS84 semi-major / semi-minor axes, metres.
        self.equatorial_radius = float(kwargs.get('equatorial_radius', 6378137.0))
        self.polar_radius = float(kwargs.get('polar_radius', 6356752.0))

        self.derivative = kwargs.get('derivative', 'gradient')
        self.edge_order = int(kwargs.get('edge_order', 1))

        self.regrid = bool(kwargs.get('regrid', False))
        self.new_grid = kwargs.get('new_grid', 'r220x70')
        self.regrid_method = kwargs.get('regrid_method', 'conservative_normed')
        self.fraction_threshold = float(kwargs.get('fraction_threshold', 0.0))

        self.level = kwargs.get('level')
        self.level_name = kwargs.get('level_name', 'plev')

        self.time_chunk = kwargs.get('time_chunk')

        self.output_path = kwargs.get('output_path', 'experiment/vorticity.nc')
        self.engine = kwargs.get('engine', 'netcdf4')
        self.output_dtype = kwargs.get('output_dtype', 'float32')
        self.drop_global_attrs = kwargs.get(
            'drop_global_attrs', ['history', 'history_of_appended_files', 'CDO', 'NCO'])

        # Fail here, at configuration-load time, instead of after minutes of discovery/I/O.
        if self.regrid and importlib.util.find_spec('xesmf') is None:
            raise ImportError(
                "regrid = true needs xesmf (and a working ESMF/esmpy). Install the optional "
                "'vorticity' extra inside an environment that already provides ESMF -- esmpy "
                "is not installable from PyPI alone."
            )
        if self.derivative == 'spline' and importlib.util.find_spec('scipy') is None:
            raise ImportError("derivative = 'spline' needs scipy (optional 'vorticity' extra).")
        if self.derivative not in ('gradient', 'spline'):
            raise ValueError(
                f"Unknown derivative mode '{self.derivative}'; expected 'gradient' or 'spline'")

    def run(self):
        ds = self.dataloader.data

        missing = [v for v in (self.pressure_variable, self.u_variable, self.v_variable)
                   if v not in ds.data_vars]
        if missing:
            raise KeyError(
                f"Variable(s) {missing} are not in the dataset (found: {sorted(ds.data_vars)}); "
                "check the variable facets of the query."
            )

        # .sel with an ascending slice on a descending coordinate returns an empty
        # selection instead of raising, so normalise orientation before subsetting.
        for dim in ('lat', 'lon'):
            if dim in ds.dims and ds.sizes[dim] > 1 and float(ds[dim][0]) > float(ds[dim][-1]):
                ds = ds.sortby(dim)

        ds = ds.sel(lat=slice(*parse_range(self.lat_range)),
                    lon=slice(*parse_range(self.lon_range)))
        if ds.sizes.get('lat', 0) == 0 or ds.sizes.get('lon', 0) == 0:
            raise ValueError(
                f"Empty selection for lat_range='{self.lat_range}', lon_range='{self.lon_range}'; "
                "check the range against the dataset's own lat/lon extent."
            )

        # Optional pressure level, for wind components defined on multiple levels
        # (e.g. 850 hPa u/v) instead of a single surface field like uas/vas.
        if self.level is not None and self.level_name in ds.dims:
            ds = ds.sel({self.level_name: float(self.level)}, method='nearest')
            ds = ds.drop_vars([self.level_name, f'{self.level_name}_bnds'], errors='ignore')

        # Captured before dropping bounds/chunking: xESMF needs the source grid's own
        # lat_bnds/lon_bnds, and this dataset's lat/lon values are unchanged by either step.
        source_grid = grid_with_bounds(ds) if self.regrid else None

        # Drop CF bounds now, before chunking: a real CMIP6 calendar (e.g. '365_day')
        # makes xarray decode time_bnds as cftime objects, and chunking a cftime
        # variable whose dims aren't all covered by `chunks` hits a real xarray bug
        # (rechunk's _get_chunk omits dims=var.dims, unlike its only other caller) that
        # raises "zip() argument 2 is longer than argument 1". Synthetic data never hits
        # this: DaskWindDataGenerator's time is datetime64, not cftime, and writes no
        # time_bnds. These bounds are never needed again after grid_with_bounds above.
        ds = ds.drop_vars(['lat_bnds', 'lon_bnds', 'time_bnds'], errors='ignore')

        # Mandatory, not an optimisation: differentiate() and apply_ufunc (used by both
        # derivative='spline' and the xESMF regridder) refuse a chunked core/horizontal dim.
        chunks = {'lat': -1, 'lon': -1}
        if self.time_chunk:
            chunks['time'] = int(self.time_chunk)
        ds = ds.chunk(chunks)

        # WGS84 geocentric radius at geodetic latitude phi, in metres; *pi/180 turns
        # it into metres per degree, since lat/lon below are differentiated in degrees.
        phi = np.deg2rad(ds['lat'].astype('float64'))
        a, b = self.equatorial_radius, self.polar_radius
        radius = np.sqrt(
            ((a ** 2 * np.cos(phi)) ** 2 + (b ** 2 * np.sin(phi)) ** 2)
            / ((a * np.cos(phi)) ** 2 + (b * np.sin(phi)) ** 2)
        )
        meridional_factor = radius * (np.pi / 180.0)
        zonal_factor = meridional_factor * np.cos(phi)

        du_dlat = self._derivative(ds[self.u_variable], 'lat')
        dv_dlon = self._derivative(ds[self.v_variable], 'lon')
        # This 2-term form omits the u*tan(phi)/R contribution of the full spherical
        # relative-vorticity formula: accurate away from the poles, not exact.
        vorticity = dv_dlon / zonal_factor - du_dlat / meridional_factor

        vorticity = vorticity.where(np.isfinite(vorticity))  # +/-inf near cos(lat)=0 -> NaN
        vorticity.attrs = {
            'standard_name': 'atmosphere_relative_vorticity',
            'long_name': 'Vorticity (relative)',
            'units': 's**-1',
        }

        pressure = ds[self.pressure_variable]  # renamed on output only; attrs kept as-is

        out = xr.Dataset({
            self.output_pressure_variable: pressure,
            self.output_variable: vorticity,
        })
        out = out.drop_vars(
            [name for name in out.coords if name not in ('time', 'lat', 'lon')], errors='ignore')
        # Pin a fixed dimension order in the output file.
        out = out.transpose('time', 'lat', 'lon', missing_dims='ignore')

        if self.regrid:
            target_grid = target_grid_from_ranges(self.lat_range, self.lon_range, self.new_grid)
            out = conservative_regrid(
                out, source_grid, target_grid,
                method=self.regrid_method, fraction_threshold=self.fraction_threshold,
            )

        # Drop inherited provenance attributes that describe the source file's
        # processing history, not this task's own output.
        out.attrs = {k: v for k, v in ds.attrs.items() if k not in self.drop_global_attrs}

        # Arithmetic drops attrs but not encoding: .sel/.chunk keep the source's
        # chunksizes/_FillValue/dtype, which no longer match this dataset's shape and
        # would make netCDF4 reject the write. Clear before assigning our own.
        for name in out.variables:
            out[name].encoding = {}
        encoding = {name: {'zlib': True, 'complevel': 3, 'dtype': self.output_dtype}
                    for name in out.data_vars}

        source_path = getattr(self.dataloader, 'path', None)
        if source_path and os.path.abspath(self.output_path) == os.path.abspath(source_path):
            raise ValueError(
                f"output_path '{self.output_path}' must differ from the loader's source path: "
                "writing over the file being lazily read would corrupt both."
            )

        output_dir = os.path.dirname(self.output_path)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)
        out.to_netcdf(self.output_path, mode='w', engine=self.engine, encoding=encoding)
        print(f"[+] Vorticity written to '{self.output_path}'")

    def _derivative(self, da, dim):
        if self.derivative == 'spline':
            # Natural cubic spline: zero second derivative imposed at the two
            # endpoints, since the true curvature there is unknown.
            return xr.apply_ufunc(
                _spline_derivative, da,
                kwargs={'coord': da[dim].astype('float64').values},
                input_core_dims=[[dim]], output_core_dims=[[dim]],
                dask='parallelized', output_dtypes=[np.float64],
            ).transpose(*da.dims)
        return da.differentiate(dim, edge_order=self.edge_order)


def _spline_derivative(values, coord):
    """First derivative of a natural cubic spline along the last axis."""
    from scipy.interpolate import CubicSpline  # lazy: absent from the plain pip venv

    return CubicSpline(coord, values, axis=-1, bc_type='natural')(coord, 1)
