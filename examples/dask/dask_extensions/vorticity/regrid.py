"""Grid construction and conservative regridding for the vorticity workflow.

Builds a CDO-style lonlat grid (a lat/lon range plus an 'rNNNxMMM' point count) and
wraps xESMF for the conservative regrid this module is named after. `xesmf` is
imported lazily, only inside `conservative_regrid`, so importing this module -- and
therefore `dask_extensions` -- never requires xesmf to be installed.
"""

import numpy as np
import xarray as xr


def parse_range(range_spec):
    """Parse a 'first:last' range string, as used for lat_range/lon_range."""
    first, last = (float(v) for v in str(range_spec).split(':'))
    return first, last


def target_grid_from_ranges(lat_range, lon_range, new_grid):
    """Build a CDO-style lonlat grid for 'rNNNxMMM' over the given lat/lon ranges.

    The declared size in 'rNNNxMMM' is the number of intervals, not points: the grid
    spans [first, last] inclusive, so it has size + 1 points at (last - first) / size
    degrees spacing. Example: lat_range='0:70', lon_range='100:320', new_grid='r220x70'
    -> 221 x 71 points at exactly 1 degree.
    """
    xsize, ysize = (int(v) for v in new_grid.lower().lstrip('r').split('x'))
    yfirst, ylast = parse_range(lat_range)
    xfirst, xlast = parse_range(lon_range)
    xinc = (xlast - xfirst) / xsize
    yinc = (ylast - yfirst) / ysize
    xsize += 1
    ysize += 1
    lon = xfirst + xinc * np.arange(xsize)
    lat = yfirst + yinc * np.arange(ysize)
    lon_b = xfirst + xinc * (np.arange(xsize + 1) - 0.5)
    lat_b = np.clip(yfirst + yinc * (np.arange(ysize + 1) - 0.5), -90.0, 90.0)
    return xr.Dataset(coords={
        'lat': ('lat', lat), 'lon': ('lon', lon),
        'lat_b': ('lat_b', lat_b), 'lon_b': ('lon_b', lon_b),
    })


def bounds_from_midpoints(centres):
    """Reconstruct cell edges from 1-D cell centres (midpoint rule, linear
    extrapolation at the two ends)."""
    edges = np.empty(centres.size + 1, dtype='float64')
    edges[1:-1] = 0.5 * (centres[:-1] + centres[1:])
    edges[0] = centres[0] - 0.5 * (centres[1] - centres[0])
    edges[-1] = centres[-1] + 0.5 * (centres[-1] - centres[-2])
    return edges


def grid_with_bounds(ds, lat='lat', lon='lon'):
    """Grid definition for xESMF: 1-D centres plus the n+1 corner arrays it needs for
    conservative regridding.

    Prefers the CF bounds shipped with CMIP6 (lat_bnds/lon_bnds, shape (n, 2)) and
    falls back to midpoint reconstruction when they are absent or non-contiguous.
    """
    coords = {}
    for dim, bnds_name in ((lat, f'{lat}_bnds'), (lon, f'{lon}_bnds')):
        centres = ds[dim].astype('float64').values
        bnds = ds[bnds_name].astype('float64').values if bnds_name in ds.variables else None
        if (bnds is not None and bnds.ndim == 2 and bnds.shape == (centres.size, 2)
                and np.allclose(bnds[1:, 0], bnds[:-1, 1])):
            edges = np.concatenate([bnds[:, 0], bnds[-1:, 1]])
        else:
            edges = bounds_from_midpoints(centres)
        coords[dim] = (dim, centres)
        coords[f'{dim}_b'] = (f'{dim}_b', edges)
    return xr.Dataset(coords=coords)


def conservative_regrid(data, source_grid, target_grid, method='conservative_normed',
                         fraction_threshold=0.0):
    """Conservative regrid of `data` (already matching `source_grid`'s lat/lon) onto
    `target_grid`, via xESMF.

    `method='conservative_normed'` matches cdo remapcon's default fracarea
    normalisation (sum(w*v) / sum(w)); plain 'conservative' divides by the destination
    cell area instead (ESMF's DSTAREA) and under-reports partially covered cells --
    which this grid has at its outer edge, where the source subset ends short of the
    target's last cell. `periodic=False` because the longitude range is not a full
    circle. `keep_attrs=True` because xESMF's own default drops the standard_name /
    long_name / units the caller just set on the vorticity field.
    """
    import xesmf as xe  # lazy: absent from the plain pip venv, present only where ESMF is installed

    regridder = xe.Regridder(source_grid, target_grid, method=method, periodic=False)
    regridded = regridder(data, keep_attrs=True)

    if fraction_threshold > 0.0:
        coverage_probe = xr.DataArray(
            np.ones((source_grid.sizes['lat'], source_grid.sizes['lon'])),
            dims=('lat', 'lon'),
            coords={'lat': source_grid['lat'], 'lon': source_grid['lon']},
        )
        fraction = regridder(coverage_probe)
        regridded = regridded.where(fraction >= fraction_threshold)

    return regridded
