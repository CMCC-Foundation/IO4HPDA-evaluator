#!/usr/bin/env python
"""Self-contained vorticity workflow on CMIP6 data discovered through FDO.

Single-file version of the Dask/xarray vorticity workflow driven by `vorticity_fdo.toml`:
it bundles the IO4HPDA core (registry, data loader / task / environment base classes,
framework) and every class the workflow needs, so it runs without installing the
IO4HPDA package or importing `dask_extensions`.

Classes configurable by name from the TOML file (registered automatically):
    DaskFDODataLoader   FDO handle -> STAC catalog -> CMIP6 assets -> xarray dataset
    VorticityTask       relative vorticity from surface wind (optional conservative regrid)
    DaskEnv             local Dask cluster, or LSF cluster on Juno

Run from examples/dask (the configuration paths are relative):
    ../../IO4HPDA/.venv/bin/python dask_vorticity_fdo_standalone.py [vorticity_fdo.toml]

Requirements (extras of IO4HPDA/pyproject.toml; the IO4HPDA package itself is NOT needed):
    - tomli                                   only on Python < 3.11 (core dependency)
    - dask, distributed, dask_jobqueue,       extra "dask" (zarr, h5netcdf and h5py of that
      xarray, netCDF4                         extra are not used by this workflow)
    - requests, pystac-client + the FDO       extra "fdo"; the `FDO` module is not on PyPI:
      module                                  https://github.com/kulueke-dkrz/fdo-application
    - xesmf                                   extra "vorticity", needed when regrid = true;
                                              requires ESMF/esmpy (conda-only)
    - scipy                                   extra "vorticity", only for derivative = "spline"
"""

import abc
import copy
import importlib.util
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr
from dask.distributed import LocalCluster, Client, Nanny
from dask_jobqueue import LSFCluster


# ======================================================================================
# IO4HPDA core: registry
# ======================================================================================

# Subclasses of IO4HPDATask, IO4HPDAEnvironment and IO4HPDADataLoader are registered
# automatically when they are defined, so that configuration files can reference them
# by class name.
_registry = {}


def register(cls):
    _registry[cls.__name__] = cls
    return cls


def get_class(name):
    try:
        return _registry[name]
    except KeyError:
        available = ', '.join(sorted(_registry)) or '<none>'
        raise KeyError(
            f"Unknown class '{name}'. Import the module that defines it "
            f"before loading the configuration. Registered classes: {available}"
        ) from None


# ======================================================================================
# IO4HPDA core: base classes
# ======================================================================================

class IO4HPDADataLoader(abc.ABC):

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        register(cls)

    def __init__(self, name: str = 'DataLoader'):
        self.name = name
        self.data = None

    @abc.abstractmethod
    def load(self):
        '''Load data'''
        pass


class IO4HPDATask(abc.ABC):

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        register(cls)

    def __init__(self, name: str = 'Task', dataloader: IO4HPDADataLoader = None):
        self.name = name
        self.dataloader = dataloader

    def prepare_data(self):
        if self.dataloader is not None:
            self.dataloader.load()

    @abc.abstractmethod
    def run(self):
        """Override this method with the task implementation that must be measured"""
        pass


class IO4HPDAEnvironment(abc.ABC):

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        register(cls)

    def __init__(self, task: IO4HPDATask, name: str = 'Environment'):
        self.task = task
        self.name = name
        self.config = None

    def setup(self):
        """Optional: This method will be called before setting up the environment"""
        pass

    def teardown(self):
        """Optional: This method will be called at the end to clean the environment"""
        pass

    def clear(self):
        """Optional: This method will be called at the end of each run"""
        pass

    def prepare_data(self):
        self.task.prepare_data()

    def run(self):
        self.task.run()

    def get_info(self):
        return None


def deep_update(base, override):
    merged = copy.deepcopy(base)
    for key, value in override.items():
        if isinstance(value, dict) and key in merged and isinstance(merged[key], dict):
            merged[key] = deep_update(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


class IO4HPDAFramework:
    def __init__(self, tasks: list[IO4HPDAEnvironment] = [], name: str = 'Benchmark'):
        self.name = name
        self.results = []
        self.tasks = tasks
        self.log_filename = ''

    @staticmethod
    def _get_task_from_config(config, **kwargs):
        args = {}
        dataloader = None
        task = None
        env = None
        if config != {}:
            args = dict(config)
        if kwargs != {}:
            args.update(kwargs)
        if config != {} and config['dataset'] and ('loader' in config['dataset']):
            dataloader_type = config['dataset']['loader']['class']
            dataloader_kwargs = config['dataset']
            dataloader_kwargs.update(config['dataset']['loader'])
            dataloader_kwargs.pop('loader', None)
            dataloader = get_class(dataloader_type)(**dataloader_kwargs)
        if config != {} and config['task']:
            task_type = config['task']['class']
            operation = get_class(task_type)
            task_name = config['task']['name']
            task_kwargs = kwargs
            if 'kwargs' in config['task']:
                task_kwargs.update(config['task']['kwargs'])
            task = operation(name=task_name, dataloader=dataloader, **task_kwargs)
        else:
            raise ValueError("No operation set")
        if config != {} and config['environment']:
            library_type = config['environment']['class']
            library = get_class(library_type)
            env_name = config['environment']['name']
            env_kwargs = kwargs
            if 'kwargs' in config['environment']:
                env_kwargs.update(config['environment']['kwargs'])
            env = library(task, name=env_name, **env_kwargs)
        else:
            raise ValueError("No library set")
        env.config = config
        print(f"[+] Add task '{task_name}' (task type {task_type}, environment type {library_type})", flush = True)
        return env

    def setup_from_configuration(self, configs = [], **kwargs):
        print(f"[*] Load configuration...", flush = True)
        if isinstance(configs, str) or isinstance(configs, Path):
            with open(configs, "rb") as f:
                try:
                    import tomllib
                    data = tomllib.load(f)
                except ImportError:
                    import tomli
                    data = tomli.load(f)
        elif isinstance(configs, dict):
            data = configs
        else:
            raise TypeError(
                f"'configs' must be a path or a parsed configuration dict, "
                f"got {type(configs).__name__}"
            )
        configs = data.get('configs', [])
        global_config = data.get('global_config', {})
        configs = [deep_update(global_config, config) for config in configs]
        print(f"[*] Configuration loaded", flush = True)

        print(f"[*] Scanning for tasks...", flush = True)
        for config in configs:
            env = self._get_task_from_config(config, **kwargs)
            if env:
                self.tasks.append(env)
        print(f"[*] Scanning completed", flush = True)

    def run_task(self, iterations: int = 1):
        for task in self.tasks:
            nn = "s" if iterations > 1 else ""
            print(f"[*] Start task '{task.task.name}' over '{task.name}' ({iterations} iteration{nn})", flush = True)

            task.prepare_data()

            task.setup()

            task_metrics = []

            for i in range(iterations):

                j = i + 1
                print(f"[+] Iteration {j} out of {iterations}...", flush = True)

                running_time = -time.perf_counter_ns()

                task.run()

                running_time  += time.perf_counter_ns()

                print(f"[+] Iteration {j} completed in {running_time / 10**9} s", flush = True)

                task_info = task.get_info()
                task_metrics.append({
                    "iteration": j,
                    "running_time_sec": running_time / 10**9,
                    "info": task_info if task_info else {}
                })

                if j < iterations:
                    task.clear()

            print(f"[+] Task {task.task.name} completed")
            print(f"[*] Cleaning up", flush = True)
            task.teardown()
            print(f"[+] Clean-up completed", flush = True)

            final_res = {
                "benchmark_name": self.name,
                "environment": task.name,
                "task": task.task.name,
                "timestamp": datetime.now().isoformat(),
                "results": task_metrics,
                "config": task.config if task.config else {}
            }
            self.results.append(final_res)
            self._log_to_file()

    def run_matrix_benchmark(self, iterations: int = 1, configs = [], **kwargs):
        self.setup_from_configuration(configs=configs, **kwargs)
        self.run_task(iterations)

    def _log_to_file(self):
        if self.log_filename == "":
            self.log_filename = f"bench_{self.name}_{datetime.now().isoformat()}.json"
        with open(self.log_filename, 'w') as f:
            json.dump(self.results, f, indent=4)
        print(f"[+] Results stored in {self.log_filename}")


# ======================================================================================
# Dask environment and framework
# ======================================================================================

class DaskEnv(IO4HPDAEnvironment):
    def __init__(self, task, name, **kwargs):
        super().__init__(task, name)
        self.local = kwargs['local']
        self.nodes = kwargs['nodes']
        self.n_threads = 1
        self.cores = kwargs['cores']
        # self.local_memory_limit = f'{120//self.cores}GB'
        self.memory_limit = kwargs['memory_limit']
        self.dask_cluster = None
        self.local_directory = kwargs['local_directory']

    def get_dask_cluster(self):
        if self.local:
            return LocalCluster(
                n_workers=self.cores,
                memory_limit=self.memory_limit,
                threads_per_worker=1,
                local_directory=self.local_directory,
            )
        else:
            return LSFCluster(
                queue='p_short',
                project='0603',
                cores=self.cores,  # BSUB -n
                memory=self.memory_limit,  # BSUB -M (total memory per worker)
                use_stdin=True,
                n_workers=1,
                shared_temp_directory='/work/cmcc/gt31923/dask/shared',
                log_directory='/users_home/cmcc/gt31923/benchmark_zarr/logs',
                walltime='02:00',
                processes=self.cores,  # Dask number of process per Worker
                job_extra_directives=["-x"]  # BSUB extras flag
            )

    def setup(self, **config):
        # config override from config file if set
        if config != {}:
            self.cores = config['cores']
            self.nodes = config['nodes']
            self.memory_limit = config['memory_limit']
            self.local = config['local']
        self.dask_cluster = self.get_dask_cluster()
        _dask_client = Client(self.dask_cluster)
        _nanny = Nanny(_dask_client.cluster.scheduler.address)
        self.dask_cluster.scale(self.nodes * self.cores)
        _dask_client.wait_for_workers(self.nodes * self.cores)

    def teardown(self):
        self.dask_cluster.close()


class ESiWACEFramework(IO4HPDAFramework):
    def __init__(self, tasks: list[IO4HPDAEnvironment], name='ESiWACEFramework'):
        super().__init__(tasks, name)

    def json_to_performance_csv(self, input_path, output_filename=None):
        with open(input_path, 'r') as f:
            data = json.load(f)

        # The destination can be declared in the configuration as [global_config.output].csv,
        # which setup_from_configuration merges into every entry and stores in the results.
        if output_filename is None:
            output_filename = "experiment/results.csv"
            if data:
                output_filename = data[0]['config'].get('output', {}).get('csv', output_filename)

        rows = []

        for entry in data:
            format = entry['config']['dataset'].get('format', 'N/A')

            times = [r['running_time_sec'] for r in entry['results']]
            avg_time = np.mean(times) if times else 0

            n_cores = entry['config']['environment']['kwargs']['cores']

            rows.append({
                "Format": format,
                "Chunk layout": entry['config']['dataset'].get('chunk_layout', 'N/A'),
                "Chunk Size": entry['config']['dataset'].get('chunk_size', 'N/A'),
                "Chunk Number": entry['config']['dataset'].get('chunk_number', 'N/A'),
                "cores": n_cores,
                "time": avg_time,
                "Operation": entry['config']['task'].get('name', 'N/A'),
                "Library": entry['config']['environment'].get('name', 'N/A')
            })

        df = pd.DataFrame(rows)

        pivot_df = df.pivot_table(
            index=["Format", "Chunk layout", "Chunk Size", "Chunk Number", "Operation", "Library"],
            columns="cores",
            values="time",
            aggfunc='first'
        ).reset_index()

        target_cores = [1, 2, 4, 8, 16, 32, 64]
        for c in target_cores:
            if c not in pivot_df.columns:
                pivot_df[c] = ""

        final_columns = ["Format", "Chunk layout", "Chunk Size", "Chunk Number", "Operation", "Library"] + target_cores
        pivot_df = pivot_df[final_columns]

        output_dir = os.path.dirname(output_filename)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)
        pivot_df.to_csv(output_filename, index=False, sep=';')
        print(f"[+] Dataframe generated and saved at: {output_filename}")
        return pivot_df

    def _log_to_file(self):
        super()._log_to_file()
        self.json_to_performance_csv(self.log_filename)


# ======================================================================================
# Grid construction and conservative regridding
# ======================================================================================
# Builds a CDO-style lonlat grid (a lat/lon range plus an 'rNNNxMMM' point count) and
# wraps xESMF for the conservative regrid. `xesmf` is imported lazily, only inside
# `conservative_regrid`, so this script never requires xesmf unless regrid = true.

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


# ======================================================================================
# FDO data loader
# ======================================================================================
# Resolves a PID into a DTR-validated STAC catalog, queries it for CMIP6 assets and
# hands them to xarray either as local downloads (access='download') or as remote
# hrefs read through netcdf-c byte-range access (access='remote'). `variable` accepts
# either a single facet (one query, one dataset) or a list (one query per variable,
# merged into a single dataset): the FDO library caps every STAC search at one item,
# so a workflow that needs several variables from the same collection has no way to
# get them in a single query.
#
# Requires the FDO library: https://github.com/kulueke-dkrz/fdo-application

CEDA_HANDLE = "21.T14995/bc915619-6220-4c01-aa64-0047c1026bae"

# Configuration kwarg -> CEDA STAC property.
_FACETS = {
    "variable": "cmip6:variable_id",
    "experiment": "cmip6:experiment_id",
    "institution": "cmip6:institution_id",
    "frequency": "cmip6:frequency",
    "model": "cmip6:source_id",
    "variant_label": "cmip6:variant_label",
    "table_id": "cmip6:table_id",
}

_ACCESS_MODES = ('download', 'remote')


class FDODiscoveryError(RuntimeError):
    """Raised when FDO cannot resolve the handle or a query yields no asset."""


def build_cmip6_query(collection, filetype, **facets):
    """Build a STAC query out of CMIP6 facets, skipping the ones left unset."""
    properties = {stac: {"eq": facets[key]} for key, stac in _FACETS.items() if facets.get(key)}
    return {"collection": collection, "filetype": filetype, "query": properties}


def _as_list(value):
    """A facet may be a scalar or a TOML array; normalise to a list."""
    if value is None:
        return []
    return list(value) if isinstance(value, (list, tuple)) else [value]


class DaskFDODataLoader(IO4HPDADataLoader):

    def __init__(self, name, **kwargs):
        super().__init__(name=name)
        handle = kwargs.get('catalog') or kwargs.get('handle') or CEDA_HANDLE
        self.handle = handle[len('catalog:'):] if handle.startswith('catalog:') else handle
        self.collection = kwargs.get('collection', 'cmip6')
        self.filetype = kwargs.get('filetype', 'nc')
        self.engine = kwargs.get('engine', 'netcdf4')
        self.access = kwargs.get('access', 'download')
        if self.access not in _ACCESS_MODES:
            raise ValueError(
                f"Unknown access mode '{self.access}'; expected one of {_ACCESS_MODES}"
            )
        self.download_path = kwargs.get('download_path', 'experiment/fdo')
        self.max_items = int(kwargs.get('max_items', 0))
        self.combine = kwargs.get('combine', 'by_coords')
        self.concat_dim = kwargs.get('concat_dim', 'time')
        # join='exact' on the cross-variable merge makes a time-axis mismatch between
        # variables raise inside prepare_data(), right after discovery, before the timer.
        self.merge_join = kwargs.get('merge_join', 'exact')
        self.chunks = kwargs.get('chunks', {})
        self.verbose = bool(kwargs.get('verbose', True))

        raw_query = kwargs.get('query')
        if isinstance(raw_query, str):
            raw_query = json.loads(raw_query)
        if raw_query:
            # A verbatim query is taken as-is: one search, exactly as before.
            self.queries = [('query', raw_query)]
        else:
            facets = {key: kwargs.get(key) for key in _FACETS}
            variables = _as_list(kwargs.get('variable')) or [None]
            self.queries = [
                (variable or 'query',
                 build_cmip6_query(self.collection, self.filetype,
                                    **{**facets, 'variable': variable}))
                for variable in variables
            ]

        self.catalog_url = None
        self.targets = []
        self.targets_by_variable = {}

    def load(self):
        print(f"[*] Discovering data through FDO (handle {self.handle}, access '{self.access}')...")
        started = time.perf_counter()
        self.targets_by_variable = self._discover()
        self.targets = [target for group in self.targets_by_variable.values() for target in group]
        print(f"[+] Done. {len(self.targets)} file(s) in {time.perf_counter() - started:.1f}s")

        print(f"[*] Loading data with engine '{self.engine}'...")
        # One open_mfdataset per variable, then an explicit merge -- not a single
        # open_mfdataset over the flat list, which would have to both concatenate
        # along time and merge across variables in one pass.
        datasets = [self._open(group) for group in self.targets_by_variable.values()]
        if len(datasets) == 1:
            self.data = datasets[0]
        else:
            self.data = xr.merge(datasets, compat='override', join=self.merge_join,
                                  combine_attrs='override')
        print('[+] Done.')

    def _open(self, targets):
        open_kwargs = {
            'engine': self.engine,
            'chunks': self.chunks,
            'combine': self.combine,
            'data_vars': 'minimal',
            'coords': 'minimal',
            'compat': 'override',
            'join': 'exact',
            'parallel': False,
        }
        if self.combine == 'nested':
            open_kwargs['concat_dim'] = self.concat_dim
        return xr.open_mfdataset(targets, **open_kwargs)

    def _discover(self):
        self._check_filetype()
        for _, query in self.queries:
            self._check_query(query)

        fdo, collections = self._open_fdo()
        return {label: self._discover_one(fdo, query, collections) for label, query in self.queries}

    def _open_fdo(self):
        # Imported lazily so that a missing FDO library only fails here, with a clear
        # message, and not when the script is merely imported.
        try:
            import FDO
        except ImportError as exc:
            raise FDODiscoveryError(
                "The FDO library is not importable. Install it from "
                "https://github.com/kulueke-dkrz/fdo-application (module name 'FDO')."
            ) from exc

        try:
            fdo = FDO.FDO(self.handle)
        except Exception as exc:
            raise FDODiscoveryError(
                f"FDO could not resolve handle '{self.handle}' "
                f"({type(exc).__name__}: {exc}). Check the handle and that hdl.handle.net "
                "and typeapi.lab.pidconsortium.net are reachable."
            ) from exc

        fdo.showinfo()
        self.catalog_url = fdo.data
        collections = self._probe(fdo)

        if self.handle != CEDA_HANDLE:
            print(f"[!] Filtered queries are only accepted for handle {CEDA_HANDLE}: "
                  f"handle '{self.handle}' returns an empty list for any non-empty query.")

        return fdo, collections

    def _discover_one(self, fdo, query, collections):
        if self.access == 'remote':
            found = self._sorted(fdo.showcollectiondata(query))
            if not found:
                raise FDODiscoveryError(self._no_asset_message(collections, query))
            return [self._as_remote_target(href) for href in found]

        os.makedirs(self.download_path, exist_ok=True)
        try:
            downloaded = fdo.getcollectiondata(query, Path(self.download_path), self.verbose)
        except OSError as exc:
            raise FDODiscoveryError(
                f"Downloading into '{self.download_path}' failed ({exc}). Check free space, "
                "network egress and the http_proxy/https_proxy variables."
            ) from exc
        found = self._sorted(str(path) for path in downloaded)
        if not found:
            raise FDODiscoveryError(self._no_asset_message(collections, query))
        return found

    @staticmethod
    def _probe(fdo):
        """Return the catalog collections, failing early when the catalog is unusable."""
        try:
            return fdo.showcollectiondata({})
        except AttributeError as exc:
            raise FDODiscoveryError(
                "FDO resolved the handle but exposes no usable STAC catalog. Either the FDO "
                "profile is not supported, the DTR validation failed, or the catalog is "
                "unreachable."
            ) from exc

    def _check_query(self, query):
        missing = [key for key in ('collection', 'filetype', 'query') if not query.get(key)]
        if missing:
            raise FDODiscoveryError(
                f"Incomplete FDO query, missing or empty: {', '.join(missing)}. Set collection, "
                "filetype and at least one CMIP6 facet in the configuration."
            )

    def _check_filetype(self):
        if self.filetype.lower() != 'zarr':
            return
        if self.access == 'download':
            raise NotImplementedError(
                "FDO downloads assets one file at a time and cannot materialise a .zarr store, "
                "which is a directory. Use filetype='nc' or stage the store manually."
            )
        raise NotImplementedError(
            "Reading a remote .zarr store needs an fsspec HTTP store (install aiohttp) or "
            "obstore, neither of which is a dependency of this example."
        )

    def _sorted(self, items):
        """Sort (CMIP6 file names are chronological) for reproducibility, then truncate."""
        found = sorted(items)
        if 0 < self.max_items < len(found):
            found = found[:self.max_items]
        return found

    @staticmethod
    def _as_remote_target(href):
        """netcdf-c reads remote files through libcurl byte ranges with '#mode=bytes'."""
        if href.startswith(('http://', 'https://')) and '#mode=' not in href:
            return f"{href}#mode=bytes"
        return href

    def _no_asset_message(self, collections, query):
        listed = '\n    '.join(str(entry) for entry in collections) or '<none>'
        return (
            f"FDO returned no asset for handle '{self.handle}'.\n"
            f"  catalog: {self.catalog_url}\n"
            f"  query  : {json.dumps(query)}\n"
            f"  collections in this catalog:\n    {listed}\n"
            "Likely causes:\n"
            f"  1. the handle is not '{CEDA_HANDLE}', the only one accepting filtered queries;\n"
            f"  2. collection '{self.collection}' does not exist in this catalog (see above);\n"
            "  3. the CMIP6 facets match no item (check spelling and case);\n"
            f"  4. the matching item exposes no '{self.filetype}' asset."
        )


# ======================================================================================
# Vorticity task
# ======================================================================================

# IO4HPDAFramework._get_task_from_config passes task kwargs and environment kwargs from
# the same dict, so a VorticityTask kwarg with one of these names would silently
# override the matching DaskEnv kwarg instead of raising.
_ENV_KWARGS = {'cores', 'local', 'nodes', 'memory_limit', 'local_directory'}


class VorticityTask(IO4HPDATask):
    """Relative vorticity from surface wind components.

    Reads a pressure field and the two wind components from `self.dataloader.data`,
    subsets a lat/lon box, divides each wind component by a WGS84 metric factor
    derived from latitude, differentiates along lat/lon, and writes a NetCDF with the
    pressure field (renamed) and the vorticity.

    Source-agnostic by design: it works with any dataloader whose `.data` exposes the
    three variables; here it is fed by DaskFDODataLoader configured with
    variable = [pressure, u, v].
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
        # raises "zip() argument 2 is longer than argument 1". Data with a datetime64
        # time axis and no time_bnds never hits this. These bounds are never needed
        # again after grid_with_bounds above.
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


# ======================================================================================
# Entry point
# ======================================================================================

if __name__ == '__main__':
    configs = sys.argv[1] if len(sys.argv) > 1 else './vorticity_fdo.toml'

    framework = ESiWACEFramework(name='ESiWACE3-Vorticity', tasks=[])
    framework.setup_from_configuration(configs)
    framework.run_task(iterations=1)
