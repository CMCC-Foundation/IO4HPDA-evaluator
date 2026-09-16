"""Dask/xarray data loader fed by an FDO (FAIR Digital Object).

Resolves a PID into a DTR-validated STAC catalog, queries it for CMIP6 assets and
hands them to xarray either as local downloads (access='download') or as remote
hrefs read through netcdf-c byte-range access (access='remote'). `variable` accepts
either a single facet (one query, one dataset -- the original behaviour, unchanged)
or a list (one query per variable, merged into a single dataset): the FDO library
caps every STAC search at one item, so a workflow that needs several variables from
the same collection has no way to get them in a single query.

Requires the FDO library: https://github.com/kulueke-dkrz/fdo-application
"""

import json
import os
import time
from pathlib import Path

import xarray as xr

from IO4HPDA import IO4HPDADataLoader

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
        # Imported lazily: this package is also imported by the non-FDO Dask example,
        # which must keep working where the FDO library is not installed.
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
