"""Tropical nights, temporal and spatial resampling on the stores written by LossyCompressionTask
(lossless or SZ3).

TropicalTaskFDO and the resampling tasks of the local extension read the variable as it is. An
SZ3 store holds the plain SZ3 approximation under the variable name and the safeguards
correction under '<variable>_sg'; the tasks here can read the correction and apply it.
"""

import importlib.util

from ..fdo.tasks import TropicalTaskFDO
from ..local.tasks import SpatialResamplingTask, TemporalResamplingTask


def _import_hdf5plugin():
    import hdf5plugin  # noqa: F401  registers the SZ3 HDF5 filter in the calling process
    return True


class TropicalTaskCompressed(TropicalTaskFDO):
    """TropicalTaskFDO on lossless or SZ3 stores, optionally with the safeguards applied.

    safeguarded = true  reads `ds.safeguarded[variable]` instead of `ds[variable]`: SZ3 decode,
                        read of '<variable>_sg' and application of the correction. Requires
                        `threads`: the worker processes cannot unpickle the Safeguards object.
    correction = path   the ancillary file with '<variable>_sg' that LossyCompressionTask writes
                        next to the SZ3 file ('<variable>_sz3_sg.nc' or '.zarr'), merged into the
                        dataset before the timed run with the engine of the loader. Requires
                        safeguarded = true. Without `correction`, '<variable>_sg' must already be
                        in the dataset.
    threads = N         runs on a thread scheduler with N threads. Needed for Zarr SZ3 stores: the
                        Sz3 codec cannot be pickled to the worker processes. On NetCDF, HDF5 reads
                        are serialized by a lock, so the threads read like one core.
    threads = 0         uses the cluster of the environment (worker processes).
    """

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name, dataloader, **kwargs)
        self.safeguarded = bool(kwargs.get('safeguarded', False))
        self.threads = int(kwargs.get('threads', 0))
        self.correction = kwargs.get('correction')

        if self.correction and not self.safeguarded:
            raise ValueError("'correction' is the ancillary file of the safeguards: it needs safeguarded = true.")
        if self.safeguarded:
            if importlib.util.find_spec('xarray_safeguards') is None:
                raise ImportError(
                    "safeguarded = true needs xarray_safeguards: install the optional "
                    "'lossy_compression' extra (pip install -e \"IO4HPDA[lossy_compression]\")."
                )
            if not self.threads:
                raise ValueError(
                    "safeguarded = true needs threads = N: the worker processes cannot "
                    "unpickle the Safeguards object that applies the correction."
                )

    def prepare_data(self):
        super().prepare_data()
        if not self.correction:
            return
        import xarray as xr

        # Same engine as the SZ3 file, and the storage chunks of both files, which
        # xarray-safeguards requires to be equal.
        ancillary = xr.open_dataset(self.correction, engine=self.dataloader.engine, chunks={})
        self.dataloader.data = xr.merge([self.dataloader.data, ancillary], join='exact', compat='override')

    def run(self):
        import dask

        if importlib.util.find_spec('hdf5plugin') is not None:
            import hdf5plugin  # noqa: F401  needed to read the SZ3 NetCDF files in this process

        data = self.dataloader.data
        if self.safeguarded:
            import xarray_safeguards  # noqa: F401  registers the .safeguarded accessor
            # drop_encoding: the Sz3 codec object that xarray keeps in the encoding of a Zarr
            # store cannot be deep-copied, which the accessor does.
            self.dataloader.data = data.drop_encoding().safeguarded
        try:
            if self.threads:
                with dask.config.set(scheduler='threads', num_workers=self.threads):
                    super().run()
            else:
                self._register_filters_on_workers()
                super().run()
        finally:
            self.dataloader.data = data

    @staticmethod
    def _register_filters_on_workers():
        """The worker processes read the SZ3 NetCDF files too, and need the filter registered."""
        if importlib.util.find_spec('hdf5plugin') is None:
            return
        from distributed import get_client
        try:
            get_client().run(_import_hdf5plugin)
        except ValueError:  # no Client running, so there are no workers to prepare
            pass


class _CompressedStoreMixin:
    """Reads a lossless or SZ3 store written by LossyCompressionTask, optionally with the safeguards.

    Goes before the task class in the bases; the task then runs on `dataloader.data`. Same kwargs
    and behaviour as TropicalTaskCompressed:

    safeguarded = true  runs the task on `ds.safeguarded`: SZ3 decode, read of '<variable>_sg'
                        and application of the correction. Requires `threads`: the worker
                        processes cannot unpickle the Safeguards object.
    correction = path   the ancillary file with '<variable>_sg' that LossyCompressionTask writes
                        next to the SZ3 file ('<variable>_sz3_sg.nc' or '.zarr'), merged into the
                        dataset before the timed run with the engine of the loader. Requires
                        safeguarded = true. Without `correction`, '<variable>_sg' must already be
                        in the dataset.
    threads = N         runs on a thread scheduler with N threads. Needed for Zarr SZ3 stores: the
                        Sz3 codec cannot be pickled to the worker processes. On NetCDF, HDF5 reads
                        are serialized by a lock, so the threads read like one core.
    threads = 0         uses the cluster of the environment (worker processes).

    Not an IO4HPDATask, so it is not registered on its own: only the classes that combine it with
    a task are.
    """

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name, dataloader, **kwargs)
        self.safeguarded = bool(kwargs.get('safeguarded', False))
        self.threads = int(kwargs.get('threads', 0))
        self.correction = kwargs.get('correction')

        if self.correction and not self.safeguarded:
            raise ValueError("'correction' is the ancillary file of the safeguards: it needs safeguarded = true.")
        if self.safeguarded:
            if importlib.util.find_spec('xarray_safeguards') is None:
                raise ImportError(
                    "safeguarded = true needs xarray_safeguards: install the optional "
                    "'lossy_compression' extra (pip install -e \"IO4HPDA[lossy_compression]\")."
                )
            if not self.threads:
                raise ValueError(
                    "safeguarded = true needs threads = N: the worker processes cannot "
                    "unpickle the Safeguards object that applies the correction."
                )

    def prepare_data(self):
        super().prepare_data()
        if not self.correction:
            return
        import xarray as xr

        # Same engine as the SZ3 file, and the storage chunks of both files, which
        # xarray-safeguards requires to be equal.
        ancillary = xr.open_dataset(self.correction, engine=self.dataloader.engine, chunks={})
        self.dataloader.data = xr.merge([self.dataloader.data, ancillary], join='exact', compat='override')

    def run(self):
        import dask

        if importlib.util.find_spec('hdf5plugin') is not None:
            import hdf5plugin  # noqa: F401  needed to read the SZ3 NetCDF files in this process

        data = self.dataloader.data
        if self.safeguarded:
            import xarray_safeguards  # noqa: F401  registers the .safeguarded accessor
            # drop_encoding: the Sz3 codec object that xarray keeps in the encoding of a Zarr
            # store cannot be deep-copied, which the accessor does.
            self.dataloader.data = data.drop_encoding().safeguarded
        try:
            if self.threads:
                with dask.config.set(scheduler='threads', num_workers=self.threads):
                    super().run()
            else:
                TropicalTaskCompressed._register_filters_on_workers()
                super().run()
        finally:
            self.dataloader.data = data


class TemporalResamplingTaskCompressed(_CompressedStoreMixin, TemporalResamplingTask):
    """TemporalResamplingTask on lossless or SZ3 stores, optionally with the safeguards applied."""


class SpatialResamplingTaskCompressed(_CompressedStoreMixin, SpatialResamplingTask):
    """SpatialResamplingTask on lossless or SZ3 stores, optionally with the safeguards applied."""
