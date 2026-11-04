"""Lossy compression of CMIP6 tasmin with SZ3, made safe by xarray-safeguards.

xarray-safeguards ships no compressor: it takes the original data plus an approximation
and produces a correction (an unsigned integer variable named '<variable>_sg') that makes
the approximation uphold the declared safeguards. Here the approximation is whatever SZ3
decodes to from the file: the codec lives in the file, the correction is stored next to it.

    NetCDF   h5netcdf + the SZ3 HDF5 filter of hdf5plugin (readers need the plugin)
    Zarr v2  numcodecs-wasm-sz3 as the array compressor (Python readers only)

The two files use different SZ3 builds, so they decode to different values: each file gets
its own correction, computed on the values read back from that file.

Requires the optional 'lossy_compression' extra.
"""

import importlib.util
import os

import numpy as np
import xarray as xr

from IO4HPDA import IO4HPDATask

_REQUIRED_MODULES = ('xarray_safeguards', 'numcodecs_wasm_sz3', 'hdf5plugin', 'h5py')


def _netcdf_encodings(eb, chunks):
    """(lossless, SZ3) encodings of one variable for engine='h5netcdf'."""
    import hdf5plugin
    lossless = {'compression': 'gzip', 'compression_opts': 4, 'shuffle': True, 'chunksizes': chunks}
    return lossless, {**hdf5plugin.SZ3(absolute=eb), 'chunksizes': chunks}


def _write_netcdf(dataset, path, encoding):
    dataset.to_netcdf(path, mode='w', engine='h5netcdf', encoding=encoding)


def _open_netcdf(path):
    import hdf5plugin  # noqa: F401  registers the SZ3 filter, which is needed to read as well
    return xr.open_dataset(path, engine='h5netcdf', chunks={})


def _zarr_encodings(eb, chunks):
    """(lossless, SZ3) encodings of one variable for a Zarr v2 store."""
    import numcodecs
    from numcodecs_wasm_sz3 import Sz3
    blosc = numcodecs.Blosc(cname='zstd', clevel=3, shuffle=numcodecs.Blosc.BITSHUFFLE)
    lossless = {'compressors': [blosc], 'filters': None, 'chunks': chunks}
    return lossless, {'compressors': [Sz3(eb_mode='abs', eb_abs=eb)], 'filters': None, 'chunks': chunks}


def _write_zarr(dataset, path, encoding):
    dataset.to_zarr(path, mode='w', zarr_format=2, encoding=encoding)


def _open_zarr(path):
    # drop_encoding: the Sz3 codec object that xarray keeps in the encoding cannot be
    # deep-copied, which the .safeguarded accessor of xarray-safeguards does.
    return xr.open_dataset(path, engine='zarr', chunks={}).drop_encoding()


_FORMATS = {
    'NetCDF': {'suffix': '.nc', 'encodings': _netcdf_encodings, 'write': _write_netcdf, 'open': _open_netcdf},
    'Zarr v2': {'suffix': '.zarr', 'encodings': _zarr_encodings, 'write': _write_zarr, 'open': _open_zarr},
}


def _size(path):
    if os.path.isfile(path):
        return os.path.getsize(path)
    return sum(os.path.getsize(os.path.join(root, name)) for root, _, names in os.walk(path) for name in names)


class LossyCompressionTask(IO4HPDATask):
    """Compress a time window of a variable with SZ3 and compare it with the lossless data.

    Reads the variable from `self.dataloader.data` (DaskFDODataLoader with the CMIP6
    tasmin query of fdo.toml) and, for NetCDF and for Zarr v2:

      1. writes the window losslessly (reference) and with SZ3;
      2. reads the SZ3 file back and computes the safeguards correction against the original:
         every value keeps its first `decimals` decimal digits (the value rounded to that
         many decimals is identical to the original, whatever comes after is discarded) and
         stays on the same side of `threshold`, which the rounding alone does not guarantee
         (with 20 degC this is what keeps a tropical-nights count unchanged: the count
         itself is not computed here, see TropicalTaskCompressed);
      3. writes the correction to an ancillary file next to the SZ3 file
         (`<variable>_sz3_sg`), so that the size on disk of the SZ3 stream and the size of
         the correction can be told apart, and checks that `.safeguarded` on the two files
         together reproduces the corrected values;
      4. prints the sizes (lossless, SZ3 file, correction file), how many values keep their
         rounded value, and the errors.
    """

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name, dataloader)
        self.variable = kwargs.get('variable', 'tasmin')
        # degC; the sign safeguard keeps every value on the side of it it started on
        self.threshold = float(kwargs.get('threshold', 20.0))
        self.time_window = kwargs.get('time_window', '2015-01-01:2015-12-31')
        # The window must be a multiple of the chunk: Zarr pads partial edge chunks with NaN,
        # which SZ3 rejects.
        self.time_chunk = int(kwargs.get('time_chunk', 73))
        self.decimals = int(kwargs.get('decimals', 2))
        if self.decimals < 0:
            raise ValueError(f"'decimals' must be >= 0, got {self.decimals}")
        # SZ3 absolute tolerance, independent of `decimals`: the rounded value is guaranteed by the
        # QoI safeguard, so eb only trades the size of the SZ3 stream against that of the correction.
        # Default: half a unit of the last kept digit. Measured on a synthetic field, a wider or a
        # narrower tolerance both give a larger SZ3 stream plus correction.
        self.eb = float(kwargs.get('eb', 0.5 * 10 ** -self.decimals))
        if self.eb <= 0:
            raise ValueError(f"'eb' must be > 0, got {self.eb}")
        self.output_dir = kwargs.get('output_dir', 'experiment/compression')

        # Fail here, at configuration-load time, instead of after the FDO download.
        missing = [module for module in _REQUIRED_MODULES if importlib.util.find_spec(module) is None]
        if missing:
            raise ImportError(
                f"LossyCompressionTask needs {missing}: install the optional 'lossy_compression' "
                "extra (pip install -e \"IO4HPDA[lossy_compression]\")."
            )

    def run(self):
        import dask

        original, threshold = self._load_window()
        # The SZ3 codec objects cannot be pickled and the HDF5 file handles must stay in this
        # process, so these steps cannot run on the distributed workers (DaskEnv has made its
        # Client the default scheduler).
        with dask.config.set(scheduler='threads'):
            for label, spec in _FORMATS.items():
                self._compress(label, spec, original, threshold)

    def _load_window(self):
        ds = self.dataloader.data
        if self.variable not in ds.data_vars:
            raise KeyError(
                f"Variable '{self.variable}' is not in the dataset "
                f"(found: {sorted(ds.data_vars)}); check the variable facet of the query."
            )
        start, end = self.time_window.split(':')
        window = ds[self.variable].sel(time=slice(start, end))
        n_steps = window.sizes['time']
        if n_steps == 0 or n_steps % self.time_chunk:
            raise ValueError(
                f"time_window '{self.time_window}' selects {n_steps} time steps: it must be a "
                f"positive multiple of time_chunk = {self.time_chunk}."
            )

        # Loaded once, on the cluster, because everything below runs in this process.
        original = window.transpose('time', 'lat', 'lon').compute()
        if bool(original.isnull().any()):
            raise ValueError(f"'{self.variable}' has missing values in the window; SZ3 rejects them.")

        units = str(original.attrs.get('units', 'K'))
        threshold = self.threshold + 273.15 if units in ('K', 'kelvin') else self.threshold
        # Same dtype as the data: the sign safeguard refuses an offset that float32 cannot
        # represent exactly.
        return original.reset_coords(drop=True).drop_encoding(), original.dtype.type(threshold)

    def _compress(self, label, spec, original, threshold):
        from xarray_safeguards import produce_data_array_correction

        correction_name = f'{self.variable}_sg'
        chunks = (self.time_chunk,) + original.shape[1:]
        lossless_encoding, sz3_encoding = spec['encodings'](self.eb, chunks)

        os.makedirs(self.output_dir, exist_ok=True)
        lossless_path = os.path.join(self.output_dir, f"{self.variable}_lossless{spec['suffix']}")
        sz3_path = os.path.join(self.output_dir, f"{self.variable}_sz3{spec['suffix']}")
        sg_path = os.path.join(self.output_dir, f"{self.variable}_sz3_sg{spec['suffix']}")
        spec['write'](original.to_dataset(), lossless_path, {self.variable: lossless_encoding})
        spec['write'](original.to_dataset(), sz3_path, {self.variable: sz3_encoding})

        safeguards = [
            # The value rounded to `decimals` digits must not change (eb=0 on the rounded value)...
            dict(kind='qoi_eb_pw', qoi=f'round_ties_even({10 ** self.decimals} * x)', type='abs', eb=0),
            # ...and neither must the side of the threshold: the threshold sits in the middle of a
            # rounding bin, so values of the same bin can still fall on opposite sides of it.
            dict(kind='sign', offset=float(threshold)),
        ]
        # The correction is computed on what the file decodes to (the file is read here, while
        # it is open) and written to its own file.
        with spec['open'](sz3_path) as stored:
            approximation = stored[self.variable]
            correction = produce_data_array_correction(
                original.chunk(approximation.chunksizes), approximation, safeguards=safeguards,
            ).compute()
        spec['write'](correction.to_dataset(), sg_path, {correction_name: lossless_encoding})

        # The accessor wants the variable and its correction in one dataset.
        with spec['open'](sz3_path) as stored, spec['open'](sg_path) as ancillary:
            approximation = stored[self.variable].compute()
            correction = ancillary[correction_name].compute()
            merged = xr.merge([stored, ancillary], join='exact', compat='override')
            corrected = merged.safeguarded[self.variable].compute()

        self._report(label, original, approximation, corrected, correction,
                     _size(lossless_path), _size(sz3_path), _size(sg_path))

    def _report(self, label, original, approximation, corrected, correction,
                lossless_size, sz3_size, sg_size):
        x, approx, fixed = original.values, approximation.values, corrected.values
        # Same float32 formula as the QoI of the safeguard.
        scale = x.dtype.type(10 ** self.decimals)
        kept_sz3 = np.mean(np.rint(scale * x) == np.rint(scale * approx))
        kept_fixed = np.mean(np.rint(scale * x) == np.rint(scale * fixed))
        total_size = sz3_size + sg_size
        print(f"[i] {label}: lossless {lossless_size / 1e6:.2f} MB; SZ3 file {sz3_size / 1e6:.2f} MB "
              f"({lossless_size / sz3_size:.2f}x smaller); correction file {sg_size / 1e6:.2f} MB; "
              f"together {total_size / 1e6:.2f} MB ({lossless_size / total_size:.2f}x smaller, "
              f"{100 * sg_size / total_size:.0f}% of it is the correction)")
        print(f"[i] {label}: same value at {self.decimals} decimals: SZ3 {100 * kept_sz3:.2f}%, "
              f"safeguarded {100 * kept_fixed:.2f}%; {100 * np.mean(correction.values != 0):.3f}% of the "
              f"points corrected")
        print(f"[i] {label}: max error SZ3 {np.abs(x - approx).max():.4f}, "
              f"safeguarded {np.abs(x - fixed).max():.4f}; RMSE SZ3 {np.sqrt(np.mean((x - approx) ** 2)):.4f}")
