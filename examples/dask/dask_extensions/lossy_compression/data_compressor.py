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


def _parse_chunk_layout(value):
    """'146, 192, 288' -> (146, 192, 288): the `chunk_layout` of the dataset section."""
    if not value:
        raise ValueError(
            "LossyCompressionTask needs the 'chunk_layout' of the dataset section (for instance "
            "chunk_layout = \"146, 192, 288\") on a DaskDataLoader: it is the chunking that the "
            "data is rechunked to and written with."
        )
    try:
        layout = tuple(int(part) for part in str(value).split(','))
    except ValueError:
        raise ValueError(
            f"'chunk_layout' must be comma-separated integers, for instance \"146, 192, 288\"; got {value!r}"
        ) from None
    if min(layout) < 1:
        raise ValueError(f"'chunk_layout' must be positive, got {value!r}")
    return layout


class LossyCompressionTask(IO4HPDATask):
    """Compress a variable with SZ3 and compare it with the original data.

    The data is read from `self.dataloader.data` (a DaskDataLoader on a NetCDF file or a Zarr
    store) and streamed: it is never loaded in memory as a whole. It is rechunked to the
    `chunk_layout` of the dataset section, in the syntax of configs.toml (for instance
    "146, 192, 288", over the dimensions of the variable with time first), and for each of
    `formats` (NetCDF and Zarr v2):

      1. writes the data losslessly (reference, unless write_lossless = false) and with SZ3;
      2. reads the SZ3 file back and computes the safeguards correction against the original:
         every value keeps its first `decimals` decimal digits (the value rounded to that
         many decimals is identical to the original, whatever comes after is discarded) and,
         with sign_safeguard = true, stays on the same side of `threshold`, which the rounding
         alone does not guarantee (with 20 degC this is what keeps a tropical-nights count
         unchanged: the count itself is not computed here, see TropicalTaskCompressed);
      3. writes the correction to an ancillary file next to the SZ3 file
         (`<variable>_sz3_sg`), so that the size on disk of the SZ3 stream and the size of
         the correction can be told apart, and reads the two files back through `.safeguarded`;
      4. prints the sizes (reference, SZ3 file, correction file), how many values keep their
         rounded value, and the errors.

    Every dimension of the window must be a multiple of its chunk: Zarr pads partial edge
    chunks with NaN, which SZ3 rejects. The computations run on a thread scheduler in this
    process (`threads` of them), not on the worker processes of the environment.
    """

    def __init__(self, name, dataloader, **kwargs):
        super().__init__(name, dataloader)
        self.variable = kwargs.get('variable', 'tasmin')
        # degC; the sign safeguard keeps every value on the side of it it started on
        self.threshold = float(kwargs.get('threshold', 20.0))
        # Only meaningful when a threshold on the values is what the result depends on
        # (tropical nights); a mean, as in the resampling tasks, does not need it.
        self.sign_safeguard = bool(kwargs.get('sign_safeguard', True))
        # 'start:end' (inclusive), or '' for the whole time axis
        self.time_window = kwargs.get('time_window', '2015-01-01:2015-12-31')
        if 'time_chunk' in kwargs:
            raise ValueError(
                "'time_chunk' has been replaced by the 'chunk_layout' of the dataset section: "
                "its first value is the chunk along time."
            )
        # Fail here, at configuration-load time, instead of after the data has been read.
        self.chunk_layout = _parse_chunk_layout(getattr(dataloader, 'chunk_layout', None))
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
        # The lossless copy is the reference of the sizes; when the input itself is the reference
        # it only costs time and disk, and the raw size of the data is used instead.
        self.write_lossless = bool(kwargs.get('write_lossless', True))
        formats = kwargs.get('formats', list(_FORMATS))
        self.formats = [formats] if isinstance(formats, str) else list(formats)
        unknown = [label for label in self.formats if label not in _FORMATS]
        if unknown or not self.formats:
            raise ValueError(f"'formats' must be a non-empty list of {list(_FORMATS)}, got {formats!r}")
        # Number of threads of the scheduler; 0 is the dask default, i.e. every core of the node.
        self.threads = int(kwargs.get('threads', 0))
        if self.threads < 0:
            raise ValueError(f"'threads' must be >= 0, got {self.threads}")

        # Fail here, at configuration-load time, instead of after the data has been read.
        missing = [module for module in _REQUIRED_MODULES if importlib.util.find_spec(module) is None]
        if missing:
            raise ImportError(
                f"LossyCompressionTask needs {missing}: install the optional 'lossy_compression' "
                "extra (pip install -e \"IO4HPDA[lossy_compression]\")."
            )

    def run(self):
        import dask

        original, chunks, threshold = self._load_window()
        chunk_mib = np.prod(chunks) * original.dtype.itemsize / 2 ** 20
        n_chunks = int(np.prod([size // chunk for size, chunk in zip(original.shape, chunks)]))
        print(f"[i] {self.variable} {dict(zip(original.dims, original.shape))}: chunks {chunks}, "
              f"{chunk_mib:.1f} MiB each, {n_chunks} chunks")

        # The SZ3 codec objects cannot be pickled and the HDF5 file handles must stay in this
        # process, so these steps cannot run on the distributed workers (DaskEnv has made its
        # Client the default scheduler).
        scheduler = {'scheduler': 'threads'}
        if self.threads:
            scheduler['num_workers'] = self.threads
        with dask.config.set(**scheduler):
            for label in self.formats:
                self._compress(label, _FORMATS[label], original, chunks, threshold)

    def _load_window(self):
        ds = self.dataloader.data
        if self.variable not in ds.data_vars:
            raise KeyError(
                f"Variable '{self.variable}' is not in the dataset "
                f"(found: {sorted(ds.data_vars)}); check the 'variable' of the task."
            )
        window = ds[self.variable]
        if self.time_window:
            start, end = self.time_window.split(':')
            window = window.sel(time=slice(start, end))
        window = window.transpose('time', *(dim for dim in window.dims if dim != 'time'))
        chunks = self._chunks_for(window)

        # Lazy: read from the source and rechunked as the files are written.
        original = window.reset_coords(drop=True).drop_encoding().chunk(dict(zip(window.dims, chunks)))
        # A reduction on the cluster of the environment, the one pass that is not a stream to a file.
        if bool(original.isnull().any()):
            raise ValueError(f"'{self.variable}' has missing values in the window; SZ3 rejects them.")

        threshold = None
        if self.sign_safeguard:
            units = str(original.attrs.get('units', 'K'))
            threshold = self.threshold + 273.15 if units in ('K', 'kelvin') else self.threshold
            # Same dtype as the data: the sign safeguard refuses an offset that float32 cannot
            # represent exactly.
            threshold = original.dtype.type(threshold)
        return original, chunks, threshold

    def _chunks_for(self, window):
        """The chunk of every dimension of `window` (time first), from `chunk_layout`."""
        sizes = tuple(window.sizes[dim] for dim in window.dims)
        layout = self.chunk_layout
        if len(layout) == len(sizes):
            chunks = layout
        else:
            # A dimension of size 1 (plev) is not part of the layout, and has chunk 1.
            varying = [i for i, size in enumerate(sizes) if size > 1]
            if len(layout) != len(varying):
                raise ValueError(
                    f"chunk_layout {layout} has {len(layout)} values but '{self.variable}' has the "
                    f"dimensions {dict(zip(window.dims, sizes))}: give one value per dimension "
                    "(time first), or one per dimension of size > 1."
                )
            chunks = [1] * len(sizes)
            for i, chunk in zip(varying, layout):
                chunks[i] = chunk
            chunks = tuple(chunks)

        for dim, size, chunk in zip(window.dims, sizes, chunks):
            if size == 0:
                raise ValueError(f"time_window '{self.time_window}' selects no data.")
            if size % chunk:
                raise ValueError(
                    f"'{dim}' has {size} values, not a multiple of its chunk {chunk} (chunk_layout "
                    f"{layout}): Zarr pads partial edge chunks with NaN, which SZ3 rejects. Change the "
                    "chunk, or the time_window for time."
                )
        return chunks

    def _compress(self, label, spec, original, chunks, threshold):
        from xarray_safeguards import produce_data_array_correction

        correction_name = f'{self.variable}_sg'
        lossless_encoding, sz3_encoding = spec['encodings'](self.eb, chunks)

        os.makedirs(self.output_dir, exist_ok=True)
        lossless_path = os.path.join(self.output_dir, f"{self.variable}_lossless{spec['suffix']}")
        sz3_path = os.path.join(self.output_dir, f"{self.variable}_sz3{spec['suffix']}")
        sg_path = os.path.join(self.output_dir, f"{self.variable}_sz3_sg{spec['suffix']}")
        if self.write_lossless:
            spec['write'](original.to_dataset(), lossless_path, {self.variable: lossless_encoding})
        spec['write'](original.to_dataset(), sz3_path, {self.variable: sz3_encoding})

        safeguards = [
            # The value rounded to `decimals` digits must not change (eb=0 on the rounded value)...
            dict(kind='qoi_eb_pw', qoi=f'round_ties_even({10 ** self.decimals} * x)', type='abs', eb=0),
        ]
        if self.sign_safeguard:
            # ...and neither must the side of the threshold: the threshold sits in the middle of a
            # rounding bin, so values of the same bin can still fall on opposite sides of it.
            safeguards.append(dict(kind='sign', offset=float(threshold)))
        # The correction is computed on what the file decodes to (the file is read here, while
        # it is open) and streamed to its own file.
        with spec['open'](sz3_path) as stored:
            approximation = stored[self.variable]
            correction = produce_data_array_correction(
                original.chunk(approximation.chunksizes), approximation, safeguards=safeguards,
            )
            spec['write'](correction.to_dataset(), sg_path, {correction_name: lossless_encoding})

        # The accessor wants the variable and its correction in one dataset.
        with spec['open'](sz3_path) as stored, spec['open'](sg_path) as ancillary:
            merged = xr.merge([stored, ancillary], join='exact', compat='override')
            self._report(label, original, stored[self.variable], merged.safeguarded[self.variable],
                         ancillary[correction_name], *self._reference(original, lossless_path),
                         _size(sz3_path), _size(sg_path))

    def _reference(self, original, lossless_path):
        """(label, size in bytes) of what the compressed files are compared with."""
        if self.write_lossless:
            return 'lossless', _size(lossless_path)
        return 'raw', original.nbytes

    def _report(self, label, original, approximation, corrected, correction,
                reference, reference_size, sz3_size, sg_size):
        import dask
        import dask.array as da

        x, approx, fixed = original.data, approximation.data, corrected.data
        # Same float32 formula as the QoI of the safeguard.
        scale = x.dtype.type(10 ** self.decimals)
        rounded = da.rint(scale * x)
        # One pass over the data for all the metrics.
        kept_sz3, kept_fixed, max_sz3, max_fixed, mse_sz3, corrected_share = dask.compute(
            da.mean(rounded == da.rint(scale * approx)),
            da.mean(rounded == da.rint(scale * fixed)),
            da.abs(x - approx).max(),
            da.abs(x - fixed).max(),
            da.mean(da.square((x - approx).astype('float64'))),
            da.mean(correction.data != 0),
        )
        total_size = sz3_size + sg_size
        print(f"[i] {label}: {reference} {reference_size / 1e6:.2f} MB; SZ3 file {sz3_size / 1e6:.2f} MB "
              f"({reference_size / sz3_size:.2f}x smaller); correction file {sg_size / 1e6:.2f} MB; "
              f"together {total_size / 1e6:.2f} MB ({reference_size / total_size:.2f}x smaller, "
              f"{100 * sg_size / total_size:.0f}% of it is the correction)")
        print(f"[i] {label}: same value at {self.decimals} decimals: SZ3 {100 * kept_sz3:.2f}%, "
              f"safeguarded {100 * kept_fixed:.2f}%; {100 * corrected_share:.3f}% of the "
              f"points corrected")
        print(f"[i] {label}: max error SZ3 {max_sz3:.4f}, "
              f"safeguarded {max_fixed:.4f}; RMSE SZ3 {np.sqrt(mse_sz3):.4f}")
