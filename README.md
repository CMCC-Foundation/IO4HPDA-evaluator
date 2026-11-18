# IO4HPDA

IO4HPDA is a small Python framework to benchmark I/O-heavy analysis workflows on climate data.

You describe a benchmark in a TOML file. IO4HPDA builds the pieces, runs the task a few times, measures the time of each run, and saves the results in a JSON file.

## Installation

You need [uv](https://docs.astral.sh/uv/) and Python 3.9 or newer.

```bash
git clone git@github.com:CMCC-Foundation/IO4HPDA-evaluator.git
cd IO4HPDA-evaluator
uv venv --python 3.12
source .venv/bin/activate

uv pip install -e IO4HPDA            # core only
uv pip install -e "IO4HPDA[dask]"    # core + Dask/Xarray stack
```

Extras can be combined: `uv pip install -e "IO4HPDA[dask,fdo]"`.

## Optional extras

The core has no dependencies. Install only the extras you need.

| Extra | What it installs | What it is for |
|---|---|---|
| `dask` | dask, distributed, xarray, zarr, netCDF4, h5netcdf, h5py, dask_jobqueue | Run the Xarray/Dask workloads. Read and write NetCDF and Zarr. Start a local Dask cluster, or one on an LSF batch system. |
| `ophidia` | pyophidia | Python client for the Ophidia workloads. The Ophidia server is not included: you need one to connect to. |
| `fdo` | requests, pystac-client | Dependencies of the FDO client, used to find and open data through FAIR Digital Objects and STAC catalogues. The `FDO` client itself is not on PyPI: get it from [fdo-application](https://github.com/kulueke-dkrz/fdo-application). |
| `lossy_compression` | xarray-safeguards, numcodecs-wasm-sz3, hdf5plugin | Lossy compression with the SZ3 codec and error-bound safeguards, written to NetCDF and Zarr v2. Needs Python 3.11 or newer. Use it together with `dask`. |
| `vorticity` | xesmf, scipy | Conservative regridding and spline derivatives for the vorticity workload. `xesmf` needs ESMF, which is only available through conda: install this extra inside a conda environment that already provides it (for example `conda install -c conda-forge xesmf`), not in a plain uv venv. |

## How it works

IO4HPDA is built around four components.

- **DataLoader** (`IO4HPDADataLoader`) gets the data ready. It implements `load()` and stores the result in
  `self.data`.
- **Task** (`IO4HPDATask`) is the operation you want to measure. It implements `run()` and reads the data from
  `self.dataloader.data`.
- **Environment** (`IO4HPDAEnvironment`) is where and how the task runs: your laptop, a Dask cluster, an Ophidia
  server. It prepares resources in `setup()` and releases them in `teardown()`.
- **Framework** (`IO4HPDAFramework`) reads the configuration, builds the other three, runs everything and writes the
  results.

For each benchmark entry the framework does this:

```
load()  ->  setup()  ->  run() x N iterations (timed)  ->  teardown()
```

Between two iterations it also calls `clear()`. Only `run()` is timed.

Results are saved in the current directory as `bench_<name>_<timestamp>.json`. For each iteration the file contains
`running_time_sec`, plus anything returned by the environment's `get_info()`. The configuration used is stored too.

## Configuration

A benchmark is a TOML file. Everything in `[global_config]` is shared by all the `[[configs]]` entries; each entry can
override it. The `class` keys are the Python class names, and `name` is the label that appears in the results.

```toml
[global_config.dataset]
path = "data.nc"                  # keys under "dataset" are passed to the DataLoader

[[configs]]
[configs.task]
class = "MyTask"
name = "HotDays"
[configs.task.kwargs]
threshold = 300.0                 # extra arguments for the Task

[configs.environment]
class = "MyEnv"
name = "Local"

[configs.dataset.loader]
class = "MyLoader"
name = "NetCDFLoader"
```

## Extend IO4HPDA to your workload

Write one class for each piece you need. Classes register themselves when their module is imported, so the TOML file
can refer to them by name.

`my_extensions.py`:

```python
import xarray as xr

from IO4HPDA import IO4HPDADataLoader, IO4HPDATask, IO4HPDAEnvironment


class MyLoader(IO4HPDADataLoader):
    def __init__(self, name, path, **kwargs):
        super().__init__(name)
        self.path = path

    def load(self):
        self.data = xr.open_dataset(self.path)


class MyTask(IO4HPDATask):
    def __init__(self, name, dataloader, threshold=300.0, **kwargs):
        super().__init__(name, dataloader)
        self.threshold = threshold

    def run(self):
        tas = self.dataloader.data["tas"]
        return int((tas > self.threshold).sum())


class MyEnv(IO4HPDAEnvironment):
    def __init__(self, task, name, **kwargs):
        super().__init__(task, name)
```

`run_benchmark.py`:

```python
import my_extensions  # noqa: F401  (importing the module registers the classes)
from IO4HPDA import IO4HPDAFramework

framework = IO4HPDAFramework(name="MyBenchmark", tasks=[])
framework.setup_from_configuration("my_config.toml")
framework.run_task(iterations=3)
```

A few rules to keep in mind:

- **Import your module** before loading the configuration. Otherwise the class name is unknown and you get a
  `KeyError` that lists the registered classes.
- **Constructors** are called as `MyLoader(name=..., **dataset_keys)`, `MyTask(name=..., dataloader=..., **kwargs)`
  and `MyEnv(task, name=..., **kwargs)`. Always accept `**kwargs`: the task and environment arguments are merged, so
  each class receives the arguments meant for the other one too. Use different argument names for the task and the
  environment.
- **Required methods:** `load()` for a DataLoader and `run()` for a Task. All the Environment hooks are optional:
  `setup()`, `teardown()`, `clear()` and `get_info()`.
- **Different timing:** override `run()` in the Environment if you need to change what is timed. By default it just
  calls `task.run()`.
- **Custom outputs:** subclass `IO4HPDAFramework` to post-process the results. The Dask example does this to also write
  a CSV file.

## Examples

The [`examples/`](examples) directory shows complete workflows.

- [`examples/dask/`](examples/dask): Xarray and Dask workloads (tropical nights, monthly anomalies, resampling,
  vorticity, FDO input data, lossy compression). Install the `dask` extra, then run
  `python dask_workflow.py` from that directory. Other workflows need more extras (see the table above). Check the
  dataset size and the number of cores in the TOML files before running on a small machine. With `local = true` the
  Dask cluster runs on your machine; with `local = false` it is submitted to LSF. Replace the placeholder queue,
  project, walltime and directories in `dask_extensions/common/env.py` with the values for your system.
- [`examples/ophidia/`](examples/ophidia): the same kind of workloads on Ophidia. Install the `ophidia` extra, then run
  `python ophidia_workflow.py <server> <config>`. See [`examples/ophidia/README.md`](examples/ophidia/README.md) for the
  FDO variant.
- [`examples/notebook/`](examples/notebook): notebook to plot the results.

## License

Copyright (C) 2026 CMCC Foundation

Licensed under the GNU General Public License v3.0 or later (GPL-3.0-or-later), see [`LICENSE`](LICENSE).

## Ackwnowledgment
This software has been mainly developed in the context of the [ESiWACE3](https://www.esiwace.eu) project
ESIWACE3 has received funding from the European High Performance Computing Joint Undertaking (EuroHPC JU) and the European Union (EU) under grant agreement No. 101093054