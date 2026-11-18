# IO4HPDA

Core package of IO4HPDA, a small framework to benchmark I/O-heavy analysis workflows on climate data. A benchmark is
declared in a TOML file; the framework builds its components by class name, times the task and writes the results to a
JSON file. The core needs only the standard library (plus `tomli` on Python < 3.11): back-end specific dependencies are
optional extras.

## Modules

| Module | Purpose |
|---|---|
| `framework.py` | `IO4HPDAFramework`: reads the TOML configuration, builds the components, runs and times the tasks, and saves the results. |
| `task.py` | `IO4HPDATask`: the operation to measure; implement `run()`. Also has helpers to publish provenance to a yProv service. |
| `environment.py` | `IO4HPDAEnvironment`: where and how a task runs (local machine, Dask cluster, ...); optional `setup()`, `teardown()` and `clear()` hooks. |
| `dataloader.py` | `IO4HPDADataLoader`: prepares the input data; implement `load()`. |
| `registry.py` | `register()` and `get_class()`: subclasses register themselves on import, so configuration files can refer to them by class name. |

All of the above is importable from the top-level `IO4HPDA` package.

For installation, configuration and how to write your own components, see the
[main README](https://github.com/CMCC-Foundation/IO4HPDA-evaluator#readme).
