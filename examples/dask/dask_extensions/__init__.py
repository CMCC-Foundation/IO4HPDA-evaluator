# Importing these modules registers the Dask classes with IO4HPDA,
# making them resolvable by name from the configuration files.
from . import dask_tasks
from . import dask_dataloader
from . import dask_env
from .dask_framework import ESiWACEFramework