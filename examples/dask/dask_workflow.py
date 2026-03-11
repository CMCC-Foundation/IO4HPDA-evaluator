# Injection of Dask classes to IO4HPDA
from dask_extensions import dask_tasks
from dask_extensions import dask_dataloader
from dask_extensions import dask_env

import IO4HPDA
import inspect

for name, obj in inspect.getmembers(dask_tasks, inspect.isclass):
    setattr(IO4HPDA, name, obj)
for name, obj in inspect.getmembers(dask_dataloader, inspect.isclass):
    setattr(IO4HPDA, name, obj)
for name, obj in inspect.getmembers(dask_env, inspect.isclass):
    setattr(IO4HPDA, name, obj)

from dask_extensions.dask_framework import ESiWACEFramework

framework = ESiWACEFramework(name='ESiWACE3', tasks=[])

configs = './configs.toml'

if __name__ == '__main__':
    framework.setup_from_configuration(configs)
    framework.run_task(iterations = 1)