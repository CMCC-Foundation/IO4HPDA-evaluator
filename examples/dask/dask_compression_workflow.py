#!/usr/bin/env python
# Run from examples/dask (the configuration path is relative):
#   ../../IO4HPDA/.venv/bin/python dask_compression_workflow.py [compression_fdo.toml]
import sys

from dask_extensions import ESiWACEFramework

configs = sys.argv[1] if len(sys.argv) > 1 else './compression_fdo.toml'

if __name__ == '__main__':
    framework = ESiWACEFramework(name='ESiWACE3-Compression', tasks=[])
    framework.setup_from_configuration(configs)
    framework.run_task(iterations=1)
