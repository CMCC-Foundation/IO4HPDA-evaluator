#!/usr/bin/env python

import sys

# Injection of Ophidia classes to IO4HPDA
import ophidia
import IO4HPDA
import inspect
for name, obj in inspect.getmembers(ophidia, inspect.isclass):
    setattr(IO4HPDA, name, obj)

from IO4HPDA import IO4HPDAFramework

# Input arguments
server = str(sys.argv[1]) if len(sys.argv) > 1 else "127.0.0.1"
configs = str(sys.argv[2]) if len(sys.argv) > 2 else "configs.toml"

# Const
suffix = "rechunked_400chunks"

# Benchmark related to NetCDF v4
framework = IO4HPDAFramework(name = "NetCDFv4")
input_data=["/work/cmcc/gt31923/datasets/benchmark/era5_downscaled_" + suffix + ".nc", "/work/cmcc/gt31923/datasets/benchmark/era5_downscaled_" + suffix + "_part2.nc"]
framework.setup_from_configuration(configs, input_data=input_data, server=server)
framework.run_task(iterations = 1)

# Benchmark related to Zarr v2
framework = IO4HPDAFramework(tasks = [], name = "Zarrv2")
input_data=["file:///work/cmcc/gt31923/datasets/benchmark/era5_downscaled_" + suffix + ".zarr#mode=zarr", "file:///work/cmcc/gt31923/datasets/benchmark/era5_downscaled_" + suffix + "_part2.zarr#mode=zarr"]
framework.setup_from_configuration(configs, input_data=input_data, server=server)
framework.run_task(iterations = 1)

