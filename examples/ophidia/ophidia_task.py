#!/usr/bin/env python

from IO4HPDA import IO4HPDATask
from IO4HPDA import IO4HPDAFramework

from pyophidia import Client, Cube
import time

class OphidiaTask(IO4HPDATask):
    def __init__(self, name, input_data, measure, threads, cores, server):
        super().__init__()
        self.name = name
        self.input_data = input_data
        self.measure = measure
        self.cores = 1
        self.threads = threads
        self.frags = 1
        self.server = "127.0.0.1"
        self.project = "R000"
        self.partition = "mypartition"
        self.cli = None

    def setup(self, **config):
        # config override from config file if set
        if config != {}:
            self.cores = config['cores']
            self.threads = config['threads']
            self.server = config['server']
            self.project = config['project']
        self.cli = Client(server=self.server, read_env=True, project=self.project)
        Cube.setclient(self.cli)
        self.cli.submit("oph_cluster host_partition=" + self.partition + ";nhost=1;ndbms=" + self.threads + ";action=deploy;exec_mode=async;", display=True)
        time.sleep(3)

    def run(self):
        # run Ophidia tasks
        mycube1 = Cube.importnc2(measure=self.measure, src_path=self.input_data, exp_dim="time", imp_dim="rlat|rlon", nthreads=self.threads, ncores=self.cores, nfrag=self.frags, exec_mode="sync", display=True)
        mycube2 = mycube1.reduce(operation="avg", nthreads=self.threads, ncores=self.cores, exec_mode="sync", display=True)

    def teardown(self):
        # remove Ophidia data
        mycube1.delete(nthreads=self.threads, ncores=self.cores)
        mycube2.delete(nthreads=self.threads, ncores=self.cores)
        self.cli.submit("oph_cluster host_partition=" + self.partition + ";action=undeploy;exec_mode=sync;", display=True)

zarr_path = ['/work/cmcc/gt31923/datasets/benchmark/era5_downscaled_rechunked_400chunks.zarr']
netcdf_path = ['/work/cmcc/gt31923/datasets/benchmark/era5_downscaled_rechunked_400chunks.nc']

with open('~/.ophidia/server.host') as f:
    server = f.readline()

zarr_task = OphidiaTask("Zarr v2", zarr_path, "T_2M", threads=16, server=server)
netcdf_task = OphidiaTask("NetCDF v4", netcdf_path, "T_2M", threads=16, server=server)
framework = IO4HPDAFramework([zarr_task, netcdf_task])

framework.run_task(iterations=1)

