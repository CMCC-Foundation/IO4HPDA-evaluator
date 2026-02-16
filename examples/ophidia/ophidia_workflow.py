#!/usr/bin/env python

from IO4HPDA import IO4HPDATask
from IO4HPDA import IO4HPDAFramework
from IO4HPDA import IO4HPDAEnvironment

from pyophidia import Client, Experiment, Workflow
import time
import sys

class OphidiaTask(IO4HPDATask):
    def __init__(self, input_data, input_tasks, experiment):
        super().__init__()
        self.input_data = input_data
        self.input_tasks = input_tasks
        self.exp = experiment
        self.wf = None

    def setup(self, client):
        for i, task in enumerate(self.input_tasks):
            for j, s in enumerate(task.arguments):
                if s.startswith("input="):
                    task.arguments[j] = "input=" + self.input_data[i]
                    break
        Workflow.setclient(client)
        self.wf = Workflow(self.exp)

    def run(self):
        self.wf.submit(exec_mode="sync")

class OphidiaEnv(IO4HPDAEnvironment):
    def __init__(self, task, name="Ophidia", threads=1, server="127.0.0.1", container=None):
        super().__init__(task)
        self.name = name
        self.threads = threads
        self.server = server
        self.container = container
        self.project = "R000"
        self.partition = "mypartition"

    def setup(self, **config):
        # config override from config file if set
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['server']:
            self.server = config['server']
        if config != {} and config['project']:
            self.project = config['project']
        if config != {} and config['partition']:
            self.partition = config['partition']
        if config != {} and config['container']:
            self.container = config['container']
        self.cli = Client(server=self.server, read_env=True, project=self.project)
        self.cli.submit("oph_cluster host_partition=" + self.partition + ";nhost=1;ndbms=" + str(self.threads) + ";action=deploy;exec_mode=async;", display=True)
        self.task.setup(self.cli)
        time.sleep(20) # TODO

    def teardown(self):
        if self.container:
            self.cli.submit("oph_deletecontainer force=yes;container=" + self.container + ";", display=True)
        self.cli.submit("oph_cluster host_partition=" + self.partition + ";action=undeploy;exec_mode=sync;", display=True)

# Main

# Input arguments
server = str(sys.argv[1]) if len(sys.argv) > 1 else "127.0.0.1"

# Input parameters
nthreads = 16
suffix = "rechunked_400chunks"
input_variable="T_2M"
output_dataset="/work/cmcc/cp25219/data/esiwace3/tropical_night.nc"
display=False
on_exit_action="nop" # "oph_deletecontainer"
temp_ref=25 # °C
container="esiwace3"

# Tropical Nights
exp = Experiment(name="Esiwace3 Tropical Nights",
                author="CMCC",
                abstract="This workflow evaluate the number of tropical nights per year using PyOphidia",
                exec_mode="sync",
                on_exit=on_exit_action,
                nthreads=str(nthreads),
                ncores="1")
tc = exp.newTask(name="Create a work container",
                operator="oph_createcontainer",
                on_error="skip",
                arguments={"container": container, "dim": "time|rlat|rlon", "hierarchy": "oph_time|oph_base|oph_base"})
ti = exp.newTask(name="Import data",
                operator="oph_importnc2",
                arguments={"input": "none", "imp_dim": "time", "imp_concept_level": "h", "measure": input_variable, "container": container, "nfrag": "1", "description": "Raw data"},
                dependencies={tc:''})
te = exp.newTask(name="Take the minumum value per day",
                operator="oph_reduce2",
                arguments={"operation": "min", "concept_level": "d", "description": "Minimum daily value"},
                dependencies={ti:'cube'})
tn = exp.newTask(name="Select the tropical nights",
                operator="oph_apply",
                arguments={"query": "oph_predicate(measure,'x-273.15-" + str(temp_ref) + "','>0','1','0')", "measure_type": "auto", "description": "Marked nights"},
                dependencies={te:'cube'})
to = exp.newTask(name="Count the tropical nights per year",
                operator="oph_reduce2",
                arguments={"operation": "sum", "concept_level": "y", "description": "Number of tropical nights"},
                dependencies={tn:'cube'})
print("Workflow validity: " + str(exp.check(display=display)))

task_list = []

input_data_type = "NetCDF v4"
input_dataset=["/work/cmcc/gt31923/datasets/benchmark/era5_downscaled_" + suffix + ".nc"]
ophidia_task = OphidiaTask(input_dataset, [ti], exp)
ophidia_env = OphidiaEnv(ophidia_task, name=input_data_type, threads=nthreads, server=server, container=container)
task_list.append(ophidia_env)

input_data_type = "Zarr v2"
input_dataset=["file:///work/cmcc/gt31923/datasets/benchmark/era5_downscaled_" + suffix + ".zarr#mode=zarr"]
ophidia_task = OphidiaTask(input_dataset, [ti], exp)
ophidia_env = OphidiaEnv(ophidia_task, name=input_data_type, threads=nthreads, server=server, container=container)
task_list.append(ophidia_env)

framework = IO4HPDAFramework(task_list)
framework.run_task(iterations=1)

