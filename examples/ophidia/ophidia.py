import time
from pathlib import Path

from IO4HPDA import IO4HPDADataLoader
from IO4HPDA import IO4HPDATask
from IO4HPDA import IO4HPDAEnvironment

from pyophidia import Client, Task, Experiment, Workflow

class OphidiaDataLoader(IO4HPDADataLoader):
    def __init__(self, name : str = 'DataLoader', **kwargs):
        super().__init__(name)
        self.path = kwargs.get("path")

    def load(self):
        pass

class OphidiaTask(IO4HPDATask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], input_tasks: list[Task] = [], experiment: Experiment = None, experiment_args: str = None, save_experiment: str = None, build_provenance: bool = False, yprov_endpoint: str = None, yprov_token: str = None, **kwargs):
        super().__init__(name, dataloader)
        if dataloader:
            self.input_data = dataloader.path
        else:
            self.input_data = input_data
        self.input_tasks = input_tasks
        self.experiment = experiment
        self.experiment_args = experiment_args
        self.save_experiment = save_experiment
        self.build_provenance = build_provenance
        self.yprov_endpoint = yprov_endpoint
        self.yprov_token = yprov_token
        self.workflow = None
        self.response = None
        self.task_output = None

    def setup(self, client: Client, **config):
        if config != {} and config['experiment_args']:
            self.experiment_args = config['experiment_args']
        if config != {} and config['save_experiment']:
            self.save_experiment = config['save_experiment']
        if config != {} and config['build_provenance']:
            self.build_provenance = config['build_provenance']
        if config != {} and config['yprov_endpoint']:
            self.yprov_endpoint = config['yprov_endpoint']
        if config != {} and config['yprov_token']:
            self.yprov_token = config['yprov_token']
        for i, task in enumerate(self.input_tasks):
            for j, s in enumerate(task.arguments):
                if s.startswith("input="):
                    task.arguments[j] = "input=" + self.input_data[i]
                    break
        if self.save_experiment:
            print("[*] Saving workflow...", flush = True)
            try:
                import json
                out_file = open(self.save_experiment, "w")
                json.dump(self.experiment.workflow_to_json(), out_file, indent = 4)
                out_file.close()
                print("[+] Workflow saved", flush = True)
            except ImportError:
                print("[+] json is not installed, workflow cannot be not saved")
        Workflow.setclient(client)

    def run(self):
        self.workflow = Workflow(self.experiment)
        if self.experiment_args is None:
            self.workflow.submit(exec_mode = "sync")
        else:
            self.workflow.submit(*(self.experiment_args.split()), exec_mode = "sync")
        self.response = self.workflow.client.deserialize_response()
        if self.task_output or self.build_provenance:
            try:
                workflow_status = self.workflow.monitor(iterative = False, display = False)
            except:
                workflow_status = "OPH_STATUS_UNKNOWN"
            if workflow_status != "OPH_STATUS_COMPLETED":
                print(f"[+] Workflow is failed (exit status is {workflow_status})", flush = True)
                return None
        if self.task_output:
            print(f"[*] Obtained task output: {self.task_output}", flush = True)
        if not self.build_provenance:
            return None
        print("[*] Building provenance...", flush = True)
        json_data = self.workflow.build_provenance(self.name, output_format = "json", display = False)
        print("[+] Provenance saved", flush = True)
        #record = self.__class__.publish_yprov_from_dict(self.name, json_data, self.yprov_endpoint, self.yprov_token)
        record = self.__class__.publish_yprov_from_file(self.name, self.name + ".json", self.yprov_endpoint, self.yprov_token)
        if not record:
            return None
        print("[+] Pid: " + record["pid"])
        return record["pid"]

class OphidiaTropicalNights(OphidiaTask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], cores: int = 1, threads: int = 1, frags: int = 1, container: str = None, measure: str = None, output_path: str = "/data", temp_ref: int = 20, **kwargs):
        self.cores = cores
        self.threads = threads
        self.frags = frags
        self.container = container
        self.measure = measure
        self.output_path = output_path
        self.temp_ref = temp_ref # 20 °C
        super().__init__(name, dataloader, input_data, None, None, **kwargs)

    def setup(self, client: Client, **config):
        if config != {} and config['cores']:
            self.cores = config['cores']
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['frags']:
            self.frags = config['frags']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['measure']:
            self.measure = config['measure']
        if config != {} and config['output_path']:
            self.output_path = config['output_path']
        if config != {} and config['temp_ref']:
            self.temp_ref = config['temp_ref']
        exp = Experiment(name="Tropical Nights",
                author="CMCC",
                abstract="This workflow evaluates the number of tropical nights per year by using PyOphidia",
                exec_mode="sync",
                on_exit="oph_fastdelete",
                nthreads=str(self.threads),
                ncores=str(self.cores))
        ti = exp.newTask(name="Import data",
                operator="oph_importnc2",
                arguments={"input": "none", "imp_dim": "time", "imp_concept_level": "h", "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Raw data"})
        te = exp.newTask(name="Take the minumum value per day",
                operator="oph_reduce2",
                arguments={"operation": "min", "concept_level": "d", "description": "Minimum daily value"},
                dependencies={ti:'cube'})
        tn = exp.newTask(name="Select the tropical nights",
                operator="oph_apply",
                arguments={"query": "oph_predicate(measure,'x-273.15-" + str(self.temp_ref) + "','>0','1','0')", "measure_type": "auto", "description": "Marked nights"},
                dependencies={te:'cube'})
        to = exp.newTask(name="Count the tropical nights per year",
                operator="oph_reduce2",
                arguments={"operation": "sum", "concept_level": "y", "description": "Number of tropical nights"},
                dependencies={tn:'cube'})
        tout = exp.newTask(name="Export data",
                operator="oph_exportnc2",
                arguments={"output": self.output_path + "/output_file.nc", "force": "yes"},
                dependencies={to:'cube'})
        self.experiment = exp
        self.input_tasks = [ti]
        self.task_output = self.output_path + "/output_file.nc"
        super().setup(client, **config)

class OphidiaTropicalNightsFDO(OphidiaTask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], cores: int = 1, threads: int = 1, frags: int = 1, container: str = None, measure: str = None, command: str = "/data/FDO_workflow.py", catalog: str = "21.T14995/bc915619-6220-4c01-aa64-0047c1026bae", query: str = None, collection: str = "cmip6", filetype: str = "nc", model: str = "CMCC-ESM2", experiment: str = "ssp245", frequency: str = "day", output_path: str = "/data", output_file: str = "/data/filelist.txt", temp_ref: int = 20, **kwargs):
        self.cores = cores
        self.threads = threads
        self.frags = frags
        self.container = container
        self.measure = measure
        self.output_path = output_path

        self.command = command
        self.catalog = catalog
        self.free_query = query
        self.query = [collection, filetype, model, experiment, measure, frequency]
        self.output_file = output_file

        self.temp_ref = temp_ref # 20 °C
        super().__init__(name, dataloader, input_data, None, None, **kwargs)

    def setup(self, client: Client, **config):
        if config != {} and config['cores']:
            self.cores = config['cores']
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['frags']:
            self.frags = config['frags']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['measure']:
            self.measure = config['measure']
            self.query[4] = config['measure']
        if config != {} and config['output_path']:
            self.output_path = config['output_path']
        if config != {} and config['temp_ref']:
            self.temp_ref = config['temp_ref']

        if config != {} and config['command']:
            self.command = config['command']
        if config != {} and config['catalog']:
            self.catalog = config['catalog']
        if config != {} and config['collection']:
            self.query[0] = config['collection']
        if config != {} and config['filetype']:
            self.query[1] = config['filetype']
        if config != {} and config['model']:
            self.query[2] = config['model']
        if config != {} and config['experiment']:
            self.query[3] = config['experiment']
        if config != {} and config['variable']:
            self.query[4] = config['variable']
        if config != {} and config['frequency']:
            self.query[5] = config['frequency']
        if config != {} and config['output_file']:
            self.output_file = config['output_file']

        if self.free_query is None:
            args = " ".join(self.query)
        else:
            args = self.free_query.replace("\"", "\\\\\\\"")

        exp = Experiment(name="Tropical Nights using FDO",
                author="CMCC",
                abstract="This workflow evaluates the number of tropical nights per year by using PyOphidia",
                exec_mode="sync",
                on_exit="oph_fastdelete",
                nthreads=str(self.threads),
                ncores=str(self.cores))
        tg = exp.newTask(name="Get data for tropical nights",
                type="discovery",
                operator=self.command,
                arguments={"args": args + "|0|" + self.output_path, "input": self.catalog, "output": self.output_file, "description": "Get data", "space": "yes"})
        ti = exp.newTask(name="Import data",
                operator="oph_importncs",
                arguments={"imp_dim": "time", "imp_concept_level": "h", "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Raw data"},
                dependencies={tg:'input'})
        te = exp.newTask(name="Take the minumum value per day",
                operator="oph_reduce2",
                arguments={"operation": "min", "concept_level": "d", "description": "Minimum daily value"},
                dependencies={ti:'cube'})
        tn = exp.newTask(name="Select the tropical nights",
                operator="oph_apply",
                arguments={"query": "oph_predicate(measure,'x-273.15-" + str(self.temp_ref) + "','>0','1','0')", "measure_type": "auto", "description": "Marked nights"},
                dependencies={te:'cube'})
        to = exp.newTask(name="Count the tropical nights per year",
                operator="oph_reduce2",
                arguments={"operation": "sum", "concept_level": "y", "description": "Number of tropical nights"},
                dependencies={tn:'cube'})
        tout = exp.newTask(name="Export data",
                operator="oph_exportnc2",
                arguments={"output": self.output_path + "/output_file.nc", "force": "yes"},
                dependencies={to:'cube'})
        self.experiment = exp
        self.input_tasks = []
        self.task_output = self.output_path + "/output_file.nc"
        super().setup(client, **config)

class OphidiaMinMaxScaler(OphidiaTask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], cores: int = 1, threads: int = 1, frags: int = 1, container: str = None, measure: str = None, output_path: str = "/data", **kwargs):
        self.cores = cores
        self.threads = threads
        self.frags = frags
        self.container = container
        self.measure = measure
        self.output_path = output_path
        super().__init__(name, dataloader, input_data, None, None, **kwargs)

    def setup(self, client: Client, **config):
        if config != {} and config['cores']:
            self.cores = config['cores']
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['frags']:
            self.frags = config['frags']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['measure']:
            self.measure = config['measure']
        if config != {} and config['output_path']:
            self.output_path = config['output_path']
        exp = Experiment(name="Scaler with local time averages",
                author="CMCC",
                abstract="This workflow re-scales the output data x to (x-min)/(max-min) by using PyOphidia",
                exec_mode="sync",
                on_exit="oph_fastdelete",
                nthreads=str(self.threads),
                ncores=str(self.cores))
        ti = exp.newTask(name="Import data",
                operator="oph_importnc2",
                arguments={"input": "none", "imp_dim": "time", "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Raw data"})
        tmin = exp.newTask(name="Evaluate the minimum values",
                operator="oph_reduce",
                arguments={"operation": "min", "description": "Minimum values"},
                dependencies={ti:'cube'})
        tmax = exp.newTask(name="Evaluate the maximum values",
                operator="oph_reduce",
                arguments={"operation": "max", "description": "Maximum values"},
                dependencies={ti:'cube'})
        tn = exp.newTask(name="Evaluate the measure-min values",
                operator="oph_intercube",
                arguments={"extension_type": "append", "description": "Measure values - minimum values"},
                dependencies={ti:'cube', tmin:'cube2'})
        td = exp.newTask(name="Evaluate the max-min values",
                operator="oph_intercube",
                arguments={"description": "Maximum values - minimum values"},
                dependencies={tmax:'cube', tmin:'cube2'})
        to = exp.newTask(name="Evaluate the ratio",
                operator="oph_intercube",
                arguments={"operation": "div", "extension_type": "append", "description": "Re-scaled data"},
                dependencies={tn:'cube', td:'cube2'})
        tout = exp.newTask(name="Export data",
                operator="oph_exportnc2",
                arguments={"output": self.output_path + "/output_file.nc", "force": "yes"},
                dependencies={to:'cube'})
        self.experiment = exp
        self.input_tasks = [ti]
        self.task_output = self.output_path + "/output_file.nc"
        super().setup(client, **config)

class OphidiaMinMaxScalerFDO(OphidiaTask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], cores: int = 1, threads: int = 1, frags: int = 1, container: str = None, measure: str = None, command: str = "/data/FDO_workflow.py", catalog: str = "21.T14995/bc915619-6220-4c01-aa64-0047c1026bae", query: str = None, collection: str = "cmip6", filetype: str = "nc", model: str = "CMCC-ESM2", experiment: str = "ssp245", frequency: str = "day", output_path: str = "/data", output_file: str = "/data/filelist.txt", **kwargs):
        self.cores = cores
        self.threads = threads
        self.frags = frags
        self.container = container
        self.measure = measure
        self.output_path = output_path

        self.command = command
        self.catalog = catalog
        self.free_query = query
        self.query = [collection, filetype, model, experiment, measure, frequency]
        self.output_file = output_file

        super().__init__(name, dataloader, input_data, None, None, **kwargs)

    def setup(self, client: Client, **config):
        if config != {} and config['cores']:
            self.cores = config['cores']
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['frags']:
            self.frags = config['frags']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['measure']:
            self.measure = config['measure']
            self.query[4] = config['measure']
        if config != {} and config['output_path']:
            self.output_path = config['output_path']

        if config != {} and config['command']:
            self.command = config['command']
        if config != {} and config['catalog']:
            self.catalog = config['catalog']
        if config != {} and config['collection']:
            self.query[0] = config['collection']
        if config != {} and config['filetype']:
            self.query[1] = config['filetype']
        if config != {} and config['model']:
            self.query[2] = config['model']
        if config != {} and config['experiment']:
            self.query[3] = config['experiment']
        if config != {} and config['variable']:
            self.query[4] = config['variable']
        if config != {} and config['frequency']:
            self.query[5] = config['frequency']
        if config != {} and config['output_file']:
            self.output_file = config['output_file']

        if self.free_query is None:
            args = " ".join(self.query)
        else:
            args = self.free_query.replace("\"", "\\\\\\\"")

        exp = Experiment(name="Scaler with local time averages using FDO",
                author="CMCC",
                abstract="This workflow re-scales the output data x to (x-min)/(max-min) by using PyOphidia",
                exec_mode="sync",
                on_exit="oph_fastdelete",
                nthreads=str(self.threads),
                ncores=str(self.cores))
        tg = exp.newTask(name="Get data for max-min scaler",
                type="discovery",
                operator=self.command,
                arguments={"args": args + "|0|" + self.output_path, "input": self.catalog, "output": self.output_file, "description": "Get data", "space": "yes"})
        ti = exp.newTask(name="Import data",
                operator="oph_importncs",
                arguments={"imp_dim": "time", "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Raw data"},
                dependencies={tg:'input'})
        tmin = exp.newTask(name="Evaluate the minimum values",
                operator="oph_reduce",
                arguments={"operation": "min", "description": "Minimum values"},
                dependencies={ti:'cube'})
        tmax = exp.newTask(name="Evaluate the maximum values",
                operator="oph_reduce",
                arguments={"operation": "max", "description": "Maximum values"},
                dependencies={ti:'cube'})
        tn = exp.newTask(name="Evaluate the measure-min values",
                operator="oph_intercube",
                arguments={"extension_type": "append", "description": "Measure values - minimum values"},
                dependencies={ti:'cube', tmin:'cube2'})
        td = exp.newTask(name="Evaluate the max-min values",
                operator="oph_intercube",
                arguments={"description": "Maximum values - minimum values"},
                dependencies={tmax:'cube', tmin:'cube2'})
        to = exp.newTask(name="Evaluate the ratio",
                operator="oph_intercube",
                arguments={"operation": "div", "extension_type": "append", "description": "Re-scaled data"},
                dependencies={tn:'cube', td:'cube2'})
        tout = exp.newTask(name="Export data",
                operator="oph_exportnc2",
                arguments={"output": self.output_path + "/output_file.nc", "force": "yes"},
                dependencies={to:'cube'})
        self.experiment = exp
        self.input_tasks = []
        self.task_output = self.output_path + "/output_file.nc"
        super().setup(client, **config)

class OphidiaAnomalies(OphidiaTask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], cores: int = 1, threads: int = 1, frags: int = 1, container: str = None, measure: str = None, output_path: str = "/data", **kwargs):
        self.cores = cores
        self.threads = threads
        self.frags = frags
        self.container = container
        self.measure = measure
        self.output_path = output_path
        super().__init__(name, dataloader, input_data, None, None, **kwargs)

    def setup(self, client: Client, **config):
        if config != {} and config['cores']:
            self.cores = config['cores']
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['frags']:
            self.frags = config['frags']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['measure']:
            self.measure = config['measure']
        if config != {} and config['output_path']:
            self.output_path = config['output_path']
        exp = Experiment(name="Evaluation of anomalies",
                author="CMCC",
                abstract="This workflow evaluates the daily/monthly anomaly by using PyOphidia",
                exec_mode="sync",
                on_exit="oph_fastdelete",
                nthreads=str(self.threads),
                ncores=str(self.cores))
        top1 = exp.newTask(name="Import future data",
                operator="oph_importnc2",
                arguments={"input": "none", "imp_dim": "time", "imp_concept_level": "h", "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Future data"})
        top2 = exp.newTask(name="Reduce future data",
                operator="oph_reduce2",
                arguments={"operation": "avg", "concept_level": "M", "midnight": "00", "description": "Reduced future data"},
                dependencies={top1:'cube'})
        tp1 = exp.newTask(name="Import past data",
                operator="oph_importnc2",
                arguments={"input": "none", "imp_dim": "time", "imp_concept_level": "h", "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Past data"})
        tp2 = exp.newTask(name="Reduce past data",
                operator="oph_reduce2",
                arguments={"operation": "avg", "concept_level": "M", "midnight": "00", "description": "Reduced past data"},
                dependencies={tp1:'cube'})
        tfi = exp.newTask(name="Iterate on the months",
                operator="oph_for",
                arguments={"parallel": "yes", "key": "month", "counter": "1:12"},
                dependencies={tp2:'cube'})
        tf1 = exp.newTask(name="Take a month from past data",
                operator="oph_subset",
                arguments={"subset_dims": "time", "subset_filter": "&month:12:end", "subset_type": "index", "description": "&month-th month: all data"},
                dependencies={tfi:'cube'})
        tf2 = exp.newTask(name="Reduce past data related to a month",
                operator="oph_reduce2",
                arguments={"operation": "avg", "clear": "yes", "midnight": "00", "description": "&month-th month: reduce data"},
                dependencies={tf1:'cube'})
        tfe = exp.newTask(name="End iteration",
                operator="oph_endfor",
                arguments={},
                dependencies={tf2:'cube'})
        tca = exp.newTask(name="Merge months",
                operator="oph_mergecubes2",
                arguments={"dim": "time", "mode": "a", "order": "description", "description": "Merged months"},
                dependencies={tfe:'cubes'})
        to = exp.newTask(name="Intercomparison",
                operator="oph_intercube",
                arguments={"extension_type": "append", "description": "Anomaly data"},
                dependencies={top2:'cube', tca:'cube2'})
        tout = exp.newTask(name="Export data",
                operator="oph_exportnc2",
                arguments={"output": self.output_path + "/output_file.nc", "force": "yes"},
                dependencies={to:'cube'})
        self.experiment = exp
        self.input_tasks = [tp1, top1]
        self.task_output = self.output_path + "/output_file.nc"
        super().setup(client, **config)

class OphidiaAnomaliesFDO(OphidiaTask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], cores: int = 1, threads: int = 1, frags: int = 1, container: str = None, measure: str = None, command: str = "/data/FDO_workflow.py", catalog: str = "21.T14995/bc915619-6220-4c01-aa64-0047c1026bae", query: str = None, collection: str = "cmip6", filetype: str = "nc", model: str = "CMCC-ESM2", experiment: str = "ssp245", frequency: str = "day", output_path: str = "/data", output_file: str = "/data/filelist.txt", past_data: str = "historical", **kwargs):
        self.cores = cores
        self.threads = threads
        self.frags = frags
        self.container = container
        self.measure = measure
        self.output_path = output_path

        self.command = command
        self.catalog = catalog
        self.free_query = query
        self.query = [collection, filetype, model, experiment, measure, frequency]
        self.output_file = output_file

        self.past_data = past_data
        super().__init__(name, dataloader, input_data, None, None, **kwargs)

    def setup(self, client: Client, **config):
        if config != {} and config['cores']:
            self.cores = config['cores']
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['frags']:
            self.frags = config['frags']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['measure']:
            self.measure = config['measure']
            self.query[4] = config['measure']
        if config != {} and config['output_path']:
            self.output_path = config['output_path']

        if config != {} and config['command']:
            self.command = config['command']
        if config != {} and config['catalog']:
            self.catalog = config['catalog']
        if config != {} and config['collection']:
            self.query[0] = config['collection']
        if config != {} and config['filetype']:
            self.query[1] = config['filetype']
        if config != {} and config['model']:
            self.query[2] = config['model']
        if config != {} and config['experiment']:
            self.query[3] = config['experiment']
        if config != {} and config['variable']:
            self.query[4] = config['variable']
        if config != {} and config['frequency']:
            self.query[5] = config['frequency']
        if config != {} and config['output_file']:
            self.output_file = config['output_file']

        if config != {} and config['past_data']:
            self.past_data = config['past_data']

        if self.free_query is None:
            args = " ".join(self.query)
        else:
            args = self.free_query.replace("\"", "\\\\\\\"")

        exp = Experiment(name="Evaluation of anomalies using FDO",
                author="CMCC",
                abstract="This workflow evaluates the daily/monthly anomaly by using PyOphidia",
                exec_mode="sync",
                on_exit="oph_fastdelete",
                nthreads=str(self.threads),
                ncores=str(self.cores))
        topg = exp.newTask(name="Get future data for anomalies",
                type="discovery",
                operator=self.command,
                arguments={"args": args + "|0|" + self.output_path, "input": self.catalog, "output": self.output_file, "description": "Get future data", "space": "yes"})
        top1 = exp.newTask(name="Import future data",
                operator="oph_importnc2",
                arguments={"imp_dim": "time", "imp_concept_level": "h", "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Future data"},
                dependencies={topg:'input'})
        top2 = exp.newTask(name="Reduce future data",
                operator="oph_reduce2",
                arguments={"operation": "avg", "concept_level": "M", "midnight": "00", "description": "Reduced future data"},
                dependencies={top1:'cube'})
        self.query[3] = self.past_data
        if self.free_query is not None:
            args = self.past_data.replace("\"", "\\\\\\\"")
        tpg = exp.newTask(name="Get past data for anomalies",
                type="discovery",
                operator=self.command,
                arguments={"args": args + "|0|" + self.output_path, "input": self.catalog, "output": self.output_file, "description": "Get past data", "space": "yes"})
        tp1 = exp.newTask(name="Import past data",
                operator="oph_importncs",
                arguments={"imp_dim": "time", "imp_concept_level": "h", "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Past data"},
                dependencies={tpg:'input'})
        tp2 = exp.newTask(name="Reduce past data",
                operator="oph_reduce2",
                arguments={"operation": "avg", "concept_level": "M", "midnight": "00", "description": "Reduced past data"},
                dependencies={tp1:'cube'})
        tfi = exp.newTask(name="Iterate on the months",
                operator="oph_for",
                arguments={"parallel": "yes", "key": "month", "counter": "1:12"},
                dependencies={tp2:'cube'})
        tf1 = exp.newTask(name="Take a month from past data",
                operator="oph_subset",
                arguments={"subset_dims": "time", "subset_filter": "&month:12:end", "subset_type": "index", "description": "&month-th month: all data"},
                dependencies={tfi:'cube'})
        tf2 = exp.newTask(name="Reduce past data related to a month",
                operator="oph_reduce2",
                arguments={"operation": "avg", "clear": "yes", "midnight": "00", "description": "&month-th month: reduce data"},
                dependencies={tf1:'cube'})
        tfe = exp.newTask(name="End iteration",
                operator="oph_endfor",
                arguments={},
                dependencies={tf2:'cube'})
        tca = exp.newTask(name="Merge months",
                operator="oph_mergecubes2",
                arguments={"dim": "time", "mode": "a", "order": "description", "description": "Merged months"},
                dependencies={tfe:'cubes'})
        to = exp.newTask(name="Intercomparison",
                operator="oph_intercube",
                arguments={"extension_type": "append", "description": "Anomaly data"},
                dependencies={top2:'cube', tca:'cube2'})
        tout = exp.newTask(name="Export data",
                operator="oph_exportnc2",
                arguments={"output": self.output_path + "/output_file.nc", "force": "yes"},
                dependencies={to:'cube'})
        self.experiment = exp
        self.input_tasks = []
        self.task_output = self.output_path + "/output_file.nc"
        super().setup(client, **config)

class OphidiaImport(OphidiaTask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], cores: int = 1, threads: int = 1, frags: int = 1, container: str = None, measure: str = None, **kwargs):
        self.cores = cores
        self.threads = threads
        self.frags = frags
        self.container = container
        self.measure = measure
        super().__init__(name, dataloader, input_data, None, None, **kwargs)

    def setup(self, client: Client, **config):
        if config != {} and config['cores']:
            self.cores = config['cores']
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['frags']:
            self.frags = config['frags']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['measure']:
            self.measure = config['measure']
        exp = Experiment(name="Import",
                author="CMCC",
                abstract="This workflow imports a file by using PyOphidia",
                exec_mode="sync",
                on_exit="oph_fastdelete",
                nthreads=str(self.threads),
                ncores=str(self.cores))
        ti = exp.newTask(name="Import data",
                operator="oph_importnc2",
                arguments={"input": "none", "imp_dim": "time", "imp_concept_level": "h", "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Raw data"})
        self.experiment = exp
        self.input_tasks = [ti]
        super().setup(client, **config)

class OphidiaImportAndReduce(OphidiaTask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], cores: int = 1, threads: int = 1, frags: int = 1, container: str = None, measure: str = None, output_path: str = "/data", operator: str = "avg", concept_level: str = "A", **kwargs):
        self.cores = cores
        self.threads = threads
        self.frags = frags
        self.container = container
        self.measure = measure
        self.operator = operator
        self.output_path = output_path
        self.concept_level = concept_level
        super().__init__(name, dataloader, input_data, None, None, **kwargs)

    def setup(self, client: Client, **config):
        if config != {} and config['cores']:
            self.cores = config['cores']
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['frags']:
            self.frags = config['frags']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['measure']:
            self.measure = config['measure']
        if config != {} and config['output_path']:
            self.output_path = config['output_path']
        if config != {} and config['operator']:
            self.operator = config['operator']
        if config != {} and config['concept_level']:
            self.concept_level = config['concept_level']
        exp = Experiment(name="Import and reduce",
                author="CMCC",
                abstract="This workflow imports a file and apply a reduction by using PyOphidia",
                exec_mode="sync",
                on_exit="oph_fastdelete",
                nthreads=str(self.threads),
                ncores=str(self.cores))
        ti = exp.newTask(name="Import data",
                operator="oph_importnc2",
                arguments={"input": "none", "imp_dim": "time", "imp_concept_level": "h", "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Raw data"})
        te = exp.newTask(name="Reduce data",
                operator="oph_reduce2",
                arguments={"operation": self.operator, "concept_level": self.concept_level, "description": "Reduced data"},
                dependencies={ti:'cube'})
        tout = exp.newTask(name="Export data",
                operator="oph_exportnc2",
                arguments={"output": self.output_path + "/output_file.nc", "force": "yes"},
                dependencies={te:'cube'})
        self.experiment = exp
        self.input_tasks = [ti]
        self.task_output = self.output_path + "/output_file.nc"
        super().setup(client, **config)

class OphidiaImportAndReduceFDO(OphidiaTask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], cores: int = 1, threads: int = 1, frags: int = 1, container: str = None, measure: str = "tasmin", command: str = "/data/FDO_workflow.py", catalog: str = "21.T14995/bc915619-6220-4c01-aa64-0047c1026bae", query: str = None, collection: str = "cmip6", filetype: str = "nc", model: str = "CMCC-ESM2", experiment: str = "ssp245", frequency: str = "day", output_path: str = "/data", output_file: str = "/data/filelist.txt", operator: str = "avg", concept_level: str = "A", **kwargs):
        self.cores = cores
        self.threads = threads
        self.frags = frags
        self.container = container
        self.measure = measure
        self.output_path = output_path

        self.command = command
        self.catalog = catalog
        self.free_query = query
        self.query = [collection, filetype, model, experiment, measure, frequency]
        self.output_file = output_file

        self.operator = operator
        self.concept_level = concept_level
        super().__init__(name, dataloader, input_data, None, None, **kwargs)

    def setup(self, client: Client, **config):
        if config != {} and config['cores']:
            self.cores = config['cores']
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['frags']:
            self.frags = config['frags']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['measure']:
            self.measure = config['measure']
            self.query[4] = config['measure']
        if config != {} and config['output_path']:
            self.output_path = config['output_path']
        if config != {} and config['operator']:
            self.operator = config['operator']
        if config != {} and config['concept_level']:
            self.concept_level = config['concept_level']

        if config != {} and config['command']:
            self.command = config['command']
        if config != {} and config['catalog']:
            self.catalog = config['catalog']
        if config != {} and config['collection']:
            self.query[0] = config['collection']
        if config != {} and config['filetype']:
            self.query[1] = config['filetype']
        if config != {} and config['model']:
            self.query[2] = config['model']
        if config != {} and config['experiment']:
            self.query[3] = config['experiment']
        if config != {} and config['variable']:
            self.measure = config['variable']
            self.query[4] = config['variable']
        if config != {} and config['frequency']:
            self.query[5] = config['frequency']
        if config != {} and config['output_file']:
            self.output_file = config['output_file']

        if self.free_query is None:
            args = "|".join(self.query)
        else:
            args = self.free_query.replace("\"", "\\\\\\\"")

        exp = Experiment(name="Get and process",
                author="CMCC",
                abstract="This workflow searches and imports a dataset from a catalog by using PyOphidia",
                exec_mode="sync",
                on_exit="oph_fastdelete",
                nthreads=str(self.threads),
                ncores=str(self.cores))
        tg = exp.newTask(name="Get data",
                type="discovery",
                operator=self.command,
                arguments={"args": args + "|0|" + self.output_path, "input": self.catalog, "output": self.output_file, "description": "Get data", "space": "yes"})
        ti = exp.newTask(name="Import data",
                operator="oph_importncs",
                arguments={"imp_dim": "time", "imp_concept_level": self.query[5][0], "measure": self.measure, "container": self.container, "nfrag": str(self.frags), "description": "Raw data"},
                dependencies={tg:'input'})
        te = exp.newTask(name="Reduce data",
                operator="oph_reduce2",
                arguments={"operation": self.operator, "concept_level": self.concept_level, "description": "Reduced data"},
                dependencies={ti:'cube'})
        tout = exp.newTask(name="Export data",
                operator="oph_exportnc2",
                arguments={"output": self.output_path + "/output_file.nc", "force": "yes"},
                dependencies={te:'cube'})
        self.experiment = exp
        self.input_tasks = []
        self.task_output = self.output_path + "/output_file.nc"
        super().setup(client, **config)

class OphidiaVorticityFDO(OphidiaTask):
    def __init__(self, name: str = 'Task', dataloader: OphidiaDataLoader = None, input_data: list[str] = [], cores: int = 1, threads: int = 1, frags: int = 1, container: str = None, command: str = "/data/FDO_workflow.py", catalog: str = "21.T14995/bc915619-6220-4c01-aa64-0047c1026bae", query: str = None, collection: str = "cmip6", filetype: str = "nc", model: str = "CMCC-ESM2", experiment: str = "ssp245", frequency: str = "day", output_path: str = "/data", output_file: str = "/data/filelist.txt", regrid_script = "regrid.sh", merge_script = "merge.sh", **kwargs):
        self.cores = cores
        self.threads = threads
        self.frags = frags
        self.container = container
        self.output_path = output_path

        self.command = command
        self.catalog = catalog
        self.free_query = query
        self.query = [collection, filetype, model, experiment, "psl", frequency]
        self.output_file = output_file

        self.regrid_script = regrid_script
        self.merge_script = merge_script
        self.output_variable1 = "msl"
        self.output_variable2 = "vo_10m" # "vo_850hPa"
        self.lat_range = "0:70"
        self.lon_range = "100:320"
        self.plev_name = "plev"
        self.plev_type = "float"
        self.new_grid = "r220x70"
        self.eq_radius = "6378137" # m
        self.pol_radius = "6356752" # m
        self.measures = ["psl", "uas", "vas"]
        super().__init__(name, dataloader, input_data, None, None, **kwargs)

    def setup(self, client: Client, **config):
        if config != {} and config['cores']:
            self.cores = config['cores']
        if config != {} and config['threads']:
            self.threads = config['threads']
        if config != {} and config['frags']:
            self.frags = config['frags']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['measures']:
            self.measures = config['measures']
        if config != {} and config['output_path']:
            self.output_path = config['output_path']

        if config != {} and config['command']:
            self.command = config['command']
        if config != {} and config['catalog']:
            self.catalog = config['catalog']
        if config != {} and config['collection']:
            self.query[0] = config['collection']
        if config != {} and config['filetype']:
            self.query[1] = config['filetype']
        if config != {} and config['model']:
            self.query[2] = config['model']
        if config != {} and config['experiment']:
            self.query[3] = config['experiment']
        if config != {} and config['variable']:
            self.query[4] = config['variable']
        if config != {} and config['frequency']:
            self.query[5] = config['frequency']
        if config != {} and config['output_file']:
            self.output_file = config['output_file']

        if config != {} and config['regrid_script']:
            self.regrid_script = config['regrid_script']
        if config != {} and config['merge_script']:
            self.merge_script = config['merge_script']

        import FDO
        fdo = FDO.FDO(self.catalog)
        query_ext = {"collection": self.query[0],
                 "filetype": self.query[1],
                 "query": {"cmip6:source_id": {"eq": self.query[2]},
                           "cmip6:experiment_id": {"eq": self.query[3]},
                           "cmip6:frequency": {"eq": self.query[5]},
                           "cmip6:variable_id": {"eq": self.measures[0]}}}
        psl_filelist = fdo.showcollectiondata(query_ext)
        query_ext = {"collection": self.query[0],
                 "filetype": self.query[1],
                 "query": {"cmip6:source_id": {"eq": self.query[2]},
                           "cmip6:experiment_id": {"eq": self.query[3]},
                           "cmip6:frequency": {"eq": self.query[5]},
                           "cmip6:variable_id": {"eq": self.measures[1]}}}
        u_filelist = fdo.showcollectiondata(query_ext)
        struct_is_equal = len(psl_filelist) == len(u_filelist)

        exp = Experiment(name="Vorticity",
                    author="CMCC",
                    abstract="This workflow evaluate the wind vorticity dv/dlon - du/dlat given the wind components u and v using PyOphidia",
                    exec_mode="sync",
                    nthreads=str(self.threads),
                    ncores=str(self.cores),
                    on_exit="oph_fastdelete")

        t1_lat = exp.newTask(name="Get latitude",
                    type="discovery",
                    operator=self.command,
                    arguments={"args": " ".join(self.query) + " 1 " + self.output_path, "input": self.catalog, "output": self.output_file + ".lat"})

        self.query[4] = self.measures[0]
        t1_psl = exp.newTask(name="Get PSL",
                    type="discovery",
                    operator=self.command,
                    arguments={"args": " ".join(self.query) + " 0 " + self.output_path, "input": self.catalog, "output": self.output_file + "." + self.query[4]},
                    dependencies={t1_lat:''})
        t1_psl_list = exp.newTask(name="Get PSL file list",
                    operator="oph_set",
                    arguments={"key": "psl_filelist"},
                    dependencies={t1_psl:'value'})

        self.query[4] = self.measures[1]
        t1_u = exp.newTask(name="Get U",
                    type="discovery",
                    operator=self.command,
                    arguments={"args": " ".join(self.query) + " 0 " + self.output_path, "input": self.catalog, "output": self.output_file + "." + self.query[4]})
        t1_u_list = exp.newTask(name="Get U file list",
                    operator="oph_set",
                    arguments={"key": "u_filelist"},
                    dependencies={t1_u:'value'})

        self.query[4] = self.measures[2]
        t1_v = exp.newTask(name="Get V",
                    type="discovery",
                    operator=self.command,
                    arguments={"args": " ".join(self.query) + " 0 " + self.output_path, "input": self.catalog, "output": self.output_file + "." + self.query[4]})
        t1_v_list = exp.newTask(name="Get V file list",
                    operator="oph_set",
                    arguments={"key": "v_filelist"},
                    dependencies={t1_v:'value'})
            
        t2 = exp.newTask(name="Import latitude",
                    operator="oph_importnc2",
                    arguments={"imp_dim": "lat", "measure": "lat", "container": self.container, "nfrag": "1", "subset_dims": "lat", "subset_filter": self.lat_range, "subset_type": "coord"},
                    dependencies={t1_lat:'input'})
    
        t3a = exp.newTask(name="Change unit of latitude",
                    operator="oph_apply",
                    arguments={"query": "oph_matheval('oph_double','oph_float',measure,'pi*x/180')"},
                    dependencies={t2:'cube'})
    
        t3b = exp.newTask(name="Evaluate radius factor",
                    operator="oph_apply",
                    arguments={"query": "oph_matheval(measure,'sqrt((("+self.eq_radius+"^2*cos(x))^2+("+self.pol_radius+"^2*sin(x))^2)/(("+self.eq_radius+"*cos(x))^2+("+self.pol_radius+"*sin(x))^2))*pi/180')", "measure_type": "auto"},
                    dependencies={t3a:'cube'})
    
        t3c = exp.newTask(name="Evaluate latitude factor",
                    operator="oph_apply",
                    arguments={"query": "oph_matheval(measure,'sqrt((("+self.eq_radius+"^2*cos(x))^2+("+self.pol_radius+"^2*sin(x))^2)/(("+self.eq_radius+"*cos(x))^2+("+self.pol_radius+"*sin(x))^2))*pi/180*cos(x)')", "measure_type": "auto"},
                    dependencies={t3a:'cube'})

        if struct_is_equal:
    
            t4 = exp.newTask(name="Iterate on time",
                    operator="oph_for",
                    arguments={"parallel": "yes", "key": "source", "input": "@{psl_filelist}"},
                    dependencies={t1_psl_list:'', t1_u_list:'', t1_v_list:''})
        
            tp1 = exp.newTask(name="Import PSL",
                    operator="oph_importnc2",
                    arguments={"imp_dim": "lat", "measure": self.measures[0], "input": "@{psl_filelist_&{source}}", "container": self.container, "nfrag": str(self.threads), "subset_dims": "lat|lon", "subset_filter": self.lat_range + "|" + self.lon_range, "subset_type": "coord"},
                    dependencies={t4:''})

        else:

            t4 = exp.newTask(name="Set source",
                    operator="oph_set",
                    arguments={"key": "source", "value": "@{psl_filelist_1}"},
                    dependencies={t1_psl_list:''})

            tp1 = exp.newTask(name="Import PSL",
                    operator="oph_importncs",
                    arguments={"imp_dim": "lat", "measure": self.measures[0], "input": "@{psl_filelist}", "container": self.container, "nfrag": str(self.threads), "subset_dims": "lat|lon", "subset_filter": self.lat_range + "|" + self.lon_range, "subset_type": "coord"},
                    dependencies={t4:''})
    
        tp2 = exp.newTask(name="Rename measure",
                    operator="oph_apply",
                    arguments={"measure": self.output_variable1},
                    dependencies={tp1:'cube'})
    
        tp3 = exp.newTask(name="Export PSL",
                    operator="oph_exportnc2",
                    arguments={"output": self.output_path + "/psl@{source_file+3}", "force": "yes"},
                    dependencies={tp2:'cube'})
    
        tp4 = exp.newTask(name="Regrid PSL",
                    operator="oph_generic",
                    arguments={"command": self.regrid_script, "output": self.output_path + "/regridded_psl@{source_file+3}", "args": self.lat_range + " " + self.lon_range + " " + self.new_grid},
                    dependencies={tp3:'input'})

        if struct_is_equal:

            tu1 = exp.newTask(name="Import U",
                    operator="oph_importnc2",
                    arguments={"imp_dim": "lat", "measure": self.measures[1], "input": "@{u_filelist_&{source}}", "container": self.container, "nfrag": str(self.threads), "subset_dims": self.plev_name + "|lat|lon", "subset_filter": "85000|" + self.lat_range + "|" + self.lon_range, "subset_type": "coord"},
                    dependencies={t4:''})

        else:

            tu1 = exp.newTask(name="Import U",
                    operator="oph_importncs",
                    arguments={"imp_dim": "lat", "measure": self.measures[1], "input": "@{u_filelist}", "container": self.container, "nfrag": str(self.threads), "subset_dims": self.plev_name + "|lat|lon", "subset_filter": "85000|" + self.lat_range + "|" + self.lon_range, "subset_type": "coord"},
                    dependencies={t1_u_list:''})
    
        tu1b = exp.newTask(name="Put radius factor",
                    operator="oph_intercube", 
                    arguments={ "operation": "div", "cube2_is_array": "yes" },
                    dependencies={tu1:'cube', t3b:'cube2'})
    
        tu2 = exp.newTask(name="Evaluate du/dlat",
                    operator="oph_apply",
                    arguments={"query": "oph_gsl_spline(measure,dimension,dimension,1)", "measure_type": "auto"},
                    dependencies={tu1b:'cube'})
    
        tu3 = exp.newTask(name="Rollup U",
                    operator="oph_rollup",
                    arguments={},
                    dependencies={tu2:'cube'})
    
        tu4 = exp.newTask(name="Permute U",
                    operator="oph_permute",
                    arguments={"dim_pos": "2,1"},
                    dependencies={tu3:'cube'})

        if struct_is_equal:

            tv1 = exp.newTask(name="Import V",
                    operator="oph_importnc2",
                    arguments={"imp_dim": "lon", "measure": self.measures[2], "input": "@{v_filelist_&{source}}", "container": self.container, "nfrag": str(self.threads), "subset_dims": self.plev_name + "|lat|lon", "subset_filter": "85000|" + self.lat_range + "|" + self.lon_range, "subset_type": "coord"},
                    dependencies={t4:''})

        else:

            tv1 = exp.newTask(name="Import V",
                    operator="oph_importncs",
                    arguments={"imp_dim": "lon", "measure": self.measures[2], "input": "@{v_filelist}", "container": self.container, "nfrag": str(self.threads), "subset_dims": self.plev_name + "|lat|lon", "subset_filter": "85000|" + self.lat_range + "|" + self.lon_range, "subset_type": "coord"},
                    dependencies={t1_v_list:''})
    
        tv2 = exp.newTask(name="Evaluate dv/dlon",
                    operator="oph_apply",
                    arguments={"query": "oph_gsl_spline(measure,dimension,dimension,1)", "measure_type": "auto"},
                    dependencies={tv1:'cube'})
    
        tv3 = exp.newTask(name="Rollup V",
                    operator="oph_rollup",
                    arguments={},
                    dependencies={tv2:'cube'})
    
        tv4 = exp.newTask(name="Put latitude factor",
                    operator="oph_intercube", 
                    arguments={ "operation": "div", "cube2_is_array": "yes", "extension_type": "interlace" },
                    dependencies={tv3:'cube', t3c:'cube2'})
    
        t5 = exp.newTask(name="Evaluate vorticity",
                    operator="oph_intercube", 
                    arguments={ "measure": self.output_variable2 },
                    dependencies={tv4:'cube', tu4:'cube2'})
    
        t6 = exp.newTask(name="Delete metadata",
                    operator="oph_metadata", 
                    arguments={ "mode": "delete", "variable": self.output_variable2, "metadata_key": "comment" },
                    on_error="skip",
                    dependencies={t5:'cube'})
    
        t7 = exp.newTask(name="Update metadata",
                    operator="oph_metadata", 
                    arguments={ "mode": "update", "variable": self.output_variable2, "metadata_key": "standard_name|long_name|units", "metadata_value": "atmosphere_relative_vorticity|Vorticity (relative)|s**-1", "force": "yes" },
                    dependencies={t6:'cube'})
    
        t8 = exp.newTask(name="Export VO",
                    operator="oph_exportnc2",
                    arguments={"output": self.output_path + "/vo@{source_file+3}", "force": "yes"},
                    dependencies={t7:'cube'})
    
        t9 = exp.newTask(name="Regrid VO",
                    operator="oph_generic",
                    arguments={"command": self.regrid_script, "output": self.output_path + "/regridded_vo@{source_file+3}", "args": self.lat_range + " " + self.lon_range + " " + self.new_grid},
                    dependencies={t8:'input'})
    
        t10 = exp.newTask(name="Merge outputs",
                    operator="oph_generic",
                    arguments={"command": self.merge_script, "output": self.output_path + ("/both@{source_file+3}" if struct_is_equal else "/output_file.nc"), "args": self.output_variable1},
                    dependencies={tp4:'input', t9:'input'})

        if struct_is_equal:
        
            t11 = exp.newTask(name="End iteration",
                    operator="oph_endfor",
                    arguments={},
                    dependencies={t10:''})

            t12 = exp.newTask(name="Zip outputs",
                    operator="oph_generic",
                    arguments={"command": "zip -m", "args": self.output_path + "/output_file.zip " + self.output_path + "/both*.nc"},
                    dependencies={t11:''})
    
        self.experiment = exp
        self.input_tasks = []
        self.task_output = self.output_path + ("/output_file.zip" if struct_is_equal else "/output_file.nc")
        super().setup(client, **config)

class OphidiaEnv(IO4HPDAEnvironment):
    def __init__(self, task: OphidiaTask, name: str = "Env", ioservers: int = 1, server: str = "127.0.0.1", container: str = None, project: str = "<OPHIDIA_PROJECT>", partition: str = None, reboot: bool = False, **kwargs):
        super().__init__(task, name)
        self.ioservers = ioservers
        self.server = server
        self.container = container
        self.project = project
        self.partition = partition
        self.reboot = reboot
        self.client = None

    def _load_partition(self):
        if self.partition is not None and self.ioservers > 0:
            n1 = "s" if self.ioservers > 1 else ""
            print(f"[*] Starting {self.ioservers} I/O server{n1}", flush = True)
            self.client.cluster(host_partition=self.partition, ndbms=self.ioservers)
            running_ioservers = 0
            while running_ioservers < self.ioservers:
                n0 = "no" if running_ioservers == 0 else str(running_ioservers)
                n1 = "s" if running_ioservers > 1 else ""
                n2 = "are" if running_ioservers > 1 else "is"
                print(f"[+] Waiting for all the I/O servers to be started ({n0} I/O server{n1} {n2} running)", flush = True)
                time.sleep(self.ioservers - running_ioservers if self.ioservers - running_ioservers > 0 else 1)
                running_ioservers = self.client.get_cluster_size()
            print("[*] All the I/O servers are running", flush = True)
        if self.container:
            self.client.submit("oph_createcontainer container=" + self.container + ";dim=time|lat|lon|rlat|rlon|plev;hierarchy=oph_time|oph_base|oph_base|oph_base|oph_base|oph_base;", on_error="skip")
        return True

    def setup(self, **config):
        # config override from config file if set
        if config != {} and config['ioservers']:
            self.ioservers = config['ioservers']
        if config != {} and config['server']:
            self.server = config['server']
        if config != {} and config['container']:
            self.container = config['container']
        if config != {} and config['project']:
            self.project = config['project']
        if config != {} and config['partition']:
            self.partition = config['partition']
        if config != {} and config['reboot']:
            self.reboot = config['reboot']
        self.client = Client(server=self.server, read_env=True, project=self.project)
        self.task.setup(self.client, **config)
        return self._load_partition()

    def teardown(self):
        if self.container:
            self.client.submit("oph_deletecontainer force=yes;container=" + self.container + ";", on_error="skip")
        if self.partition is not None and self.ioservers > 0:
            self.client.cluster(host_partition=self.partition, action="undeploy", exec_mode="sync")
            print("[+] All the I/O servers have been stopped", flush = True)

    def clear(self):
        if self.reboot:
            self.teardown()
            return self._load_partition()
        elif self.container:
            self.client.submit("oph_delete cube=[container=" + self.container + "];", on_error="skip")
        return True

    def get_info(self):
        try:
            result = []
            data = self.task.response["response"][3]["objcontent"][0]["rowvalues"]
            for task in data:
                item = { "task": task[1], "value": float(task[8]) }
                result.append(item)
            return { "process_times": result }
        except Exception:
            print("[+] Info data cannot be retrieved")
            return None
