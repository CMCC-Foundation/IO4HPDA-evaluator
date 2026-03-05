import time
from datetime import datetime
import json
from pathlib import Path
from .environment import IO4HPDAEnvironment

class IO4HPDAFramework:
    
    def __init__(self, tasks: list[IO4HPDAEnvironment] = [], name: str = 'Benchmark'):
        self.name = name
        self.results = []
        self.tasks = tasks
        self.log_filename = ''

    @staticmethod
    def _get_task_from_config(config, input_dataset: str = None, name: str = None, **kwargs):
        import IO4HPDA
        args = {}
        task = None
        env = None
        if config != {}:
            args = dict(config)
        if kwargs != {}:
            args.update(kwargs)
        if input_dataset is None:
            input_dataset = config['input_dataset']
        if config != {} and config['operation']:
            task_type = config['operation']
            operation = eval(task_type, vars(IO4HPDA))
            task = operation(input_dataset, **args)
        else:
            raise ValueError("No operation set")
        if config != {} and config['library']:
            library_type = config['library']
            library = eval(library_type, vars(IO4HPDA))
            if not name:
                name = task_type
            env = library(task, name=name, **args)
        else:
            raise ValueError("No library set")
        env.config = config
        print(f"[+] Add task '{name}' (type {task_type}, library {library_type})")
        return env

    def setup_from_configuration(self, input_dataset: str = None, configs = [], **kwargs):
        print(f"[*] Load configuration...")
        if isinstance(configs, str) or isinstance(configs, Path):
            with open(configs, "rb") as f:
                try:
                    import tomllib
                    data = tomllib.load(f)
                except ImportError:
                    import tomli
                    data = tomli.load(f)
            configs = data.get('configs', [])
        print(f"[*] Configuration loaded")

        print(f"[*] Scanning for tasks...")
        for config in configs:
            env = self._get_task_from_config(config, input_dataset, **kwargs)
            if env:
                self.tasks.append(env)
        print(f"[*] Scanning completed")

    def run_task(self, iterations: int = 1):
        for task in self.tasks:
            nn = "s" if iterations > 1 else ""
            print(f"[*] Start task {task.name} ({iterations} iteration{nn})")
            
            task.setup()
            
            task_metrics = []
            
            for i in range(iterations):

                running_time = -time.perf_counter_ns()
                
                task.run()

                running_time  += time.perf_counter_ns()

                task_info = task.get_info()
                task_metrics.append({
                    "iteration": i + 1,
                    "running_time_sec": running_time / 10**9,
                    "info": task_info if task_info else {}
                })

            print(f"[+] Task {task.name} completed")
            print(f"[*] Cleaning up")
            task.teardown()
            print(f"[+] Clean-up completed")

            final_res = {
                "benchmark_name": self.name,
                "task_name": task.name,
                "timestamp": datetime.now().isoformat(),
                "results": task_metrics,
                "config": task.config if task.config else {}
            }
            self.results.append(final_res)
            self._log_to_file()

    def run_matrix_benchmark(self, iterations: int = 1, configs = [], **kwargs):
        self.setup_from_configuration(self, configs=configs, **kwargs)
        self.run_task(iterations)

    def _log_to_file(self):
        self.log_filename = f"bench_{self.name}_{datetime.now().isoformat()}.json"
        with open(self.log_filename, 'w') as f:
            json.dump(self.results, f, indent=4)
        print(f"[+] Results stored in {self.log_filename}")
