import time
from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path
from .environment import IO4HPDAEnvironment
from .registry import get_class
import copy

def deep_update(base, override):
    merged = copy.deepcopy(base)
    for key, value in override.items():
        if isinstance(value, dict) and key in merged and isinstance(merged[key], dict):
            merged[key] = deep_update(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged

class IO4HPDAFramework:
    def __init__(self, tasks: list[IO4HPDAEnvironment] = [], name: str = 'Benchmark'):
        self.name = name
        self.results = []
        self.tasks = tasks
        self.log_filename = ''

    @staticmethod
    def _get_task_from_config(config, **kwargs):
        args = {}
        dataloader = None
        task = None
        env = None
        if config != {}:
            args = dict(config)
        if kwargs != {}:
            args.update(kwargs)
        if config != {} and config['dataset'] and ('loader' in config['dataset']):
            dataloader_type = config['dataset']['loader']['class']
            dataloader_kwargs = config['dataset']
            dataloader_kwargs.update(config['dataset']['loader'])
            dataloader_kwargs.pop('loader', None)
            dataloader = get_class(dataloader_type)(**dataloader_kwargs)
        if config != {} and config['task']:
            task_type = config['task']['class']
            operation = get_class(task_type)
            task_name = config['task']['name']
            task_kwargs = kwargs
            if 'kwargs' in config['task']:
                task_kwargs.update(config['task']['kwargs'])
            task = operation(name=task_name, dataloader=dataloader, **task_kwargs)
        else:
            raise ValueError("No operation set")
        if config != {} and config['environment']:
            library_type = config['environment']['class']
            library = get_class(library_type)
            env_name = config['environment']['name']
            env_kwargs = kwargs
            if 'kwargs' in config['environment']:
                env_kwargs.update(config['environment']['kwargs'])
            env = library(task, name=env_name, **env_kwargs)
        else:
            raise ValueError("No library set")
        env.config = config
        print(f"[+] Add task '{task_name}' (task type {task_type}, environment type {library_type})", flush = True)
        return env

    def setup_from_configuration(self, configs = [], **kwargs):
        print(f"[*] Load configuration...", flush = True)
        if isinstance(configs, str) or isinstance(configs, Path):
            with open(configs, "rb") as f:
                try:
                    import tomllib
                    data = tomllib.load(f)
                except ImportError:
                    import tomli
                    data = tomli.load(f)
        elif isinstance(configs, dict):
            data = configs
        else:
            raise TypeError(
                f"'configs' must be a path or a parsed configuration dict, "
                f"got {type(configs).__name__}"
            )
        configs = data.get('configs', [])
        global_config = data.get('global_config', {})
        configs = [deep_update(global_config, config) for config in configs]
        print(f"[*] Configuration loaded", flush = True)

        print(f"[*] Scanning for tasks...", flush = True)
        for config in configs:
            env = self._get_task_from_config(config, **kwargs)
            if env:
                self.tasks.append(env)
        print(f"[*] Scanning completed", flush = True)

    def run_task(self, iterations: int = 1):
        for task in self.tasks:
            nn = "s" if iterations > 1 else ""
            print(f"[*] Start task '{task.task.name}' over '{task.name}' ({iterations} iteration{nn})", flush = True)

            task.prepare_data()

            res = task.setup()
            if not res:
                task.teardown()
                break
            
            task_metrics = []
            
            for i in range(iterations):

                j = i + 1
                print(f"[+] Iteration {j} out of {iterations}...", flush = True)

                running_time = -time.perf_counter_ns()
                
                task.run()

                running_time  += time.perf_counter_ns()

                print(f"[+] Iteration {j} completed in {running_time / 10**9} s", flush = True)

                task_info = task.get_info()
                task_metrics.append({
                    "iteration": j,
                    "running_time_sec": running_time / 10**9,
                    "info": task_info if task_info else {}
                })

                if j < iterations:
                    res = task.clear()
                else:
                    res = True
                if not res:
                    break

            print(f"[+] Task {task.task.name} completed")
            print(f"[*] Cleaning up", flush = True)
            task.teardown()
            print(f"[+] Clean-up completed", flush = True)

            final_res = {
                "benchmark_name": self.name,
                "environment": task.name,
                "task": task.task.name,
                "timestamp": datetime.now().isoformat(),
                "results": task_metrics,
                "config": task.config if task.config else {}
            }
            self.results.append(final_res)
            self._log_to_file()

            if not res:
                break

    def run_matrix_benchmark(self, iterations: int = 1, configs = [], **kwargs):
        self.setup_from_configuration(configs=configs, **kwargs)
        self.run_task(iterations)

    def _log_to_file(self):
        if self.log_filename == "":
            self.log_filename = f"bench_{self.name}_{datetime.now().isoformat()}.json"
        with open(self.log_filename, 'w') as f:
            json.dump(self.results, f, indent=4)
        print(f"[+] Results stored in {self.log_filename}")
