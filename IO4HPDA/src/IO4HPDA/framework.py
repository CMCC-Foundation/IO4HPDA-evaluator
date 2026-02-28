
import time
from datetime import datetime
import json
from pathlib import Path
from .environment import IO4HPDAEnvironment
class IO4HPDAFramework:
    
    def __init__(self, tasks: list[IO4HPDAEnvironment], name='Benchmark'):
        self.name = name
        self.results = []
        self.tasks = tasks
        self.log_filename = ''
    
    def run_task(self, iterations=1):
        for t in self.tasks:
            nn = "s" if iterations > 1 else ""
            print(f"[*] Start Benchmark: {t.name} ({iterations} iteration{nn})")
            
            t.setup()
            
            task_metrics = []
            
            for i in range(iterations):

                running_time = -time.perf_counter_ns()
                
                t.run()

                running_time  += time.perf_counter_ns()
                task_metrics.append({
                    "iteration": i + 1,
                    "running_time_sec": running_time / 10**9,
                })

            print(f"[+] Benchmark {t.name} completed")
            print(f"[*] Cleaning up")
            t.teardown()
            print(f"[+] Clean-up completed")

            final_res = {
                "benchmark_name": self.name,
                "task_name": t.name,
                "timestamp": datetime.now().isoformat(),
                "results": task_metrics
            }
            self.results.append(final_res)
            self._log_to_file()

    def run_matrix_benchmark(self, iterations=1, configs=[]):
        
        if isinstance(configs, str) or isinstance(configs, Path):
            with open(configs, "rb") as f:
                try:
                    import tomllib
                    data = tomllib.load(f)
                except ImportError:
                    import tomli
                    data = tomli.load(f)
            configs = data.get('configs', [])

        for task in self.tasks:
            for config in configs:
                nn = "s" if iterations > 1 else ""
                print(f"[*] Starting Benchmark: {task.name} ({iterations} iteration{nn}) with config {config}")
                task.setup(**config)
                task_metrics = []
            
                for i in range(iterations):

                    running_time = -time.perf_counter_ns()
                    
                    task.run()

                    running_time  += time.perf_counter_ns()
                    task_metrics.append({
                        "iteration": i + 1,
                        "running_time_sec": running_time / 10**9,
                    })

                print(f"[+] Benchmark {task.name} completed")
                print(f"[*] Cleaning up")
                task.teardown()
                print(f"[+] Clean-up completed")

                final_res = {
                    "benchmark_name": self.name,
                    "task_name": task.name,
                    "timestamp": datetime.now().isoformat(),
                    "results": task_metrics,
                    "config": config
                }
                self.results.append(final_res)
                self._log_to_file()

    def _log_to_file(self):
        self.log_filename = f"bench_{self.name}_{datetime.now().isoformat()}.json"
        with open(self.log_filename, 'w') as f:
            json.dump(self.results, f, indent=4)
        print(f"[+] Results stored at: {self.log_filename}")
