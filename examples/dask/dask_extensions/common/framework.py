import json
import os
import pandas as pd
import numpy as np

from IO4HPDA import IO4HPDAEnvironment
from IO4HPDA import IO4HPDAFramework

class ESiWACEFramework(IO4HPDAFramework):
    def __init__(self, tasks: list[IO4HPDAEnvironment], name='ESiWACEFramework'):
        super().__init__(tasks, name)

    def json_to_performance_csv(self, input_path, output_filename=None):
        with open(input_path, 'r') as f:
            data = json.load(f)

        # The destination can be declared in the configuration as [global_config.output].csv,
        # which setup_from_configuration merges into every entry and stores in the results.
        if output_filename is None:
            output_filename = "experiment/results.csv"
            if data:
                output_filename = data[0]['config'].get('output', {}).get('csv', output_filename)

        rows = []

        for entry in data:
            format = entry['config']['dataset'].get('format', 'N/A')

            times = [r['running_time_sec'] for r in entry['results']]
            avg_time = np.mean(times) if times else 0

            n_cores = entry['config']['environment']['kwargs']['cores']

            rows.append({
                "Format": format,
                "Chunk layout": entry['config']['dataset'].get('chunk_layout', 'N/A'),
                "Chunk Size": entry['config']['dataset'].get('chunk_size', 'N/A'),
                "Chunk Number": entry['config']['dataset'].get('chunk_number', 'N/A'),
                "cores": n_cores,
                "time": avg_time,
                "Operation": entry['config']['task'].get('name', 'N/A'),
                "Library": entry['config']['environment'].get('name', 'N/A')
            })

        df = pd.DataFrame(rows)

        pivot_df = df.pivot_table(
            index=["Format", "Chunk layout", "Chunk Size", "Chunk Number", "Operation", "Library"],
            columns="cores",
            values="time",
            aggfunc='first'
        ).reset_index()

        target_cores = [1, 2, 4, 8, 16, 32, 64]
        for c in target_cores:
            if c not in pivot_df.columns:
                pivot_df[c] = ""

        final_columns = ["Format", "Chunk layout", "Chunk Size", "Chunk Number", "Operation", "Library"] + target_cores
        pivot_df = pivot_df[final_columns]

        output_dir = os.path.dirname(output_filename)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)
        pivot_df.to_csv(output_filename, index=False, sep=';')
        print(f"[+] Dataframe generated and saved at: {output_filename}")
        return pivot_df

    def _log_to_file(self):
        super()._log_to_file()
        self.json_to_performance_csv(self.log_filename)