import json
import os
import pandas as pd
import numpy as np

from IO4HPDA import IO4HPDAEnvironment
from IO4HPDA import IO4HPDAFramework

# A row of the results CSV is identified by KEY_COLUMNS; each core count in TARGET_CORES is a column.
# The writer (json_to_performance_csv) and the resume filter (run_task) both build keys with these.
KEY_COLUMNS = ["Format", "Chunk layout", "Chunk Size", "Chunk Number", "Operation", "Library"]
TARGET_CORES = [1, 2, 4, 8, 16, 32, 64]
DEFAULT_CSV = "experiment/results.csv"


def _row_key(config):
    """Key of the CSV row of an entry, as the text that the CSV holds."""
    dataset = config['dataset']
    return (
        str(dataset.get('format', 'N/A')),
        str(dataset.get('chunk_layout', 'N/A')),
        str(dataset.get('chunk_size', 'N/A')),
        str(dataset.get('chunk_number', 'N/A')),
        str(config['task'].get('name', 'N/A')),
        str(config['environment'].get('name', 'N/A')),
    )


def _csv_path(config):
    # The destination can be declared in the configuration as [global_config.output].csv,
    # which setup_from_configuration merges into every entry and stores in the results.
    return config.get('output', {}).get('csv', DEFAULT_CSV)


def _load_csv_cells(csv_path):
    """Cells of an existing results CSV as {row key: {cores: text}}, in file order.
    {} if there is no file (or it is empty); None if its header is not the one written below,
    in which case it is not ours to merge into."""
    if not os.path.exists(csv_path):
        return {}
    try:
        df = pd.read_csv(csv_path, sep=';', dtype=str, keep_default_na=False)
    except pd.errors.EmptyDataError:
        return {}
    except pd.errors.ParserError:
        return None
    if list(df.columns) != KEY_COLUMNS + [str(c) for c in TARGET_CORES]:
        return None
    cells = {}
    for _, row in df.iterrows():
        key = tuple(row[c] for c in KEY_COLUMNS)
        row_cells = cells.setdefault(key, {})
        for core in TARGET_CORES:
            if row[str(core)] != "":
                row_cells[core] = row[str(core)]
    return cells


class ESiWACEFramework(IO4HPDAFramework):
    def __init__(self, tasks: list[IO4HPDAEnvironment], name='ESiWACEFramework'):
        super().__init__(tasks, name)

    def run_task(self, iterations: int = 1):
        # [global_config.output].resume = true: an entry whose cell is already in the CSV is not run
        # again. It is dropped here, before prepare_data() and setup(), so it opens no data and
        # starts no cluster. An entry that was killed has no cell, hence it runs from scratch.
        csv_cells = {}
        pending = []
        for env in self.tasks:
            config = env.config or {}
            if config.get('output', {}).get('resume'):
                csv_path = _csv_path(config)
                if csv_path not in csv_cells:
                    csv_cells[csv_path] = _load_csv_cells(csv_path)
                    if csv_cells[csv_path] is None:
                        print(f"[!] resume: '{csv_path}' does not have the header of this framework, "
                              f"nothing is skipped", flush=True)
                cores = config['environment']['kwargs']['cores']
                cells = csv_cells[csv_path] or {}
                if cells.get(_row_key(config), {}).get(cores):
                    print(f"[=] Skip '{env.task.name}' ({_row_key(config)[0]}, {cores} cores): "
                          f"already in {csv_path}", flush=True)
                    continue
            pending.append(env)
        self.tasks = pending
        super().run_task(iterations)

    def json_to_performance_csv(self, input_path, output_filename=None):
        with open(input_path, 'r') as f:
            data = json.load(f)

        if output_filename is None:
            output_filename = DEFAULT_CSV
            if data:
                output_filename = _csv_path(data[0]['config'])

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
            index=KEY_COLUMNS,
            columns="cores",
            values="time",
            aggfunc='first'
        ).reset_index()

        for c in TARGET_CORES:
            if c not in pivot_df.columns:
                pivot_df[c] = ""

        final_columns = KEY_COLUMNS + TARGET_CORES
        pivot_df = pivot_df[final_columns]

        # If the CSV exists (an earlier run, e.g. one killed by the LSF runtime limit) keep its rows
        # and update only the cells measured by this run; new rows are appended.
        cells = _load_csv_cells(output_filename)
        if cells is None:
            print(f"[!] '{output_filename}' does not have the header of this framework: "
                  f"results not merged, file left untouched")
            return pivot_df
        for _, row in pivot_df.iterrows():
            key = tuple(str(row.loc[c]) for c in KEY_COLUMNS)
            for core in TARGET_CORES:
                value = row.loc[core]
                if not (isinstance(value, str) and value == "") and not pd.isna(value):
                    cells.setdefault(key, {})[core] = value
        merged_df = pd.DataFrame(
            [list(key) + [row_cells.get(core, "") for core in TARGET_CORES] for key, row_cells in cells.items()],
            columns=final_columns
        )

        output_dir = os.path.dirname(output_filename)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)
        # Written aside and renamed, so that a kill during the write cannot leave a truncated CSV.
        tmp_filename = output_filename + ".tmp"
        merged_df.to_csv(tmp_filename, index=False, sep=';')
        os.replace(tmp_filename, output_filename)
        print(f"[+] Dataframe generated and saved at: {output_filename}")
        return merged_df

    def _log_to_file(self):
        super()._log_to_file()
        self.json_to_performance_csv(self.log_filename)