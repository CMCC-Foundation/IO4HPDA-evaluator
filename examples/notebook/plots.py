import pandas as pd
import numpy as np
import random
import math
import matplotlib.colors as mcolors
import matplotlib.pyplot as plt
import ipywidgets as widgets
from IPython.display import display, clear_output

SHORT_NAMES = {'Space aggregation': 'space', 'Time resample': 'time', 'All': 'All', 
               'Tropical Nights': 'tropical', 'Climate anomaly': 'anom', 'Dataset scaling': 'scaling' }

def linePlot(path, selection):
    # Filter data
    df = pd.read_csv(path,sep=";")
    library = selection.children[1]
    format = selection.children[2]
    operation = selection.children[3]
    chunking = selection.children[4]
    logScale = selection.children[5].value

    condition = pd.Series(True, index=df.index)
    chunk_cond = pd.Series(False, index=df.index)
    if library.value != "All":
        condition &= (df["Library"] == library.value)
    if format.value != "All":
        condition &= (df["Format"] == format.value) 
    if operation.value != "All":
        condition &= (df["Operation"].str.contains(operation.value, case=False, na=False))
    for c in chunking.value:
        chunk_cond |= (df["Chunk Size"] == c)
    df_filter = df[condition & chunk_cond]
    df = df_filter.sort_values("Chunk Size", key=lambda s: s.str.replace("MB", "").astype(float))

    #Extract cores from dataframe
    cores_pos = df.columns.tolist().index("1")
    
    def setPlotLine(row, pos):
        y = row.values.tolist()[cores_pos:]
        s = "solid" if row["Format"] == "NetCDF v4" else "dashed"
        lib = row["Library"]
        op = row["Operation"][:12] + "." if len(row["Operation"]) > 12 else ""
        #c = "red" if row["Operation"] == "Time resample" else "blue"
        lib = str(row["Format"]) + " - " + lib
        plt.plot(x, y, color = cols[pos], linestyle = s, linewidth=2, label = lib+" "+op+" ["+row["Chunk Size"]+"]")

    # Display plot
    plt.rcParams["figure.figsize"] = (12,6)
    plt.rcParams['figure.dpi'] = 600
    plt.rc('font', size="16")

    """from matplotlib.ticker import LogLocator, LogFormatter
    fig, ax = plt.subplots()
    ax.set_yscale('log')
    ax.yaxis.set_major_locator(LogLocator(base=10))
    ax.yaxis.set_minor_locator(LogLocator(base=10, subs=np.arange(2, 10)))
    formatter = LogFormatter(base=10, labelOnlyBase=False)
    ax.yaxis.set_major_formatter(formatter)
    ax.yaxis.set_minor_formatter(formatter)"""

    x = list(df.columns.values)[cores_pos:]

    # Get as many colors as chunk layouts
    layouts = df["Chunk Layout"].unique().tolist()
    n_col = len(layouts)
    cols = plt.cm.tab10(range(n_col))

    for index, row in df.iterrows():
        if row["Operation"] in SHORT_NAMES:
            pos = layouts.index(row["Chunk Layout"])
            setPlotLine(row, pos)

    plt.grid(visible=None, which='both', axis='both', linestyle='-', linewidth=1, alpha=0.5)
    if logScale:
        plt.yscale('log')
    plt.xlabel("Number of threads")
    plt.tick_params(axis='y', which='minor')
    plt.ylabel("Exec. time [s]")
    plt.legend(loc='upper right', title="Format - Operation")
    plt.show()

def barPlot(path, selection):
    # Filter data
    df = pd.read_csv(path,sep=";")
    library = selection.children[1]
    format = selection.children[2]
    operation = selection.children[3]
    chunking = selection.children[4]
    logScale = selection.children[5].value
    groupBy = selection.children[6].value
    cores = selection.children[7].value

    condition = pd.Series(True, index=df.index)
    chunk_cond = pd.Series(False, index=df.index)
    if library.value != "All":
        condition &= (df["Library"] == library.value)
    if format.value != "All":
        condition &= (df["Format"] == format.value) 
    if operation.value != "All":
        condition &= (df["Operation"].str.contains(operation.value, case=False, na=False))
    for c in chunking.value:
        chunk_cond |= (df["Chunk Size"] == c)
    df_filter = df[condition & chunk_cond]
    df = df_filter.sort_values("Chunk Size", key=lambda s: s.str.replace("MB", "").astype(float))

    sizes = df["Chunk Size"].unique().tolist()
    formats = df["Format"].unique().tolist()
    operations = df["Operation"].unique().tolist()
    chunks = list(dict.fromkeys(str(i) + " chunks\n size " + str(j) for i, j in zip(df["Chunk Number"], df["Chunk Size"])))

    # Display plot
    plt.rcParams["figure.figsize"] = (12,8)
    plt.rcParams['figure.dpi'] = 600
    plt.rc('font', size="16")

    def plot_groups(df, library, cores, groupBy):
        if groupBy == "Operation":
            groups = len(operations)
            bars = len(sizes) * len(formats)
            cols = plt.cm.tab10(range(len(sizes)))
        else:
            groups = len(sizes)
            bars = len(operations) * len(formats)
            cols = plt.cm.tab10(range(len(operations)))

        x = np.arange(groups)  # group positions
        width = float(1 / bars) - 0.05 
        start = -(bars / 2 - 0.5)

        for b in range(0, bars):
            f = formats[b % len(formats)]
            h = "" if f == "NetCDF v4" else "/"
            if groupBy == "Operation":
                s = sizes[int(b / len(formats))]
                g = df[(df["Library"] == library) & (df["Chunk Size"] == s) & (df["Format"] == f)][cores]
                plt.bar(x + start*width, g.values, width, label = f+" ["+s+"]", hatch=h, color=cols[int(b / len(formats))], edgecolor='black')
            else:
                o = operations[int(b / len(formats))]
                g = df[(df["Library"] == library) & (df["Operation"] == o) & (df["Format"] == f)][cores]
                op = o[:12] + "." if len(o) > 12 else ""
                plt.bar(x + start*width, g.values, width, label = f+" - "+op, hatch=h, color=cols[int(b / len(formats))], edgecolor='black')
            start += 1

        return x

    x = plot_groups(df, library.value, cores, groupBy)

    if groupBy == "Operation":
        plt.xticks(x, operations, fontsize=10)
        plt.xlabel('Operations')
    else:
        plt.xticks(x, chunks, fontsize=10)
        plt.xlabel('Chunking')

    if logScale:
        plt.yscale('log')
    plt.title(library.value + ' ' + cores + ' threads')
    plt.ylabel('Execution time [s]')
    plt.legend(loc="upper right", ncol=2, frameon=True, fancybox=True)
    plt.tight_layout(rect=[0, 0, 1, 0.85])
    plt.subplots_adjust(hspace=0.2)
    plt.show()

def selectionWidgets(path):
    # Define widgets
    df = pd.read_csv(path, sep=";")
    plotType = widgets.Dropdown(
        options=['Line Plot', 'Bar plot'],
        value = 'Line Plot',
        style={'description_width': '60px'}, 
        description='Plot Type', disabled=False,
        layout=widgets.Layout(width='200px'))

    library = widgets.Dropdown(
        options = [l for l in df["Library"].unique()],
        value = df["Library"].unique()[0],
        style={'description_width': '60px'}, 
        description='Libary', disabled=False,
        layout=widgets.Layout(width='200px'))

    format = widgets.Dropdown(
        options=[l for l in df["Format"].unique()] + ['All'],
        value = df["Format"].unique()[0],
        style={'description_width': '60px'}, 
        description='Data format', disabled=False,
        layout=widgets.Layout(width='200px'))

    operation = widgets.Dropdown(
        options=[(l, SHORT_NAMES[l]) for l in df["Operation"].unique()  if l in SHORT_NAMES] + [('All', 'All')],
        value = SHORT_NAMES[df["Operation"].unique()[0]],
        style={'description_width': '60px'}, 
        description='Operation', disabled=False,
        layout=widgets.Layout(width='200px'))

    chunking = widgets.SelectMultiple(
        options = [l for l in df["Chunk Size"].unique()],
        value = [df["Chunk Size"].unique()[0]],
        style={'description_width': '60px'}, 
        description='Chunk Size', disabled=False,
        layout=widgets.Layout(width='200px',height='70px'))

    logScale = widgets.Checkbox(
        value=False,
        description='Log Scale',
        disabled=False,
        indent=False,
        style={'description_width': '60px'}, 
        layout=widgets.Layout(width='100px'))

    groupBy = widgets.Dropdown(
        options=['Operation', 'Chunk Layout'],
        value = 'Operation',
        style={'description_width': '90px'}, 
        description='Group by', disabled=False,
        layout=widgets.Layout(width='200px'))
    
    #Extract cores from dataframe
    cores = df.columns.tolist()
    cores = cores[cores.index("1"):]

    nCores = widgets.Dropdown(
        options=cores,
        value = cores[0],
        style={'description_width': '60px'}, 
        description='Number of cores', disabled=False,
        layout=widgets.Layout(width='200px'))
    nCores.layout.display='none'

    return widgets.HBox([plotType, library, format, operation, chunking, logScale, groupBy, nCores])

def showPlots(path):
    # Display widgets and plots
    selection = selectionWidgets(path)
    out = widgets.Output()

    def update_plot(change=None):
        with out:
            clear_output(wait=True)
            if selection.children[0].value == 'Bar plot':
                selection.children[5].layout.display = 'none'
                selection.children[6].layout.display = 'block'
                selection.children[7].layout.display = 'block'
                barPlot(path, selection)
            else:
                selection.children[5].layout.display = 'block'
                selection.children[6].layout.display = 'none'
                selection.children[7].layout.display = 'none'
                linePlot(path, selection)

    for c in selection.children:
        c.observe(update_plot, names='value')

    update_plot()
    display(selection, out)