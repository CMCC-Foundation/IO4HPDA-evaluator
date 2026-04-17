import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import ipywidgets as widgets
from IPython.display import display, clear_output

def linePlot(path, selection):
    # Filter data
    df = pd.read_csv(path,sep=";")
    library = selection.children[0]
    format = selection.children[1]
    operation = selection.children[2]
    chunking = selection.children[3]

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
    df = df_filter.sort_values('Chunk Size')
    

    def setPlotLine(row):
        y = row.values.tolist()[7:]
        s = "solid" if row["Operation"] == "Time resample" else "dashed"
        lib = row["Library"]
        op = row["Operation"][:12] + "." if len(row["Operation"]) > 12 else ""
        c = "red" if row["Format"] == "NetCDF v4" else "blue"
        lib = str(row["Format"]) + " - " + lib
        plt.plot(x, y, color = c, linestyle = s, linewidth=2, label = lib+" "+op+" ["+row["Chunk Size"]+"]")
 
    # Display plot
    plt.rcParams["figure.figsize"] = (12,6)
    plt.rcParams['figure.dpi'] = 300
    plt.rc('font', size="16")

    x = list(df.columns.values)[7:13]

    for index, row in df.iterrows():
        if (row["Operation"] == "Space aggregation")|(row["Operation"] == "Time resample"):
            setPlotLine(row[0:13])

    plt.grid(visible=None, which='both', axis='both', linestyle='-', linewidth=1, alpha=0.5)
    #plt.yscale('log')
    plt.xlabel("Number of threads")
    plt.tick_params(axis='y', which='minor')
    plt.ylabel("Exec. time [s]")
    plt.legend(loc='upper right', title="Format - Operation")
    plt.show()

def barPlot(path, selection):
    # Filter data
    df = pd.read_csv(path,sep=";")
    library = selection.children[0].value
    format = selection.children[1]
    operation = selection.children[2]
    cores = selection.children[5].value

    chunks = ["~12800 chunks\n size 10MB", "400 chunks\n size 300MB", "125 chunks\n size ~1GB"]

    def get_group(df, library, cores):
        group1 = df[(df["Library"] == library) & (df["Operation"] == "Time resample") & (df["Format"] == "NetCDF v4")][cores]
        group2 = df[(df["Library"] == library) & (df["Operation"] == "Time resample") & (df["Format"] == "Zarr v2")][cores]
        if library == "Ophidia":
            group3 = df[(df["Library"] == library) & (df["Operation"] == "Time resample only")][cores]
        else:
            group3 = None
        group4 = df[(df["Library"] == library) & (df["Operation"] == "Space aggregation") & (df["Format"] == "NetCDF v4")][cores]
        group5 = df[(df["Library"] == library) & (df["Operation"] == "Space aggregation") & (df["Format"] == "Zarr v2")][cores]
        if library == "Ophidia":
            group6 = df[(df["Library"] == library) & (df["Operation"] == "Space aggregation only")][cores]
        else:
            group6 = None
        
        return group1, group2, group3, group4, group5, group6

    # Display plot
    plt.rcParams["figure.figsize"] = (12,8)
    plt.rcParams['figure.dpi'] = 300
    plt.rc('font', size="16")

    x = np.arange(len(chunks))  # group positions
    width = 0.18
    g1, g2, g3, g4, g5, g6 = get_group(df, library, cores)
    if g3 is not None:
        plt.bar(x - 1.5*width, g1.values-g3.values, width, label='Load by time NetCDF', color = "red", edgecolor='black')
        plt.bar(x - 1.5*width, g3.values, width, bottom=g1.values-g3.values, color = "lightcoral", edgecolor='black')
        plt.bar(x - 0.5*width, g2.values-g3.values, width, label='Load by time Zarr', color = "red", hatch="/", edgecolor='black')
        plt.bar(x - 0.5*width, g3.values, width, bottom=g2.values-g3.values, label='Time resample', color = "lightcoral", edgecolor='black')
    else:
        plt.bar(x - 1.5*width, g1.values, width, label='Load by time NetCDF', color = "red", edgecolor='black')
        plt.bar(x - 0.5*width, g2.values, width, label='Load by time Zarr', color = "red", hatch="/", edgecolor='black')
    if g6 is not None:
        plt.bar(x + 0.5*width, g4.values-g6.values, width, label='Load by grid NetCDF', color = "blue", edgecolor='black')
        plt.bar(x + 0.5*width, g6.values, width, bottom=g4.values-g6.values, color = "cornflowerblue", edgecolor='black')
        plt.bar(x + 1.5*width, g5.values-g6.values, width, label='Load by grid Zarr', color = "blue", hatch="/", edgecolor='black')
        plt.bar(x + 1.5*width, g6.values, width, bottom=g5.values-g6.values, label='Space aggreg', color = "cornflowerblue", edgecolor='black')
    else:
        plt.bar(x + 0.5*width, g4.values, width, label='Load by grid NetCDF', color = "blue", edgecolor='black')
        plt.bar(x + 1.5*width, g5.values, width, label='Load by grid Zarr', color = "blue", hatch="/", edgecolor='black')

    plt.xticks(x, chunks, fontsize=10)
    plt.title(library + ' ' + cores + ' threads')
    plt.xlabel('Chunking')
    plt.ylabel('Execution time [s]')
    plt.legend(loc="upper right", ncol=2, frameon=True, fancybox=True)
    plt.tight_layout(rect=[0, 0, 1, 0.85])
    plt.subplots_adjust(hspace=0.2)
    plt.show()

def selectionWidgets(path):
    # Define widgets
    df = pd.read_csv(path, sep=";")
    library = widgets.Dropdown(
        options = [l for l in df["Library"].unique()],
        value = df["Library"].unique()[0],
        style={'description_width': '60px'}, 
        description='Libary', disabled=False,
        layout=widgets.Layout(width='200px'))

    format = widgets.Dropdown(
        options=['NetCDF v4', 'Zarr v2', 'All'],
        value = 'Zarr v2',
        style={'description_width': '60px'}, 
        description='Data format', disabled=False,
        layout=widgets.Layout(width='200px'))

    operation = widgets.Dropdown(
        options=[('Spatial aggregation', 'space'), ('Temporal resampling', 'time'), ('All', 'All')],
        value = 'time',
        style={'description_width': '60px'}, 
        description='Operation', disabled=False,
        layout=widgets.Layout(width='200px'))

    chunking = widgets.SelectMultiple(
        options = [l for l in df["Chunk Size"].unique()],
        value = [df["Chunk Size"].unique()[0]],
        style={'description_width': '60px'}, 
        description='Chunk Size', disabled=False,
        layout=widgets.Layout(width='200px'))

    plotType = widgets.Dropdown(
        options=['Line Plot', 'Bar plot'],
        value = 'Line Plot',
        style={'description_width': '60px'}, 
        description='Plot Type', disabled=False,
        layout=widgets.Layout(width='200px'))

    nCores = widgets.Dropdown(
        options=['1', '2','4', '8','16', '32','64'],
        value = '1',
        style={'description_width': '60px'}, 
        description='Number of cores', disabled=False,
        layout=widgets.Layout(width='200px'))
    nCores.layout.display='none'

    return widgets.HBox([library, format, operation, chunking, plotType, nCores])

def showPlots(path):
    # Display widgets and plots
    selection = selectionWidgets(path)
    out = widgets.Output()

    def update_plot(change=None):
        with out:
            clear_output(wait=True)
            if selection.children[4].value == 'Bar plot':
                selection.children[3].layout.display = 'none'
                selection.children[5].layout.display = 'block'
                barPlot(path, selection)
            else:
                selection.children[3].layout.display = 'block'
                selection.children[5].layout.display = 'none'
                linePlot(path, selection)

    for c in selection.children:
        c.observe(update_plot, names='value')

    update_plot()
    display(selection, out)