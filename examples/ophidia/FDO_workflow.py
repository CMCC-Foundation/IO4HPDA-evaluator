#!/usr/bin/env python

# Exammple: ~/python/3.10.9/bin/python FDO_workflow.py "cmip6" "nc" "CMCC" "CMCC-ESM2" "ssp245" "tasmin" "day" 0 /data/fdo "pid:21.T14995/bc915619-6220-4c01-aa64-0047c1026bae" /data/fdo/filelist.txt show

import sys
if len(sys.argv) < 11:
    print("Missed arguments (" + str(len(sys.argv)) + " given)")
    sys.exit(1)

collection = sys.argv[1]
filetype = sys.argv[2]
institution = sys.argv[3]
model = sys.argv[4]
experiment = sys.argv[5]
variable = sys.argv[6]
frequency = sys.argv[7]
max_items = int(sys.argv[8])
output_path = sys.argv[9]
catalog = sys.argv[10]
output_file = sys.argv[11]
show = len(sys.argv) > 12

if catalog.startswith("pid:") in catalog:
    catalog = catalog[4:]

import FDO
fdo = FDO.FDO(catalog)
fdo.showinfo()
query = {"collection": collection,
         "filetype": filetype,
         "query": {"cmip6:variable_id": {"eq": variable},
                   "cmip6:experiment_id": {"eq": experiment},
                   "cmip6:institution_id": {"eq": institution},
                   "cmip6:frequency": {"eq": frequency},
                   "cmip6:source_id": {"eq": model}}}

import os
os.chdir(output_path)
if output_path[-1] != "/":
    output_path = output_path + "/"

if show:
    filelist = fdo.showcollectiondata(query)
else:
    from pathlib import Path
    filelist = fdo.getcollectiondata(query, Path(output_path))

if max_items > 0 and len(filelist) > max_items:
    filelist = filelist[:max_items]

if show:
    print("\n".join(str(p) for p in filelist) + "\n")
elif filetype == "zarr":
    tmp = []
    for p in filelist:
        tmp.append("file://" + str(p) + "#mode=zarr")
    filelist = tmp

with open(output_file, "w") as f:
    f.write("\n".join(str(p) for p in filelist) + "\n")

