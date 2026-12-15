#!/usr/bin/env python

# Example: ./FDO_workflow.py 'cmip6' 'nc' 'CMCC-ESM2' 'ssp245' 'tasmin' 'day' 0 /data/fdo 'catalog:21.T14995/bc915619-6220-4c01-aa64-0047c1026bae' /data/fdo/filelist.txt show
# Example: ./FDO_workflow.py '{"collection": "cmip6", "filetype": "nc", "query": {"cmip6:variable_id": {"eq": "tasmin"}, "cmip6:experiment_id": {"eq": "ssp245"}, "cmip6:institution_id": {"eq": "CMCC"}, "cmip6:frequency": {"eq": "day"}, "cmip6:source_id": {"eq": "CMCC-ESM2"}}}' 0 /data/fdo 'catalog:21.T14995/bc915619-6220-4c01-aa64-0047c1026bae' /data/fdo/filelist.txt show

import sys
if len(sys.argv) == 6 or len(sys.argv) == 7:
    query = sys.argv[1]
    max_items = int(sys.argv[2])
    output_path = sys.argv[3]
    catalog = sys.argv[4]
    output_file = sys.argv[5]
    show = len(sys.argv) > 6
    import json
    try:
        query = json.loads(query)
    except json.JSONDecodeError as e:
        print(f"Error decoding JSON: {e}")
        sys.exit(1)
    filetype = query["filetype"]
elif len(sys.argv) >= 10:
    collection = sys.argv[1]
    filetype = sys.argv[2]
    model = sys.argv[3]
    experiment = sys.argv[4]
    variable = sys.argv[5]
    frequency = sys.argv[6]
    max_items = int(sys.argv[7])
    output_path = sys.argv[8]
    catalog = sys.argv[9]
    output_file = sys.argv[10]
    show = len(sys.argv) > 11
    query = {"collection": collection,
             "filetype": filetype,
             "query": {"cmip6:variable_id": {"eq": variable},
                       "cmip6:experiment_id": {"eq": experiment},
                       "cmip6:frequency": {"eq": frequency},
                       "cmip6:source_id": {"eq": model}}}
else:
    print("Missed arguments (" + str(len(sys.argv)) + " given)")
    sys.exit(1)

if catalog.startswith("catalog:"):
    catalog = catalog[8:]

import os, certifi
os.environ["REQUESTS_CA_BUNDLE"] = certifi.where()
os.environ["SSL_CERT_FILE"] = certifi.where()

import FDO
fdo = FDO.FDO(catalog)
fdo.showinfo()

if show:
    filelist = fdo.showcollectiondata(query)
    print(f"Found {len(filelist)} files")
else:
    os.chdir(output_path)
    if output_path[-1] != "/":
        output_path = output_path + "/"
    from pathlib import Path
    filelist = fdo.getcollectiondata(query, Path(output_path))
    print(f"Downloaded {len(filelist)} files")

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

