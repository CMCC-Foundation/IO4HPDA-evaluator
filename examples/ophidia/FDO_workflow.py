#!/usr/bin/env python

import sys
if len(sys.argv) < 11:
    print("Missed arguments")
    sys.exit(1)

catalog = sys.argv[1]
collection = sys.argv[2]
filetype = sys.argv[3]
institution = sys.argv[4]
model = sys.argv[5]
experiment = sys.argv[6]
variable = sys.argv[7]
frequency = sys.argv[8]
output_path = sys.argv[9]
output_file = sys.argv[10]

import FDO
fdo = FDO.FDO(catalog)
fdo.showinfo()
query = {"collection": collection,
         "filetype": filetype",
         "query": {"cmip6:variable_id": {"eq": variable},
                   "cmip6:experiment_id": {"eq": experiment},
                   "cmip6:institution_id": {"eq": institution},
                   "cmip6:frequency": {"eq": frequency},
                   "cmip6:source_id": {"eq": model}}}

import os
os.chdir(output_path)
if output_path[-1] != "/":
    output_path = output_path + "/"

from pathlib import Path
filelist = fdo.getcollectiondata(query, Path(output_path))

filelist = list(map(output_path.__add__,filelist))
result = '\n'
result = result.join(filelist)
with open(output_file, 'w') as f:
    f.write(result + '\n')

