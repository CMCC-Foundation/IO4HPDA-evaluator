#!/usr/bin/env python

import sys
if len(sys.argv) < 9:
    sys.exit(1)

catalog = sys.argv[1]
institution = sys.argv[2]
model = sys.argv[3]
experiment = sys.argv[4]
variable = sys.argv[5]
frequency = sys.argv[6]
output_path = sys.argv[7]
output_file = sys.argv[8]

import os
os.chdir(output_path)

import FDO
fdo = FDO.FDO(catalog)
fdo.showinfo()
query = {"cmip6:variable_id": {"eq": variable},
         "cmip6:experiment_id": {"eq": experiement},
         "cmip6:institution_id": {"eq": institution},
         "cmip6:frequency": {"eq": frequency},
         "cmip6:source_id": {"eq": model}}

list = fdo.getcollectiondata("Ceda", query, "GET")

result = '\n'
result = result.join(list)
with open(output_file, 'w') as f:
    f.write(result + '\n')

