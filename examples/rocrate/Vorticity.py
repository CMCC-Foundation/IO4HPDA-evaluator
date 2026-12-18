# ======================================================================
# Cella 1 (markdown)
# ======================================================================
# Set the authorization parameters

# ======================================================================
# Cella 2 (codice)
# ======================================================================
yprov_token = "..."
zenodo_token = "..."

# ======================================================================
# Cella 3 (markdown)
# ======================================================================
# Set the parameters of experiment and of Ophidia platform

# ======================================================================
# Cella 4 (codice)
# ======================================================================
# Input parameters
workflow_name = "Vorticity"
catalog = "21.T14995/bc915619-6220-4c01-aa64-0047c1026bae"
collection = "cmip6"
filetype = "nc"
model = "CMCC-ESM2"
experiment = "ssp245"
frequency = "day"
args_val = [catalog, model, experiment] # User arguments

# ======================================================================
# Cella 5 (codice)
# ======================================================================
# System parameters
server = "127.0.0.1"
project = "project"
partition = "mypartition"
ioservers = 1
cores = 1
threads = 1
frags = 1
container = "container"
exec_mode = "async"
monitoring_frequency = 10 # seconds
build_provenance = True
display = False
check_experiment_type = True
publish_provenance = False
create_crate = True
crate_compressed = True
publish_on_zenodo = False
check_crate = True
yprov_endpoint = "https://yprovstore.cmcc.it/"
zenodo_endpoint = 'https://zenodo.org/api/deposit/depositions'

# ======================================================================
# Cella 6 (codice)
# ======================================================================
# Paths
import os, certifi
os.environ["REQUESTS_CA_BUNDLE"] = certifi.where()
os.environ["SSL_CERT_FILE"] = certifi.where()
script_path = os.getcwd()
if script_path[-1] != "/":
    script_path = script_path + "/"
input_path = script_path + "input/"
output_path = script_path + "output/"
crate_path = script_path + "crate/"

# ======================================================================
# Cella 7 (codice)
# ======================================================================
# Scripts and files
FDO_workflow = script_path + "FDO_workflow.py"
regrid_script = script_path + "regrid.sh"
merge_script = script_path + "merge.sh"
input_filelist = input_path + "filelist.txt"
workflow_definition = input_path + workflow_name + ".json"
provenance_document = output_path + workflow_name + "_prov.json"
crate_object = script_path + "crate.zip"

# ======================================================================
# Cella 8 (codice)
# ======================================================================
# Internal parameters / constants
output_variable1 = "msl"
output_variable2 = "vo_10m" # "vo_850hPa"
lat_range = "0:70" # 0:70
lon_range = "100:320" # 100:320
plev_name = "plev"
plev_type = "float"
new_grid = "r220x70" # r220x70
eq_radius = "6378137" # m
pol_radius = "6356752" # m
measures = ["psl", "uas", "vas"] # ["psl", "ua", "va"]

# ======================================================================
# Cella 9 (markdown)
# ======================================================================
# Import the libraries

# ======================================================================
# Cella 10 (codice)
# ======================================================================
import time
import requests
import json
import zipfile
from pathlib import Path
from pyophidia import Client, Cube, Task, Experiment, Workflow
import FDO
from hpda_crate import *

# ======================================================================
# Cella 11 (markdown)
# ======================================================================
# Define the experiment

# ======================================================================
# Cella 12 (codice)
# ======================================================================
# Select experiment type based on input data struct
if check_experiment_type:
    query = [collection, filetype, model, experiment, "psl", frequency]
    fdo = FDO.FDO(catalog)
    query_ext = {"collection": query[0],
             "filetype": query[1],
             "query": {"cmip6:source_id": {"eq": query[2]},
                       "cmip6:experiment_id": {"eq": query[3]},
                       "cmip6:frequency": {"eq": query[5]},
                       "cmip6:variable_id": {"eq": measures[0]}}}
    print("⏫ Get sea level pressure file list...", flush = True)
    psl_filelist = fdo.showcollectiondata(query_ext)
    if len(psl_filelist) == 0:
        print("⛔ Sea level pressure unfound")
    query_ext = {"collection": query[0],
             "filetype": query[1],
             "query": {"cmip6:source_id": {"eq": query[2]},
                       "cmip6:experiment_id": {"eq": query[3]},
                       "cmip6:frequency": {"eq": query[5]},
                       "cmip6:variable_id": {"eq": measures[1]}}}
    print("⏫ Get wind speed file list...", flush = True)
    u_filelist = fdo.showcollectiondata(query_ext)
    if len(u_filelist) == 0:
        print("⛔ Wind speed components unfound")
    struct_is_equal = len(psl_filelist) == len(u_filelist)
    print(f"✅ Experiment type ok: consider {len(psl_filelist)} for sea level pressure and {len(u_filelist)} files for wind speed")
else:
    struct_is_equal = True

# ======================================================================
# Cella 13 (markdown)
# ======================================================================
# Set workflow arguments

# ======================================================================
# Cella 14 (codice)
# ======================================================================
user_catalog = "$1"
user_model = "$2"
user_experiment = "$3"

# Initial query (for latitude)
query = [collection, filetype, user_model, user_experiment, "psl", frequency]

# ======================================================================
# Cella 15 (markdown)
# ======================================================================
# Create the experiment

# ======================================================================
# Cella 16 (codice)
# ======================================================================
exp = Experiment(name=workflow_name,
            author="CMCC",
            abstract="This workflow evaluate the wind vorticity dv/dlon - du/dlat given the wind components u and v by using PyOphidia: $1 is the input catalog, $2 is the model, $3 is the experiment",
            exec_mode="sync",
            host_partition=partition,
            nthreads=str(threads),
            ncores=str(cores),
            on_exit="oph_fastdelete")

t1_lat = exp.newTask(name="Get latitude",
            type="discovery",
            operator=FDO_workflow,
            arguments={"args": " ".join(query) + " 1 " + input_path, "input": user_catalog, "output": input_filelist + ".lat"})

query[4] = measures[0]
t1_psl = exp.newTask(name="Get PSL",
            type="discovery",
            operator=FDO_workflow,
            arguments={"args": " ".join(query) + " 0 " + input_path, "input": user_catalog, "output": input_filelist + "." + query[4]},
            dependencies={t1_lat:''})
t1_psl_list = exp.newTask(name="Get PSL file list",
            operator="oph_set",
            arguments={"key": "psl_filelist"},
            dependencies={t1_psl:'value'})

query[4] = measures[1]
t1_u = exp.newTask(name="Get U",
            type="discovery",
            operator=FDO_workflow,
            arguments={"args": " ".join(query) + " 0 " + input_path, "input": user_catalog, "output": input_filelist + "." + query[4]})
t1_u_list = exp.newTask(name="Get U file list",
            operator="oph_set",
            arguments={"key": "u_filelist"},
            dependencies={t1_u:'value'})

query[4] = measures[2]
t1_v = exp.newTask(name="Get V",
            type="discovery",
            operator=FDO_workflow,
            arguments={"args": " ".join(query) + " 0 " + input_path, "input": user_catalog, "output": input_filelist + "." + query[4]})
t1_v_list = exp.newTask(name="Get V file list",
            operator="oph_set",
            arguments={"key": "v_filelist"},
            dependencies={t1_v:'value'})

t2 = exp.newTask(name="Import latitude",
            operator="oph_importnc2",
            arguments={"imp_dim": "lat", "measure": "lat", "container": container, "nfrag": "1", "nhost": "1", "subset_dims": "lat", "subset_filter": lat_range, "subset_type": "coord"},
            dependencies={t1_lat:'input'})

t3a = exp.newTask(name="Change unit of latitude",
            operator="oph_apply",
            arguments={"query": "oph_matheval('oph_double','oph_float',measure,'pi*x/180')"},
            dependencies={t2:'cube'})

t3b = exp.newTask(name="Evaluate radius factor",
            operator="oph_apply",
            arguments={"query": "oph_matheval(measure,'sqrt((("+eq_radius+"^2*cos(x))^2+("+pol_radius+"^2*sin(x))^2)/(("+eq_radius+"*cos(x))^2+("+pol_radius+"*sin(x))^2))*pi/180')", "measure_type": "auto"},
            dependencies={t3a:'cube'})

t3c = exp.newTask(name="Evaluate latitude factor",
            operator="oph_apply",
            arguments={"query": "oph_matheval(measure,'sqrt((("+eq_radius+"^2*cos(x))^2+("+pol_radius+"^2*sin(x))^2)/(("+eq_radius+"*cos(x))^2+("+pol_radius+"*sin(x))^2))*pi/180*cos(x)')", "measure_type": "auto"},
            dependencies={t3a:'cube'})

if struct_is_equal:

    t4 = exp.newTask(name="Iterate on time",
            operator="oph_for",
            arguments={"parallel": "yes", "key": "source", "input": "@{psl_filelist}"},
            dependencies={t1_psl_list:'', t1_u_list:'', t1_v_list:''})

    tp1 = exp.newTask(name="Import PSL",
            operator="oph_importnc2",
            arguments={"imp_dim": "lat", "measure": measures[0], "input": "@{psl_filelist_&{source}}", "container": container, "nfrag": str(frags), "subset_dims": "lat|lon", "subset_filter": lat_range + "|" + lon_range, "subset_type": "coord"},
            dependencies={t4:''})

else:

    t4 = exp.newTask(name="Set source",
            operator="oph_set",
            arguments={"key": "source", "value": "@{psl_filelist_1}"},
            dependencies={t1_psl_list:''})

    tp1 = exp.newTask(name="Import PSL",
            operator="oph_importncs",
            arguments={"imp_dim": "lat", "measure": measures[0], "input": "@{psl_filelist}", "container": container, "nfrag": str(frags), "subset_dims": "lat|lon", "subset_filter": lat_range + "|" + lon_range, "subset_type": "coord"},
            dependencies={t4:''})

tp2 = exp.newTask(name="Rename measure",
            operator="oph_apply",
            arguments={"measure": output_variable1},
            dependencies={tp1:'cube'})

tp3 = exp.newTask(name="Export PSL",
            operator="oph_exportnc2",
            arguments={"output": output_path + "psl@{source_file+3}", "force": "yes"},
            dependencies={tp2:'cube'})

tp4 = exp.newTask(name="Regrid PSL",
            operator="oph_generic",
            arguments={"command": regrid_script, "output": output_path + "regridded_psl@{source_file+3}", "args": lat_range + " " + lon_range + " " + new_grid},
            dependencies={tp3:'input'})

if struct_is_equal:

    tu1 = exp.newTask(name="Import U",
            operator="oph_importnc2",
            arguments={"imp_dim": "lat", "measure": measures[1], "input": "@{u_filelist_&{source}}", "container": container, "nfrag": str(frags), "subset_dims": plev_name + "|lat|lon", "subset_filter": "85000|" + lat_range + "|" + lon_range, "subset_type": "coord"},
            #arguments={"imp_dim": "lat", "measure": measures[1], "input": "@{u_filelist_&{source}}", "container": container, "nfrag": str(frags), "subset_dims": "lat|lon", "subset_filter": lat_range + "|" + lon_range, "subset_type": "coord"},
            dependencies={t4:''})

else:

    tu1 = exp.newTask(name="Import U",
            operator="oph_importncs",
            arguments={"imp_dim": "lat", "measure": measures[1], "input": "@{u_filelist}", "container": container, "nfrag": str(frags), "subset_dims": plev_name + "|lat|lon", "subset_filter": "85000|" + lat_range + "|" + lon_range, "subset_type": "coord"},
            #arguments={"imp_dim": "lat", "measure": measures[1], "input": "@{u_filelist}", "container": container, "nfrag": str(frags), "subset_dims": "lat|lon", "subset_filter": lat_range + "|" + lon_range, "subset_type": "coord"},
            dependencies={t1_u_list:''})

tu1b = exp.newTask(name="Put radius factor",
            operator="oph_intercube",
            arguments={ "operation": "div", "cube2_is_array": "yes" },
            dependencies={tu1:'cube', t3b:'cube2'})

tu2 = exp.newTask(name="Evaluate du/dlat",
            operator="oph_apply",
            arguments={"query": "oph_gsl_spline(measure,dimension,dimension,1)", "measure_type": "auto"},
            dependencies={tu1b:'cube'})

tu3 = exp.newTask(name="Rollup U",
            operator="oph_rollup",
            arguments={},
            dependencies={tu2:'cube'})

tu4 = exp.newTask(name="Permute U",
            operator="oph_permute",
            arguments={"dim_pos": "2,1"},
            dependencies={tu3:'cube'})

if struct_is_equal:

    tv1 = exp.newTask(name="Import V",
            operator="oph_importnc2",
            arguments={"imp_dim": "lon", "measure": measures[2], "input": "@{v_filelist_&{source}}", "container": container, "nfrag": str(frags), "subset_dims": plev_name + "|lat|lon", "subset_filter": "85000|" + lat_range + "|" + lon_range, "subset_type": "coord"},
            #arguments={"imp_dim": "lon", "measure": measures[2], "input": "@{v_filelist_&{source}}", "container": container, "nfrag": str(frags), "subset_dims": "lat|lon", "subset_filter": lat_range + "|" + lon_range, "subset_type": "coord"},
            dependencies={t4:''})

else:

    tv1 = exp.newTask(name="Import V",
            operator="oph_importncs",
            arguments={"imp_dim": "lon", "measure": measures[2], "input": "@{v_filelist}", "container": container, "nfrag": str(frags), "subset_dims": plev_name + "|lat|lon", "subset_filter": "85000|" + lat_range + "|" + lon_range, "subset_type": "coord"},
            #arguments={"imp_dim": "lon", "measure": measures[2], "input": "@{v_filelist}", "container": container, "nfrag": str(frags), "subset_dims": "lat|lon", "subset_filter": lat_range + "|" + lon_range, "subset_type": "coord"},
            dependencies={t1_v_list:''})

tv2 = exp.newTask(name="Evaluate dv/dlon",
            operator="oph_apply",
            arguments={"query": "oph_gsl_spline(measure,dimension,dimension,1)", "measure_type": "auto"},
            dependencies={tv1:'cube'})

tv3 = exp.newTask(name="Rollup V",
            operator="oph_rollup",
            arguments={},
            dependencies={tv2:'cube'})

tv4 = exp.newTask(name="Put latitude factor",
            operator="oph_intercube",
            arguments={ "operation": "div", "cube2_is_array": "yes", "extension_type": "interlace" },
            dependencies={tv3:'cube', t3c:'cube2'})

t5 = exp.newTask(name="Evaluate vorticity",
            operator="oph_intercube",
            arguments={ "measure": output_variable2 },
            dependencies={tv4:'cube', tu4:'cube2'})

t6 = exp.newTask(name="Delete metadata",
            operator="oph_metadata",
            arguments={ "mode": "delete", "variable": output_variable2, "metadata_key": "comment" },
            on_error="skip",
            dependencies={t5:'cube'})

t7 = exp.newTask(name="Update metadata",
            operator="oph_metadata",
            arguments={ "mode": "update", "variable": output_variable2, "metadata_key": "standard_name|long_name|units", "metadata_value": "atmosphere_relative_vorticity|Vorticity (relative)|s**-1", "force": "yes" },
            dependencies={t6:'cube'})

t8 = exp.newTask(name="Export VO",
            operator="oph_exportnc2",
            arguments={"output": output_path + "vo@{source_file+3}", "force": "yes"},
            dependencies={t7:'cube'})

t9 = exp.newTask(name="Regrid VO",
            operator="oph_generic",
            arguments={"command": regrid_script, "output": output_path + "regridded_vo@{source_file+3}", "args": lat_range + " " + lon_range + " " + new_grid},
            dependencies={t8:'input'})

t10 = exp.newTask(name="Merge outputs",
            operator="oph_generic",
            arguments={"command": merge_script, "output": output_path + ("both@{source_file+3}" if struct_is_equal else workflow_name + ".nc"), "args": output_variable1},
            dependencies={tp4:'input', t9:'input'})

if struct_is_equal:

    t11 = exp.newTask(name="End iteration",
            operator="oph_endfor",
            arguments={},
            dependencies={t10:'input'})

    t12 = exp.newTask(name="Zip outputs",
            operator="oph_generic",
            arguments={"command": "zip -m " + output_path + workflow_name + ".zip", "output": output_path + workflow_name + ".zip", "append": "no"},
            dependencies={t11:'input'})

workflow_output = output_path + (workflow_name + ".zip" if struct_is_equal else workflow_name + ".nc")
print("✅ Experiment created")

# ======================================================================
# Cella 17 (markdown)
# ======================================================================
# Plot the experiment graph

# ======================================================================
# Cella 18 (codice)
# ======================================================================
print("✅ Experiment validity: " + str(exp.check(display = display)))

# ======================================================================
# Cella 19 (markdown)
# ======================================================================
# Save the experiment

# ======================================================================
# Cella 20 (codice)
# ======================================================================
print(f"Saving workflow to {workflow_definition}...", flush = True)
try:
    import json
    out_file = open(workflow_definition, "w")
    json.dump(exp.workflow_to_json(), out_file, indent = 4)
    out_file.close()
    print("✅ Experiment saved", flush = True)
except ImportError:
    print("⛔ json is not installed, experiment cannot be saved")

# ======================================================================
# Cella 21 (markdown)
# ======================================================================
# Set up the environment

# ======================================================================
# Cella 22 (codice)
# ======================================================================
client = Client(server=server, read_env=True, project=project)
Cube.setclient(client)
Workflow.setclient(client)
workflow = Workflow(exp)
print("✅ Client ready")

# ======================================================================
# Cella 23 (codice)
# ======================================================================
print('🏷️ Setting up the environment...', flush = True)
n1 = "s" if ioservers > 1 else ""
n2 = "ve" if ioservers > 1 else "s"
if partition is not None and ioservers > 0:
    Cube.cluster(action = "deploy", host_partition = partition, nhost = ioservers, exec_mode = "async")
    print(f"✅ {ioservers} I/O server{n1} ha{n2} been started", flush = True)
if container:
    client.submit("oph_createcontainer container=" + container + ";dim=time|lat|lon|rlat|rlon|plev;hierarchy=oph_time|oph_base|oph_base|oph_base|oph_base|oph_base;", on_error="skip")
print("✅ Environment ready")

# ======================================================================
# Cella 24 (markdown)
# ======================================================================
# Submit the workflow

# ======================================================================
# Cella 25 (codice)
# ======================================================================
if args_val is None:
    wid = workflow.submit(exec_mode = exec_mode)
else:
    wid = workflow.submit(*(args_val), exec_mode = exec_mode)
if exec_mode == "async":
    print(f"⏫ Workflow submitted ({wid})")
else:
    print(f"✅ Workflow completed ({wid})")

# ======================================================================
# Cella 26 (markdown)
# ======================================================================
# Monitor the workflow

# ======================================================================
# Cella 27 (codice)
# ======================================================================
# %reload_ext autoreload
# %autoreload 2
workflow_status = workflow.monitor(frequency = monitoring_frequency, iterative = True, display = display)
if exec_mode == "async":
    print(f"✅ Workflow completed ({wid})")

# ======================================================================
# Cella 28 (markdown)
# ======================================================================
# Build the provenance

# ======================================================================
# Cella 29 (codice)
# ======================================================================
def publish_yprov_from_file(name: str = None, filename: str = None, yprov_endpoint: str = None, yprov_token: str = None):
    if filename is None or yprov_endpoint is None or yprov_token is None:
        print("⛔ yProv parameters are not given, provenance publication is not allowed")
        return None
    try:
        from pathlib import Path
    except ImportError:
        print("⛔ Path is not installed, provenance publication is not allowed")
    try:
        file_path = Path(filename)
    except:
        print(f"⛔ Unknow input file '{filename}', provenance publication is not allowed")
        return None
    original = file_path.read_bytes()
    if not original:
        print(f"⛔ Input file '{filename}' is not compliant, provenance publication is not allowed")
        return None
    try:
        import requests
    except ImportError:
        print("⛔ requests is not installed, provenance publication is not allowed")
        return None
    print(f"⏫ Publish provenance on {yprov_endpoint}...", flush = True)
    url = yprov_endpoint.rstrip("/") + "/documents"
    headers = {"Authorization": f"Bearer {yprov_token}"}
    try:
        with file_path.open("rb") as f:
            files = {"document_file": (file_path.name, f, "application/json")}
            response = requests.post(url, headers=headers, files=files, timeout=120)
    except Exception:
        print("⛔ Failed to upload the provenance")
        return None
    if response.status_code != 200:
        print(f"⛔ Provenance cannot be uploaded (code {response.status_code}: {response.text})", flush = True)
        return None
    print(f"✅ Provenance uploaded (code {response.status_code}: {response.text})", flush = True)
    response.raise_for_status()
    record = response.json()
    return record

def workflow_build_provenance():
    response = workflow.client.deserialize_response()
    if workflow_output or build_provenance:
        workflow_status = workflow.monitor(iterative = False, display = False)
        if workflow_status != "OPH_STATUS_COMPLETED":
            print(f"⛔ Workflow is failed (exit status is {workflow_status})", flush = True)
            return None
    if workflow_output:
        print(f"✅ Obtained task output: {workflow_output}", flush = True)
    if not build_provenance:
        return None
    print("⏫ Building provenance...", flush = True)
    json_data = workflow.build_provenance(output_path + workflow_name + "_prov", output_format = "json", display = False)
    if json_data is None:
        print("⛔ Provenance document cannot be created")
        return None
    print("✅ Provenance saved", flush = True)
    if not publish_provenance:
        return None
    record = publish_yprov_from_file(workflow_name, provenance_document, yprov_endpoint, yprov_token)
    if not record:
        print("⛔ Provenance document cannot be published")
        return None
    return record["pid"]
    
provenance_pid = workflow_build_provenance()
if provenance_pid is None:
    provenance_pid = "unknown"
print(f"✅ Workflow provenance pid: {provenance_pid}")

# ======================================================================
# Cella 30 (markdown)
# ======================================================================
# Prepare publication on Zenodo

# ======================================================================
# Cella 31 (codice)
# ======================================================================
doi = None
zenodo_pid = "unknown"
if not publish_on_zenodo:
    pass
else:
    headers = {"Content-Type": "application/json"}
    r = requests.post(zenodo_endpoint, params={'access_token': zenodo_token}, json={}, headers=headers)
    if r.status_code != 201:
        print(f"⛔ Error during deposit creation: {r.text}")
    deposition_id = r.json()['id']
    bucket_url = r.json()["links"]["bucket"]
    print(f"✅ Deposit created with ID = {deposition_id}", flush = True)
    r = requests.get(
        f"{zenodo_endpoint}/{deposition_id}",
        params={'access_token': zenodo_token},
        headers=headers
    )
    if r.status_code == 200:
        doi = r.json()['metadata']['prereserve_doi']#r.json()['metadata']['doi']
        print(f"✅ DOI: {doi}")
        zenodo_pid = doi["doi"]
    else:
        print(f"⛔ Error retrieving DOI: {r.text}")

# ======================================================================
# Cella 32 (markdown)
# ======================================================================
# Build a Research Object (RO-Crate)

# ======================================================================
# Cella 33 (codice)
# ======================================================================
if create_crate:
    print("🏷️ Building RO-Crate...", flush = True)
    crate_name = "Vorticity computation on climate data"
    crate_description = "Example of RO-Crate demonstrating the vorticity workflow run over CMIP6 climate data"
    crate_keywords = ["Vorticity", "CMIP6", "PyOphidia Workflow"] 
    crate_pid = zenodo_pid
    crate_license_id = "MIT"
    wf_file = workflow_definition
    wf_repo = scripts_repo = "https://github.com/OphidiaBigData/ophidia-workflow-catalogue/tree/intertwin"
    wf_commit = scripts_commit = "88d9e3e3799d036514ddcd75513ddb68ea785a2a"
    scripts = [FDO_workflow, regrid_script, merge_script] # ASSUMED TO BE IN THE SAME WF REPO
    org_name = "CMCC Foundation"
    org_url = "https://www.cmcc.it/it"
    env = "ophidiabigdata/ophidia-fdo:v1.0"
    prov_filename = provenance_document
    prov_pid = provenance_pid
    output_names = [workflow_output]
    try:
        crate = HPDACrateDemo.from_args_workflow(
            crate_name, crate_description, crate_keywords, crate_pid, wf_file,
            crate_license_id=crate_license_id,
            org_name=org_name,
            org_url=org_url,
            fdo_catalog_pid=catalog,
            wf_repo=wf_repo,
            wf_commit=wf_commit,
            helper_scripts=scripts,
            scripts_repo=scripts_repo,
            scripts_commit=scripts_commit,
            args_val=args_val,
            env=env,
            prov_filename=provenance_document,
            prov_pid=provenance_pid,
            output_names=output_names,
        )
        crate.show_all_entities()
        crate.show_entity("workflow/workflow.json")
        crate.write_crate(crate_path, compressed = crate_compressed)
        print("✅ RO-Crate saved", flush = True)
    except HPDACrateError as e:
        print(f"⛔ RO-Crate creation failed: {e}")
        create_crate = False

# ======================================================================
# Cella 34 (markdown)
# ======================================================================
# Publish the RO-Crate on Zenodo

# ======================================================================
# Cella 35 (codice)
# ======================================================================
if not publish_on_zenodo:
    pass
elif not create_crate or doi is None:
    print("⛔ Publication on Zenodo is not possible")
    check_crate = False
else:
    with open(crate_object, "rb") as fp:
        filename = crate_object.split("/")[-1]
        print(f'⏫ Uploading {filename}...', flush = True)
        r = requests.put(
            f"{bucket_url}/{filename}",
            data=fp,
            params={'access_token': zenodo_token}
        )
        if r.status_code != 201:
            raise Exception(f"Error during upload {filename}: {r.text}")
        print(f"✅ File uploaded: {filename}")
    print('🏷️ Setting Metadata...', flush = True)
    metadata = {
        'metadata': {
            'title': crate_name,
            'upload_type': 'dataset',
            'description': crate_description + ' (provenance document PID is ' + provenance_pid + ')',
            'creators': [
                {'name': 'Cosimo Palazzo', 'affiliation': 'CMCC Foundation - Euro-Mediterranean Center on Climate Change'}
            ]
        }
    }
    r = requests.put(
        f'{zenodo_endpoint}/{deposition_id}',
        params={'access_token': zenodo_token},
        data=json.dumps(metadata),
        headers=headers,
    )
    if r.status_code != 200:
        raise Exception(f"Error during metadata update: {r.text}")
    print("✅ Metadata updated", flush = True)

# ======================================================================
# Cella 36 (markdown)
# ======================================================================
# Backup workflow output to check the reproducibility

# ======================================================================
# Cella 37 (codice)
# ======================================================================
if check_crate:
    backup_file = "backup.nc"
    print(f"🏷️ Building backup of {backup_file}...", flush = True)
    if struct_is_equal:
        with zipfile.ZipFile(workflow_output, "r") as zf:
            name = next((n for n in zf.namelist() if n.endswith(".nc")), None)
            if name:
                backup_file = output_path + backup_file
                with zf.open(name) as source, open(backup_file, "wb") as destination:
                    destination.write(source.read())
            else:
                print("⛔ Target file unfound")
                check_crate = False
    else:
        tf = Path(workflow_output)
        backup_file = tf.rename(tf.with_name(backup_file))
    print(f"✅ Backup of {backup_file} done", flush = True)

# ======================================================================
# Cella 38 (markdown)
# ======================================================================
# Test the reproducibility: load configuration from RO-Crate

# ======================================================================
# Cella 39 (codice)
# ======================================================================
if create_crate and check_crate:
    try:
        print("🏷️ Opening RO-Crate...", flush = True)
        crate = HPDACrateDemo.from_file(crate_object if crate_compressed else crate_path)
        crate.show_environment()
        print("✅ RO-Crate opened", flush = True)
    except HPDACrateError as e:
        print(f"⛔ RO-Crate loading failed: {e}")
        create_crate = False
        check_crate = False

# ======================================================================
# Cella 40 (codice)
# ======================================================================
if create_crate and crate_compressed and check_crate:
    with zipfile.ZipFile(crate_object, "r") as zf:
        zf.extractall(crate_path)
    print("✅ RO-Crate unpacked", flush = True)

# ======================================================================
# Cella 41 (markdown)
# ======================================================================
# Submit the workflow

# ======================================================================
# Cella 42 (codice)
# ======================================================================
if create_crate and check_crate:
    print("🏷️ Loading workflow...", flush = True)
    wf = crate.get_entity("workflow/workflow.json")
    params = sorted((crate.get_entity(p["@id"]) for p in wf["input"]), key=lambda p: p["position"])
    args = []
    for p in params:
        v = crate.get_entity(p["workExample"]["@id"])
        args.append(v.get("value") or v["identifier"])
    workflow = Workflow(Experiment.load(os.path.join(crate_path, wf["@id"])))
    print("🏷️ Submitting workflow...", flush = True)
    workflow.submit(*args)

# ======================================================================
# Cella 43 (markdown)
# ======================================================================
# Monitor the workflow

# ======================================================================
# Cella 44 (codice)
# ======================================================================
# %reload_ext autoreload
# %autoreload 2
if create_crate and check_crate:
    workflow_status = workflow.monitor(frequency = monitoring_frequency, iterative = True, display = display)
    if workflow_status != "OPH_STATUS_COMPLETED":
        print(f"⛔ Workflow is failed (exit status is {workflow_status})", flush = True)
        check_crate = False
    else:
        print("✅ Workflow completed successfully", flush = True)

# ======================================================================
# Cella 45 (markdown)
# ======================================================================
# Check the reproducibility

# ======================================================================
# Cella 46 (codice)
# ======================================================================
if check_crate:
    current_file = "current.nc"
    print(f"🏷️ Extracting of {current_file}...", flush = True)
    if struct_is_equal:
        with zipfile.ZipFile(workflow_output, "r") as zf:
            name = next((n for n in zf.namelist() if n.endswith(".nc")), None)
            if name:
                current_file = output_path + current_file
                with zf.open(name) as source, open(current_file, "wb") as destination:
                    destination.write(source.read())
            else:
                print("⛔ Target file unfound")
                check_crate = False
    else:
        tf = Path(workflow_output)
        current_file = tf.rename(tf.with_name(current_file))
    print(f"✅ Extraction of {current_file} done", flush = True)

# ======================================================================
# Cella 47 (codice)
# ======================================================================
if check_crate:
    print("🏷️ Comparing output files...", flush = True)
    result = True
    
    import xarray as xr
    
    ds1 = xr.open_dataset(backup_file)
    ds2 = xr.open_dataset(current_file)
    
    # 1. Compare structure (dimensions and variable names)
    check = dict(ds1.sizes) == dict(ds2.sizes)
    print("Dimensions equal:", check, flush = True)
    result = result and check
    check = set(ds1.variables) == set(ds2.variables)
    print("Variables equal:", check, flush = True)
    result = result and check
    
    # 2. Compare global attributes
    check = ds1.attrs == ds2.attrs
    print("Global attributes equal:", check, flush = True)
    result = result and check
    
    # 3. Compare values, variable by variable
    for name in ds1.variables:
        if name not in ds2.variables:
            print(f"'{name}' is missing in the second file")
            result = False
            continue
        a = ds1[name]
        b = ds2[name]
        if a.shape != b.shape:
            print(f"'{name}': different shape {a.shape} vs {b.shape}")
            result = False
            continue
        # xarray handles NaN and non-numeric dtypes correctly
        equal = a.equals(b)
        print(f"'{name}' equal: {equal}")
    
    # Or, in a single statement:
    check = ds1.identical(ds2)
    print("Datasets identical:", check, flush = True)
    result = result and check
    
    ds1.close()
    ds2.close()
    
    if result:
        print("✅ Output files are equal", flush = True)
    else:
        print("⛔ Output files are different", flush = True)

# ======================================================================
# Cella 48 (markdown)
# ======================================================================
# Tear down the environment

# ======================================================================
# Cella 49 (codice)
# ======================================================================
print('🏷️ Tearing down the environment...', flush = True)
if container:
    client.submit("oph_deletecontainer force=yes;container=" + container + ";", on_error="skip")
if partition is not None and ioservers > 0:
    Cube.cluster(action = "undeploy", host_partition = partition, exec_mode = "sync")
    print(f"✅ {ioservers} I/O server{n1} ha{n2} been stopped", flush = True)
client.submit("oph_delete cube=[*]", display = False)
print("✅ Environment clean")

