# Vorticity: HPDA Workflow with FDO and RO-Crate

This repository contains a demonstrator for an HPDA (High-Performance Data Analytics) workflow based on Ophidia. Datasets are selected through FDO, the workflow execution is tracked with a W3C PROV provenance document, and the results are packaged into an RO-Crate for publication.

## Contents

- `Vorticity.ipynb`: Jupyter notebook that runs the workflow (environment setup, workflow submission, monitoring, teardown, and provenance creation).
- `Vorticity.py`: Python script that implements the same steps as the notebook.
- `hpda_crate.py`: module providing the `HPDACrateDemo` class, used to build, write, load, and validate the RO-Crate.

The testbed image is [available on Docker Hub](https://hub.docker.com/r/ophidiabigdata/ophidia-fdo) as `ophidiabigdata/ophidia-fdo:v1.0`. It is based on Ubuntu 24.04 and includes the Ophidia stack, PyOphidia, C libraries (NetCDF, HDF5), Python libraries (xarray, zarr, pystac-client, and others), and scientific tools such as `cdo`, `nco`, `graphviz`, and JupyterLab. Both `Vorticity.ipynb` and `Vorticity.py` are located in `/usr/local/ophidia/work` inside the container or sandbox.

## Prerequisites

- **Case 1 (Docker):** Docker installed and a web browser.
- **Case 2 (Singularity):** Singularity installed. This case works without a graphical interface and can also be run on HPC infrastructures.

### Publishing the results (optional)

By default, the notebook is configured to generate the W3C PROV provenance document and build the RO-Crate, but it does not publish anything. To publish the provenance on the PID server and the RO-Crate on Zenodo, set the following before running the workflow:

1. Set the RO-Crate metadata (title, description, authors, affiliations, etc.).
2. Set the endpoints and access tokens for the PID server and the open access repository:

```python
yprov_endpoint = "https://yprovstore.cmcc.it/"
zenodo_endpoint = "https://zenodo.org/api/deposit/depositions"
yprov_token = "<your-yprov-token>"
zenodo_token = "<your-zenodo-token>"
```

3. Enable the publication flags:

```python
publish_provenance = True
publish_on_zenodo = True
```

## Case 1: Docker with JupyterLab

Pull the image and start the container:

```bash
docker pull ophidiabigdata/ophidia-fdo:v1.0
docker run --rm -it -e NO_MEMORY_CHECK=1 -p 8888:8888 ophidiabigdata/ophidia-fdo:v1.0
```

Open `http://127.0.0.1:8888/lab` in your browser, open the notebook `Vorticity.ipynb` (in `/usr/local/ophidia/work`), and run its cells in order.

## Case 2: Singularity Sandbox (no graphical interface)

```bash
mkdir mysql_tmp
singularity pull --disable-cache image.sif docker://ophidiabigdata/ophidia-fdo:v1.0
singularity build --sandbox sandbox/ image.sif

# Set the scheduler to "base" to run without MPI
sed -i 's/SCHEDULER=mpi/SCHEDULER=base/g' sandbox/usr/local/ophidia/oph-server/etc/script/oph_submit.sh

singularity exec --writable --env NO_MEMORY_CHECK=1 --env JUPYTER=no --env WEBSERVER=no \
  --bind $PWD/mysql_tmp:/tmp/mysql sandbox/ /entrypoint_root_only.sh
```

Once the Python shell is available inside the container, run:

```python
import os
os.chdir("/usr/local/ophidia/work")
import runpy
output = runpy.run_path("Vorticity.py", run_name="__main__")
```

## Reproducibility

The notebook and the script include code that opens the RO-Crate with `from_file()`, retrieves the experiment, the container image, and the user arguments, reruns the workflow, and compares the new results with the original ones.

## References

- Ophidia: <https://ophidia.cmcc.it>
- RO-Crate: <https://www.researchobject.org/ro-crate>