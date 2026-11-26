"""
This module allows to create and write a full crate directory containing ro-crate-metadata.json
plus payload files (workflow or process script, helper scripts, configuration, provenance
and output files) for a proof-of-concept (PoC) evaluation.

Crates can be built for:
    - HPDA workflows (Workflow Run Crate) with HPDACrateDemo.from_args_workflow
    - HPDA processes (Process Run Crate) with HPDACrateDemo.from_args_process

Error handling:
    All errors detected by this module are raised as a HPDACrateError.
    Optional inputs that are not provided are skipped, while inputs that are
    provided as invalid will raise an error.
    Non-blocking issues (e.g. ignored arguments) are reported as warnings
    through the module logger.

Install the dependencies first:
    pip install rocrate roc-validator requests spdx_license_list
"""

import hashlib
import json
import logging
import mimetypes
import os
import re
import shlex
from datetime import datetime
from urllib.parse import urlparse

import requests
from rocrate.model.computerlanguage import ComputerLanguage
from rocrate.model.contextentity import ContextEntity
from rocrate.model.softwareapplication import SoftwareApplication
from rocrate.rocrate import ROCrate
from rocrate_validator import models, services, errors
from spdx_license_list import LICENSES

logger = logging.getLogger(__name__)

# Register MIME types not known by default (used by _get_mimetype)
mimetypes.add_type("application/x-netcdf", ".nc")
mimetypes.add_type("application/toml", ".toml")

PROV_TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"

# Supported HPDA applications, mapped to the license of their code
# (fixed for the PoC)
WORKFLOW_APPLICATIONS = {"ophidia": "GPL-3.0-only"}
PROCESS_APPLICATIONS = {"xarray": "GPL-3.0-only"}

class HPDACrateError(Exception):
    """Exception for all errors raised while building/handling the HPDA crate."""

class HPDACrateDemo:
    """Build, load, write and inspect an RO-Crates demonstator describing HPDA workflow/process runs.

    Use from_args_workflow or from_args_process to build a new crate, or
    from_file to load an existing one. The underlying rocrate.rocrate.ROCrate
    object is available as the crate attribute.
    """

    # ---- Public API ----

    def __init__(self, new_crate):
        """Wrap an existing ROCrate object.

        Prefer the from_args_workflow, from_args_process and from_file
        constructors over calling this directly.

        Args:
            new_crate: the rocrate.rocrate.ROCrate object to wrap.
        """
        self.crate = new_crate

    @classmethod
    def from_args_workflow(
        cls,
        crate_name,
        crate_description,
        crate_keywords,
        crate_pid,
        wf_file,
        crate_license_id="CC-BY-4.0",
        org_name=None,
        org_url=None,
        fdo_catalog_pid=None,
        wf_repo=None,
        wf_commit=None,
        helper_scripts=None,
        scripts_repo=None,
        scripts_commit=None,
        args_val=None,
        env=None,
        prov_filename=None,
        prov_pid=None,
        output_names=None,
        hpda_application="ophidia",
    ):
        """Build a Workflow Run RO-Crate for an HPDA workflow (currently only Ophidia).

        Args:
            crate_name: name of the crate.
            crate_description: description of the crate.
            crate_keywords: keywords of the crate (e.g. a list of strings).
            crate_pid: persistent identifier of the crate.
            wf_file: path to the Ophidia workflow JSON file. Its "name" and
                "abstract" fields provide the workflow name, description and
                argument descriptions ("<description>$<arg1>$<arg2>...").
            crate_license_id: SPDX license id of the crate.
            org_name: name of the organization publishing the crate and running
                the workflow. Must be given together with org_url.
            org_url: URL of the organization. Must be given together with org_name.
            fdo_catalog_pid: PID of the FDO data catalog used as input of the run
                added as a DataCatalog entity and object of the run. If it is one 
                of the args_val, it replaces that argument and linked to the workflow 
                parameter. The datasets derived from it are read from the provenance file.
            wf_repo: code repository URL of the workflow.
            wf_commit: version (e.g. commit hash) of the workflow.
            helper_scripts: path or list of paths of scripts used by the
                workflow, copied into the workflow/ folder.
            scripts_repo: code repository URL of the helper scripts.
            scripts_commit: version (e.g. commit hash) of the helper scripts.
            args_val: list of argument values used for the run. Must match the
                number of arguments defined in the workflow abstract.
            env: Docker Hub image used for the run, as "namespace/repo[:tag]".
                Its metadata is retrieved from Docker Hub.
            prov_filename: path to the W3C PROV-JSON provenance file of the run.
                Start and end time of the run are read from its activities.
            prov_pid: persistent identifier of the provenance record.
            output_names: path or list of paths of the output files of the run,
                copied into the data/ folder.
            hpda_application: HPDA application type, one of WORKFLOW_APPLICATIONS.

        Returns:
            The new HPDACrateDemo instance.

        Raises:
            HPDACrateError: if any input is invalid.
        """
        new_crate, entities, start, end = cls._new_crate(
            WORKFLOW_APPLICATIONS,
            hpda_application,
            "workflow-run-crate",
            crate_name,
            crate_description,
            crate_keywords,
            crate_pid,
            crate_license_id,
            org_name,
            org_url,
            fdo_catalog_pid,
            helper_scripts,
            scripts_repo,
            scripts_commit,
            env,
            prov_filename,
            prov_pid,
            output_names,
        )

        # Add datasets linked to FDO catalog
        datasets = new_crate._add_fdo_catalog_datasets(entities["prov_file"], entities["fdo_catalog"])

        # Define Ophidia workflow and arguments
        workflow, param_list = new_crate._add_ophidia_workflow(
            wf_file,
            entities["code_license"],
            entities["output_params"],
            entities["script_files"],
            entities["docker_image"],
            wf_repo,
            wf_commit,
        )

        # Define workflow run and argument values
        run = new_crate._add_workflow_run(
            workflow,
            entities["docker_image"],
            entities["prov_file"],
            entities["output_files"],
            entities["script_files"],
            entities["org"],
            start,
            end,
            param_list,
            args_val,
            entities["fdo_catalog"],
            datasets,
        )
        # Only needed for Workflow run profile
        new_crate.crate.root_dataset["mainEntity"] = {"@id": workflow.id}

        new_crate.crate.root_dataset["mentions"] = {"@id": run.id}

        if entities["prov_file"]:
            entities["prov_file"]["about"] = {"@id": run.id}

        # Fixed to latest profile (1.3) + workflow run additional terms (for containerImage)
        new_crate.crate.metadata.extra_contexts = [
            "https://w3id.org/ro/terms/workflow-run/context"
        ]

        return new_crate

    @classmethod
    def from_args_process(
        cls,
        crate_name,
        crate_description,
        crate_keywords,
        crate_pid,
        process_file,
        process_command,
        process_name=None,
        process_description=None,
        crate_license_id="CC-BY-4.0",
        org_name=None,
        org_url=None,
        fdo_catalog_pid=None,
        process_repo=None,
        process_commit=None,
        helper_scripts=None,
        scripts_repo=None,
        scripts_commit=None,
        config_file=None,
        env=None,
        prov_filename=None,
        prov_pid=None,
        output_names=None,
        hpda_application="xarray",
        code_urls=None,
    ):
        """Build a Process Run RO-Crate for an HPDA process (currently only Xarray).

        Args:
            crate_name: name of the crate.
            crate_description: description of the crate.
            crate_keywords: keywords of the crate (e.g. a list of strings).
            crate_pid: persistent identifier of the crate.
            process_file: path to the Python script of the process, copied as
                process/process.py unless it is referenced through code_urls.
            process_command: command line used to run the process, in the form
                "python <script> [arguments]". The arguments are recorded as
                parameter values of the run, unless config_file is given.
            process_name: name of the process. Defaults to the script file name.
            process_description: description of the process. Should provide details 
                of the execution, for instance the command line arguments.
            crate_license_id: SPDX license id of the crate.
            org_name: name of the organization publishing the crate and running
                the process. Must be given together with org_url.
            org_url: URL of the organization. Must be given together with org_name.
            fdo_catalog_pid: PID of the FDO data catalog used as input of the run, 
                added as DataCatalog entity and as object of the run. The datasets 
                derived from it are read from the provenance file.
            process_repo: code repository URL of the process script.
            process_commit: version (e.g. commit hash) of the process script.
            helper_scripts: path or list of paths of scripts used by the
                process, copied into the process/ folder.
            scripts_repo: code repository URL of the helper scripts.
            scripts_commit: version (e.g. commit hash) of the helper scripts.
            config_file: path to the configuration file used for the run, copied
                into the process/ folder. If given, command line arguments in
                process_command are ignored.
            env: Docker Hub image used for the run, as "namespace/repo[:tag]".
                Its metadata is retrieved from Docker Hub.
            prov_filename: path to the W3C PROV-JSON provenance file of the run.
                Start and end time of the run are read from its activities.
            prov_pid: persistent identifier of the provenance record.
            output_names: path or list of paths of the output files of the run,
                copied into the data/ folder.
            hpda_application: HPDA application type, one of PROCESS_APPLICATIONS.
            code_urls: dict that maps the path of the process script or of a helper
                script to the permanent URL of the same file (e.g. the permalink of
                its commit on GitHub). A mapped file is not copied into the crate:
                it is referenced by URL, with the SHA-256 and the size of the local
                file so that the content behind the URL can be verified. The caller
                must make sure that the URL serves the file as it is on disk. Files
                that are not mapped are copied as usual.

        Returns:
            The new HPDACrateDemo instance.

        Raises:
            HPDACrateError: if any input is invalid.
        """
        if not process_command:
            raise HPDACrateError("process_command argument must be provided")
        code_urls = cls._check_code_urls(code_urls)

        new_crate, entities, start, end = cls._new_crate(
            PROCESS_APPLICATIONS,
            hpda_application,
            "process-run-crate",
            crate_name,
            crate_description,
            crate_keywords,
            crate_pid,
            crate_license_id,
            org_name,
            org_url,
            fdo_catalog_pid,
            helper_scripts,
            scripts_repo,
            scripts_commit,
            env,
            prov_filename,
            prov_pid,
            output_names,
            code_urls,
        )

        # Add datasets linked to FDO catalog
        datasets = new_crate._add_fdo_catalog_datasets(entities["prov_file"], entities["fdo_catalog"])

        # Define Xarray application
        process = new_crate._add_xarray_process(
            process_file,
            entities["code_license"],
            entities["script_files"],
            entities["docker_image"],
            process_repo,
            process_commit,
            process_name,
            process_description,
            code_urls,
        )

        # Define process run and argument values
        run = new_crate._add_process_run(
            process,
            entities["docker_image"],
            entities["prov_file"],
            entities["output_files"],
            entities["script_files"],
            config_file,
            process_command,
            entities["org"],
            start,
            end,
            entities["fdo_catalog"],
            datasets,
        )

        new_crate.crate.root_dataset["mentions"] = {"@id": run.id}

        if entities["prov_file"]:
            entities["prov_file"]["about"] = {"@id": run.id}

        # Fixed to latest profile (1.3) + workflow run additional terms (for containerImage)
        new_crate.crate.metadata.extra_contexts = [
            "https://w3id.org/ro/terms/workflow-run/context"
        ]

        return new_crate

    @classmethod
    def from_file(cls, crate_path):
        """Load an existing RO-Crate (directory or zip).

        Args:
            crate_path: path to the crate directory or zip file.

        Returns:
            The loaded HPDACrateDemo instance.

        Raises:
            HPDACrateError: if the crate cannot be loaded.
        """
        try:
            return cls(ROCrate(crate_path))
        except (OSError, ValueError, KeyError) as e:
            raise HPDACrateError(f"Cannot load RO-Crate from {crate_path}: {e}") from e

    def write_crate(self, crate_path="test-crate", compressed=False):
        """Write the crate to a directory, or to <crate_path>.zip if compressed.

        Args:
            crate_path: path of the output directory (or of the zip file,
                without the .zip extension).
            compressed: if True, write a zip file instead of a directory.

        Raises:
            HPDACrateError: if crate_path points to an existing file or if writing fails.
        """
        full_path = os.path.abspath(crate_path)
        if os.path.isfile(full_path):
            raise HPDACrateError(
                f"Crate path is an existing file: {full_path}"
            )

        try:
            if compressed:
                zip_path = full_path + ".zip"
                self.crate.write_zip(zip_path)
                logger.info("Crate written to: %s", zip_path)
            else:
                os.makedirs(full_path, exist_ok=True)
                self.crate.write(full_path)
                logger.info("Crate written to: %s", full_path)
                logger.info(
                    "Metadata file:    %s",
                    os.path.join(full_path, "ro-crate-metadata.json"),
                )
        except OSError as e:
            raise HPDACrateError(f"Cannot write crate to {full_path}: {e}") from e

    @staticmethod
    def validate(path):
        """Validate a crate against the first matching profile declared in conformsTo.

        Validation issues are reported as warnings through the module logger.

        Args:
            path: path to the crate directory.

        Returns:
            True if the crate is valid against the first detected profile, False otherwise.

        Raises:
            HPDACrateError: if the metadata file is missing or unreadable, or if
                the validator fails.
        """
        # First check JSON
        filename = os.path.join(path, "ro-crate-metadata.json")
        if not os.path.isfile(filename):
            raise HPDACrateError(f"Metadata file not found: {filename}")
        try:
            with open(filename) as file:
                json.load(file)
        except json.JSONDecodeError as e:
            logger.warning("RO-Crate Metadata JSON is invalid: %s", e)
            return False
        except OSError as e:
            raise HPDACrateError(f"Cannot read {filename}: {e}") from e
        logger.info("RO-Crate Metadata JSON is valid")

        try:
            settings = services.ValidationSettings(
                rocrate_uri=path,
                requirement_severity=models.Severity.REQUIRED,
            )
            detection = services.detect_profiles_detailed(settings)
            for diagnostic in detection.diagnostics:
                logger.warning("Profile detection %s: %s", diagnostic.code, diagnostic.message)

            if len(detection.profiles):
                profile_identifier = detection.profiles[0].identifier
                if len(detection.profiles) > 1:
                    logger.warning("Multiple profiles detected, only %s is validated",profile_identifier)
            else:
                logger.warning("No profile detected in %s: validating against ro-crate-1.3", path)
                profile_identifier="ro-crate-1.3"

            settings = services.ValidationSettings(
                rocrate_uri=path,
                profile_identifier=profile_identifier,
                requirement_severity=models.Severity.REQUIRED,
            )
    
            # Call the validation service with the settings
            result = services.validate(settings)

            for issue in result.get_issues():
                # Every issue object has a reference to the check that failed, the severity of the issue, and a message describing the issue.
                logger.warning(
                    'Detected issue of severity %s with check "%s": %s',
                    issue.severity.name,
                    issue.check.identifier,
                    issue.message,
                )
                
            valid = not result.has_issues(models.Severity.REQUIRED)
            if valid:
                logger.info("RO-Crate is valid against %s", profile_identifier)
            else:
                logger.warning("RO-Crate is invalid against %s", profile_identifier)
        
        except errors.ROCValidatorError as e:
            raise HPDACrateError(f"Validation of {path} failed: {e}") from e

        return valid

    def show_all_entities(self):
        """Print the id and type of every entity in the crate."""
        for e in self.crate.get_entities():
            print(e.id, e.type)

    def show_entity(self, entity_id):
        """Print the properties of a specific entity in the crate.

        Args:
            entity_id: id of the entity (e.g. "workflow/workflow.json" or "#workflow-run").

        Raises:
            HPDACrateError: if entity_id is not in the crate.
        """
        print(self.get_entity(entity_id))

    def get_entity(self, entity_id):
        """Return the properties of an entity.

        Args:
            entity_id: id of the entity (e.g. "workflow/workflow.json" or "#workflow-run").

        Returns:
            A dict with the JSON-LD properties of the entity.

        Raises:
            HPDACrateError: if entity_id is not in the crate.
        """
        e = self.crate.dereference(entity_id)
        if e is None:
            raise HPDACrateError(f"Entity not found in crate: {entity_id}")
        return e.properties()

    def show_environment(self):
        """Print the URL of the Docker image used for the workflow/process run, if defined."""
        for e in self.crate.get_entities():
            if e.type == "ContainerImage":
                if e.get("identifier"):
                    print("Pull the Docker image with: docker pull " + e["identifier"])
                else:
                    print("No Docker image URL defined in RO-Crate")
                return
        print("No Docker image defined in RO-Crate")

    # ---- File helpers ----

    @staticmethod
    def _check_file(file_path):
        file_path = os.path.abspath(file_path)
        if not os.path.isfile(file_path):
            raise HPDACrateError(f"File not found: {file_path}")
        return file_path

    @classmethod
    def _check_json_file(cls, json_path):
        json_path = cls._check_file(json_path)
        if cls._get_mimetype(json_path) != "application/json":
            raise HPDACrateError(f"File not a JSON: {json_path}")
        return json_path

    @staticmethod
    def _load_json(json_path):
        try:
            with open(json_path, "r") as j:
                return json.load(j)
        except (OSError, json.JSONDecodeError) as e:
            raise HPDACrateError(f"Cannot read JSON from {json_path}: {e}") from e

    @staticmethod
    def _as_path_list(paths, path_type):
        # Accept a single path or a list/tuple of paths
        if isinstance(paths, str):
            return [paths]
        if isinstance(paths, (list, tuple)):
            return list(paths)
        raise HPDACrateError(
            f"{path_type} must be a path or a list of paths, got {type(paths).__name__}"
        )

    @staticmethod
    def _get_mimetype(filename):
        mime, _ = mimetypes.guess_type(filename)
        return mime or "application/octet-stream"

    @staticmethod
    def _get_checksum_and_size(file_path, chunk_size=1024 * 1024):
        """Compute the SHA-256 checksum and the size in bytes of a file.

        Raises:
            HPDACrateError: if the file cannot be read.
        """
        sha256 = hashlib.sha256()
        size = 0
        try:
            with open(file_path, "rb") as f:
                while chunk := f.read(chunk_size):
                    sha256.update(chunk)
                    size += len(chunk)
        except OSError as e:
            raise HPDACrateError(f"Cannot read {file_path}: {e}") from e
        return sha256.hexdigest(), size

    def _add_crate_file(self, source_path, dest_path, properties):
        """Add a file to the crate. If fails if dest_path is already used by another file.

        Raises:
            HPDACrateError: if an entity with the same dest_path already exists in the crate.
        """
        existing = self.crate.dereference(dest_path)
        if existing is not None:
            existing_source = getattr(existing, "source", None) or existing.id
            raise HPDACrateError(
                f"Cannot add {source_path} as {dest_path}: path already used by {existing_source}"
            )
        return self.crate.add_file(source_path, dest_path=dest_path, properties=properties)

    @staticmethod
    def _check_code_urls(code_urls):
        """Validate the code_urls argument and return it with absolute paths as keys.

        Raises:
            HPDACrateError: if it is not a dict or if a URL is not an absolute http(s) URL.
        """
        if not code_urls:
            return {}
        if not isinstance(code_urls, dict):
            raise HPDACrateError(
                f"code_urls must be a dict of path -> URL, got {type(code_urls).__name__}"
            )
        checked = {}
        for path, url in code_urls.items():
            parts = urlparse(str(url))
            if parts.scheme not in ("http", "https") or not parts.netloc:
                raise HPDACrateError(f"Not an absolute http(s) URL for {path}: {url!r}")
            checked[os.path.abspath(path)] = url
        return checked

    def _add_code_file(self, source_path, dest_path, properties, code_urls=None):
        """Add a source file to the crate: referenced by URL if code_urls maps it, copied otherwise.

        A referenced file is not copied. It is a web-based File entity identified by its URL, built
        like the datasets of an FDO catalog (_add_fdo_catalog_datasets), with the SHA-256 and the size
        of the local file. dest_path is only used when the file is copied.

        Raises:
            HPDACrateError: if the URL, or the dest_path of a copied file, is already used in the crate.
        """
        url = (code_urls or {}).get(source_path)
        if not url:
            return self._add_crate_file(source_path, dest_path, properties)

        if self.crate.dereference(url) is not None:
            raise HPDACrateError(f"Cannot add {source_path} as {url}: URL already used in the crate")
        sha256, size = self._get_checksum_and_size(source_path)
        entity = self.crate.add(
            ContextEntity(
                self.crate,
                url,
                properties={**properties, "sha256": sha256, "contentSize": str(size)},
            )
        )
        self.crate.root_dataset.append_to("hasPart", entity)
        return entity

    # ---- Generic entity builders ----

    @classmethod
    def _new_crate(
        cls,
        supported_applications,
        hpda_application,
        crate_profile,
        crate_name,
        crate_description,
        crate_keywords,
        crate_pid,
        crate_license_id,
        org_name,
        org_url,
        fdo_catalog_pid,
        helper_scripts,
        scripts_repo,
        scripts_commit,
        env,
        prov_filename,
        prov_pid,
        output_names,
        code_urls=None,
    ):
        """Create the crate and add the general entities shared by workflow and process runs.

        Returns:
            The crate, a dict with the entities needed for the run, the start and end time
        """
        if hpda_application not in supported_applications:
            raise HPDACrateError(
                f"HPDA application type not supported: {hpda_application} "
                f"(supported: {', '.join(supported_applications)})"
            )
        # Default code license is fixed per application for the PoC
        code_license_id = supported_applications[hpda_application]

        # Define ROCrate object
        new_crate = cls(ROCrate(version="1.3"))

        code_license = new_crate._add_license(code_license_id)
        crate_license = new_crate._add_license(crate_license_id)

        profiles = new_crate._add_profiles(crate_profile)

        # Kind of run, used in the descriptions of the run-related entities
        # (profile already validated by _add_profiles)
        run_type = {"workflow-run-crate": "workflow", "process-run-crate": "process"}[crate_profile]

        # Add organization
        org = new_crate._add_organization(org_name, org_url)

        # Add FDO catalog
        fdo_catalog = new_crate._add_fdo_catalog(fdo_catalog_pid)

        # Root entity metadata
        new_crate.crate.name = crate_name
        new_crate.crate.description = crate_description
        new_crate.crate.datePublished = datetime.now().strftime("%Y-%m-%d")
        new_crate.crate.license = crate_license
        new_crate.crate.root_dataset["identifier"] = crate_pid
        new_crate.crate.root_dataset["keywords"] = crate_keywords
        new_crate.crate.root_dataset["conformsTo"] = [{"@id": s.id} for s in profiles]

        if org:
            new_crate.crate.root_dataset["publisher"] = {"@id": org.id}

        # Include helper scripts if defined for the workflow/process (license fixed to same as code for the demonstrator)
        script_files = new_crate._add_helper_scripts(
            helper_scripts, scripts_repo, scripts_commit, code_license, run_type, code_urls
        )

        # Include the Docker image from the run
        docker_image = new_crate._add_environment(env, code_license)

        # Include the provenance record from the run
        prov_file, start, end = new_crate._add_provenance(prov_filename, prov_pid, run_type) # TODO CHECK PROV FOR XARRAY

        # Include output data from the run
        output_params, output_files = new_crate._add_outputs(output_names, run_type)

        return new_crate, {
            "code_license": code_license,
            "org": org,
            "script_files": script_files,
            "docker_image": docker_image,
            "prov_file": prov_file,
            "output_params": output_params,
            "output_files": output_files,
            "fdo_catalog": fdo_catalog,
        }, start, end

    def _add_fdo_catalog(self, fdo_catalog_pid):
        if not fdo_catalog_pid:
            return None

        url = f"https://hdl.handle.net/{fdo_catalog_pid}"
        fdo_catalog = self.crate.add(ContextEntity(
            self.crate,
            url,
            properties={
                "@type": ["Collection", "DataCatalog"],
                "name": f"FDO data catalog {fdo_catalog_pid}", #GET FROM FDO
                "description": "FDO data catalog",              #GET FROM FDO
                "identifier": fdo_catalog_pid,
                "url": url,
            },
        ))
        self.crate.root_dataset.append_to("hasPart", fdo_catalog)
        return fdo_catalog    

    def _add_license(self, license_id):
        try:
            spdx_license = LICENSES[license_id]
        except KeyError as e:
            raise HPDACrateError(
                f"Invalid SPDX license id: {license_id!r}"
            ) from e

        license_entity = self.crate.add(ContextEntity(
            self.crate,
            f"https://spdx.org/licenses/{license_id}.html",
            properties={
                "@type": "CreativeWork",
                "description": spdx_license.name,
                "name": license_id,
            },
        ))
        return license_entity

    def _add_profiles(self, profile):
        profiles = []

        if profile == "workflow-run-crate":
            # Fixed entities for workflow run profile
            profiles.append(
                self.crate.add(
                    ContextEntity(
                        self.crate,
                        "https://w3id.org/ro/wfrun/process/0.6",
                        properties={
                            "@type": ["CreativeWork", "Profile"],
                            "name": "Process Run Crate",
                            "version": "0.6",
                        },
                    )
                )
            )
            profiles.append(
                self.crate.add(
                    ContextEntity(
                        self.crate,
                        "https://w3id.org/ro/wfrun/workflow/0.6",
                        properties={
                            "@type": ["CreativeWork", "Profile"],
                            "name": "Workflow Run Crate",
                            "version": "0.6",
                        },
                    )
                )
            )
            profiles.append(
                self.crate.add(
                    ContextEntity(
                        self.crate,
                        "https://w3id.org/workflowhub/workflow-ro-crate/1.1",
                        properties={
                            "@type": ["CreativeWork", "Profile"],
                            "name": "Workflow RO-Crate",
                            "version": "1.1",
                        },
                    )
                )
            )
        elif profile == "process-run-crate":
            # Fixed entities for process run profile
            profiles.append(
                self.crate.add(
                    ContextEntity(
                        self.crate,
                        "https://w3id.org/ro/wfrun/process/0.6",
                        properties={
                            "@type": ["CreativeWork", "Profile"],
                            "name": "Process Run Crate",
                            "version": "0.6",
                        },
                    )
                )
            )
        else:
            raise HPDACrateError(f"RO-Crate profile not supported: {profile}")

        return profiles

    def _add_organization(self, name, url):
        if not name and not url:
            return None
        if not name or not url:
            raise HPDACrateError(
                "Both organization name and url are required"
            )

        org = self.crate.add(
            ContextEntity(
                self.crate,
                url,
                properties={
                    "@type": "Organization",
                    "name": name,
                    "url": url,
                },
            )
        )

        return org

    def _add_language(self, mime_type):
        # Define default language entities for script
        # Only supports Python or Bash scripts (versions are fixed for the demo)
        if mime_type == "text/x-python":
            lang = self.crate.add(
                ComputerLanguage(
                    self.crate,
                    "https://www.python.org/downloads/",
                    properties={
                        "name": "Python",
                        "url": "https://www.python.org/",
                        "version": "3.10",
                    },
                )
            )
        elif mime_type == "application/x-sh":
            lang = self.crate.add(
                ComputerLanguage(
                    self.crate,
                    "https://www.gnu.org/software/bash/",
                    properties={
                        "name": "Bash",
                        "url": "https://www.gnu.org/software/bash/",
                        "version": "5.1.16",
                    },
                )
            )
        else:
            logger.warning(
                "Language not supported for file type %s: programmingLanguage not set",
                mime_type,
            )
            lang = None

        return lang

    @staticmethod
    def _get_dockerhub_info(docker_spec, timeout=10):
        # Parse namespace, repo and tag from docker image
        base_url = "https://hub.docker.com"
        m = re.search(r"([^/]+)/([^/:]+)(?::(.+))?$", docker_spec)
        if not m:
            raise HPDACrateError(
                f"Invalid Docker image spec: {docker_spec!r} (expected namespace/repo[:tag])"
            )
        namespace, repo, tag = m.group(1), m.group(2), m.group(3) or "latest"

        try:
            repo_resp = requests.get(
                f"{base_url}/v2/repositories/{namespace}/{repo}/", timeout=timeout
            )
            repo_resp.raise_for_status()
            tag_resp = requests.get(
                f"{base_url}/v2/repositories/{namespace}/{repo}/tags/{tag}/",
                timeout=timeout,
            )
            tag_resp.raise_for_status()
            repo_info = repo_resp.json()
            tag_info = tag_resp.json()
        except (requests.RequestException, ValueError) as e:
            raise HPDACrateError(
                f"Docker Hub lookup failed for {docker_spec}: {e}"
            ) from e

        digest = tag_info.get("digest")
        if not digest:
            raise HPDACrateError(f"No digest found on Docker Hub for {docker_spec}")

        return {
            "url": f"{base_url}/r/{namespace}/{repo}",
            "pull_ref": f"docker.io/{namespace}/{repo}@{digest}",
            "image_name": f"{namespace}/{repo}",
            "description": repo_info.get("description"),
            "tag": tag_info.get("name"),
            "digest": digest.removeprefix("sha256:"),
        }

    def _add_environment(self, docker_spec, code_license):
        if not docker_spec:
            return None

        res = self._get_dockerhub_info(docker_spec)
        docker_image = self.crate.add(
            SoftwareApplication(
                self.crate,
                res["url"],
                properties={
                    "@type": "ContainerImage",
                    "name": res["image_name"],
                    "tag": res["tag"],
                    "registry": "docker.io",
                    "identifier": res["pull_ref"],
                    "description": res["description"],
                    "license": {"@id": code_license.id},
                    "sha256": res["digest"],
                    "url": res["url"],
                    "additionalType": {
                        "@id": "https://w3id.org/ro/terms/workflow-run#DockerImage"
                    },
                },
            )
        )

        return docker_image

    @classmethod
    def _parse_prov_json(cls, prov_path):
        contents = cls._load_json(prov_path)
        try:
            activities = list(contents["activity"].values())
            starts = [
                datetime.strptime(a["prov:startTime"], PROV_TIME_FORMAT)
                for a in activities
            ]
            ends = [
                datetime.strptime(a["prov:endTime"], PROV_TIME_FORMAT)
                for a in activities
            ]
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            raise HPDACrateError(
                f"Invalid PROV-JSON file {prov_path}: {e!r}"
            ) from e
        if not activities:
            raise HPDACrateError(f"No activities found in {prov_path}")

        return min(starts), max(ends)

    @classmethod
    def _parse_prov_fdo_catalog_datasets(cls, prov_path, fdo_catalog_pid):
        """Return the NetCDF files derived from a FDO catalog PID in a PROV-JSON document.
        Currently supports only NetCDF files
        """
        if not fdo_catalog_pid:
            raise HPDACrateError("FDO catalog PID must be provided")

        prov_path = cls._check_json_file(prov_path)
        prov = cls._load_json(prov_path)

        prov_catalog_id = f"catalog:{fdo_catalog_pid}"
        prov_datasets = {}

        try:
            entities = prov.get("entity", {})
            if prov_catalog_id not in entities:
                raise HPDACrateError(
                    f"FDO catalog {fdo_catalog_pid} not found in {prov_path}"
                )

            for records in prov.get("wasDerivedFrom", {}).values():
                # PROV-JSON stores repeated ids as a list of records
                if isinstance(records, dict):
                    records = [records]
                for record in records:
                    if record.get("prov:usedEntity") != prov_catalog_id:
                        continue
                    nc_id = record["prov:generatedEntity"]
                    attrs = entities.get(nc_id, {})
                    if attrs.get("prov:type") != "nc:file":
                        continue
                    nc_path = nc_id.removeprefix("nc:")
                    prov_datasets[nc_id] = {
                        "name": os.path.basename(nc_path),
                        "path": nc_path,
                        "sha256": attrs.get("nc:checksum"),
                        "tracking_id": attrs.get("nc:trackingid"),
                    }
        except (KeyError, TypeError, AttributeError) as e:
            raise HPDACrateError(
                f"Invalid PROV-JSON file {prov_path}: {e!r}"
            ) from e

        if not prov_datasets:
            logger.warning(
                "No NetCDF datasets derived from FDO catalog %s in %s",
                fdo_catalog_pid,
                prov_path,
            )
        return list(prov_datasets.values())

    # THIS ASSUMES PROVENANCE IS SERIALIZED IN W3C PROV-JSON
    def _add_provenance(self, prov_path, prov_pid, run_type):
        if not prov_path:
            return None, None, None

        prov_path = self._check_json_file(prov_path)
        start, end = self._parse_prov_json(prov_path)
        prov_file = self._add_crate_file(
            prov_path,
            dest_path="provenance/provenance.json",
            properties={
                "name": f"W3C PROV-JSON provenance record for the {run_type} run",
                "description": f"Formal provenance description of the {run_type} execution, serialized in PROV-JSON",
                "encodingFormat": "application/json",
                "conformsTo": {"@id": "https://www.w3.org/Submission/prov-json/"},
            },
        )
        if prov_pid:
            prov_file["identifier"] = prov_pid

        return prov_file, start, end

    def _add_helper_scripts(self, helper_scripts, scripts_repo, scripts_commit, code_license, run_type, code_urls=None):
        # Check if helper scripts are defined and whether it is a single file or a list of files
        if not helper_scripts:
            return None

        helper_scripts = self._as_path_list(helper_scripts, "Script files")
        # Validate all paths before adding anything to the crate
        script_paths = [self._check_file(v) for v in helper_scripts]

        scripts = []
        for v in script_paths:
            _, file_name = os.path.split(v)
            mime_type = self._get_mimetype(v)
            lang = self._add_language(mime_type)
            script = self._add_code_file(
                v,
                dest_path=f"{run_type}/{file_name}",
                properties={
                    "@type": ["File", "SoftwareSourceCode"],
                    "name": file_name,
                    "description": f"Script used for the {run_type} run.",
                    "encodingFormat": mime_type,
                    "license": {"@id": code_license.id},
                },
                code_urls=code_urls,
            )
            if lang:
                script["programmingLanguage"] = {"@id": lang.id}
            if scripts_repo:
                script["codeRepository"] = scripts_repo
            if scripts_commit:
                script["version"] = scripts_commit
            scripts.append(script)

        return scripts

    def _add_outputs(self, output_names, run_type):
        if not output_names:
            return None, None

        output_names = self._as_path_list(output_names, "Output files")
        # Validate all paths before adding anything to the crate
        output_paths = [self._check_file(v) for v in output_names]

        output_params = []
        output_files = []
        for i, output_path in enumerate(output_paths):
            _, file_name = os.path.split(output_path)
            mime_type = self._get_mimetype(output_path)
            # Add Formal parameter and its value
            output_param = self.crate.add(
                ContextEntity(
                    self.crate,
                    "#out" + str(i + 1),
                    properties={
                        "@type": "FormalParameter",
                        "conformsTo": {
                            "@id": "https://bioschemas.org/profiles/FormalParameter/1.0-RELEASE"
                        },
                        "name": "out" + str(i + 1),
                        "position": (i + 1),
                        "additionalType": "File",
                        "description": f"Result {i + 1} of the {run_type} run.",
                        "encodingFormat": mime_type,
                    },
                )
            )
            output_params.append(output_param)
            # Checksum and size allow to verify the outputs of a re-run
            output_sha256, output_size = self._get_checksum_and_size(output_path)
            output_file = self._add_crate_file(
                output_path,
                dest_path="data/" + file_name,
                properties={
                    "name": file_name,
                    "description": f"Result {i + 1} of the {run_type} run.",
                    "encodingFormat": mime_type,
                    "sha256": output_sha256,
                    "contentSize": str(output_size),
                    "exampleOfWork": {"@id": output_param.id},
                },
            )
            output_files.append(output_file)
            output_param["workExample"] = {"@id": output_file.id}

        return output_params, output_files

    def _add_fdo_catalog_datasets(self, prov_file, fdo_catalog):
        # Check if FDO catalog is defined
        if not fdo_catalog:
            return []
        # Datasets are only listed in the provenance record
        if not prov_file:
            logger.warning(
                "No provenance record provided: datasets of FDO catalog %s not added",
                fdo_catalog["identifier"],
            )
            return []

        prov_datasets = self._parse_prov_fdo_catalog_datasets(prov_file.source, fdo_catalog["identifier"])

        datasets = []
        for d in prov_datasets:
            if not d["tracking_id"]:
                raise HPDACrateError(
                    f"Dataset {d['path']} has no tracking id in {prov_file.source}"
                )
            # Drop if present hdl from tracking_id
            dataset_pid = d["tracking_id"].removeprefix("hdl:")
            url = f"https://hdl.handle.net/{dataset_pid}"
            dataset = self.crate.add(
                ContextEntity(
                    self.crate,
                    url,
                    properties={
                        "@type": "File",
                        "name": d["name"],
                        "identifier": d["tracking_id"],
                        "includedInDataCatalog": {"@id": fdo_catalog.id}
                    },
                )
            )
            if d["sha256"]:
                dataset["sha256"] = d["sha256"]
            datasets.append(dataset)

            #Add file/dataset to root crate Dataset
            self.crate.root_dataset.append_to("hasPart", dataset)

        return datasets

    # ---- Ophidia workflow (Workflow Run Crate) ----

    # FIXED FOR OPHIDIA WORKFLOWS
    def _add_ophidia_wf_language(self):
        ophidia_wf = self.crate.add(
            ComputerLanguage(
                self.crate,
                "#ophidia-wf",
                properties={
                    "name": "Ophidia workflow schema (JSON)",
                    "alternateName": "ophwf",
                    "version": "1.9",
                    "description": "Ophidia workflow definition language, expressed as plain JSON.",
                    "url": "https://ophidia.cmcc.it/documentation/users/appendix/json_request.html",
                    "encodingFormat": "application/json",
                },
            )
        )
        return ophidia_wf

    @classmethod
    def _parse_ophidia_json(cls, wf_file):
        contents = cls._load_json(wf_file)
        try:
            name = contents["name"]
            abstract = contents["abstract"]
            # Abstract should follow format: "<description>$<arg1 description>$<arg2 description>..."
            description, *args_def = abstract.split("$")
        except (KeyError, TypeError, AttributeError) as e:
            raise HPDACrateError(
                f"Invalid Ophidia workflow file {wf_file}: {e!r}"
            ) from e

        return args_def, description, name

    def _add_input_args(self, args):
        param_list = []
        # Add workflow argument
        for i, v in enumerate(args):
            wf_param = self.crate.add(
                ContextEntity(
                    self.crate,
                    "#param-arg" + str(i + 1),
                    properties={
                        "@type": "FormalParameter",
                        "conformsTo": {
                            "@id": "https://bioschemas.org/profiles/FormalParameter/1.0-RELEASE"
                        },
                        "name": "arg" + str(i + 1),
                        "position": (i + 1),
                        "additionalType": "String",
                        "description": v,
                    },
                )
            )
            param_list.append(wf_param)

        return param_list

    # TODO Add feature to recover additional info about wf from URL
    def _add_ophidia_workflow(
        self,
        wf_path,
        code_license,
        wf_output_params=None,
        wf_scripts=None,
        wf_environment=None,
        wf_repo=None,
        wf_commit=None,
    ):
        # Check if wf_path exists and it is a json
        wf_path = self._check_json_file(wf_path)

        # Extract info from Ophidia workflow
        args_def, description, name = self._parse_ophidia_json(wf_path)

        # Define Ophidia workflow language (plain JSON DSL)
        ophidia_lang = self._add_ophidia_wf_language()

        # Add the workflow itself
        workflow = self._add_crate_file(
            wf_path,
            dest_path="workflow/workflow.json",
            properties={
                "@type": ["File", "SoftwareSourceCode", "ComputationalWorkflow"],
                "name": name,
                "description": description,
                "license": {"@id": code_license.id},
                "encodingFormat": "application/json",
                "conformsTo": {
                    "@id": "https://bioschemas.org/profiles/ComputationalWorkflow/1.0-RELEASE"
                },
            },
        )
        workflow["programmingLanguage"] = {"@id": ophidia_lang.id}
        # if wf_url:
        #    workflow["identifier"] = wf_url
        if wf_repo:
            workflow["codeRepository"] = wf_repo
        if wf_commit:
            workflow["version"] = wf_commit
        if wf_environment:
            workflow["softwareRequirements"] = [{"@id": wf_environment.id}]
        if wf_output_params:
            workflow["output"] = [{"@id": o.id} for o in wf_output_params]
        if wf_scripts:
            workflow["hasPart"] = [{"@id": s.id} for s in wf_scripts]

        # If arguments are defined in the abstract of the workflow
        if args_def:
            param_list = self._add_input_args(args_def)
            workflow["input"] = [{"@id": p.id} for p in param_list]
        else:
            param_list = None

        return workflow, param_list

    def _add_workflow_run(
        self,
        workflow,
        wf_environment,
        wf_prov,
        wf_outputs,
        wf_scripts,
        wf_org,
        start,
        end,
        args_list,
        args_val_list,
        fdo_catalog,
        datasets,
    ):
        n_params = len(args_list or [])
        n_values = len(args_val_list or [])
        if n_params != n_values:
            raise HPDACrateError(
                f"The workflow defines {n_params} argument(s) but {n_values} value(s) were provided"
            )

        wf_run = self.crate.add(
            ContextEntity(
                self.crate,
                "#workflow-run",
                properties={
                    "@type": "CreateAction",
                    "name": "Execution of workflow: " + workflow["name"],
                    "instrument": [
                        {"@id": workflow.id},
                    ],
                    "actionStatus": "CompletedActionStatus", # We assume to store only completed workflows
                },
            )
        )
        if wf_org:
            wf_run["agent"] = {"@id": wf_org.id}
        if wf_prov:
            wf_run["subjectOf"] = {"@id": wf_prov.id}
        if start and end:
            wf_run["startTime"] = start.strftime(PROV_TIME_FORMAT)
            wf_run["endTime"] = end.strftime(PROV_TIME_FORMAT)
        if wf_outputs:
            wf_run["result"] = [{"@id": o.id} for o in wf_outputs]
        if wf_environment:
            wf_run["containerImage"] = {"@id": wf_environment.id}
        if wf_scripts:
            wf_run["instrument"] += [{"@id": s.id} for s in wf_scripts]

        objects = []
        # Match catalog in arguments if provided
        fdo_catalog_pos = -1
        if fdo_catalog and args_val_list:
            if fdo_catalog["identifier"] in args_val_list:
                fdo_catalog_pos = args_val_list.index(fdo_catalog["identifier"])
            else:
                logger.info(
                    "FDO catalog %s not among the workflow argument values: "
                    "added to the run without a parameter link",
                    fdo_catalog["identifier"],
                )

        if args_list:
            for i, v in enumerate(args_list):
                # Add run-specific parameter values
                if i == fdo_catalog_pos:
                    # The catalog replaces the argument value
                    v["workExample"] = {"@id": fdo_catalog.id}
                    fdo_catalog["exampleOfWork"] = {"@id": v.id}
                    v["additionalType"] = "Collection"
                else:
                    wf_param_val = self.crate.add(
                        ContextEntity(
                            self.crate,
                            "#workflow-run-" + v["name"],
                            properties={
                                "@type": "PropertyValue",
                                "name": v["name"],
                                "value": args_val_list[i],
                                "exampleOfWork": {"@id": v.id}
                            },
                        )
                    )
                    v["workExample"] = {"@id": wf_param_val.id}
                    objects.append({"@id": wf_param_val.id})

        # Add FDO catalog and linked datasets to run
        if fdo_catalog:
            objects.append({"@id": fdo_catalog.id})
            objects += [{"@id": d.id} for d in datasets or []]

        if objects:
            wf_run["object"] = objects

        return wf_run

    # ---- Xarray process (Process Run Crate) ----

    # TODO Improve extraction of info from script
    def _add_xarray_process(
        self,
        process_path,
        code_license,
        process_scripts=None,
        process_environment=None,
        process_repo=None,
        process_commit=None,
        process_name=None,
        process_description=None,
        code_urls=None,
    ):
        # Check if process_path exists and it is a Python script
        xarray_script = self._check_file(process_path)
        mime_type = self._get_mimetype(xarray_script)
        if mime_type != "text/x-python":
            raise HPDACrateError(
                f"Process script must be a Python file: {xarray_script}"
            )

        # Define Xarray language (simple python)
        _, file_name = os.path.split(xarray_script)
        xarray_lang = self._add_language(mime_type)

        # Add the process script itself
        process = self._add_code_file(
            xarray_script,
            dest_path="process/process.py",
            properties={
                "@type": ["File", "SoftwareSourceCode"],
                "name": process_name if process_name else file_name,
                "description": process_description if process_description else "Script for the process",
                "encodingFormat": mime_type,
                "license": {"@id": code_license.id}
            },
            code_urls=code_urls,
        )
        process["programmingLanguage"] = {"@id": xarray_lang.id}
        if process_repo:
            process["codeRepository"] = process_repo
        if process_commit:
            process["version"] = process_commit
        if process_environment:
            process["softwareRequirements"] = [{"@id": process_environment.id}]
        if process_scripts:
            process["hasPart"] = [{"@id": s.id} for s in process_scripts]

        return process

    def _add_process_run(
        self,
        process,
        process_environment,
        process_prov,
        process_outputs,
        process_scripts,
        config_file,
        process_command,
        process_org,
        start,
        end,
        fdo_catalog,
        datasets,
    ):
        # Split process command to extract argument, if any
        # For the PoC we assume something like: python process.py arguments
        try:
            args = shlex.split(process_command)[2:]
        except (ValueError, AttributeError) as e:
            raise HPDACrateError(
                f"Invalid process command {process_command!r}: {e}"
            ) from e

        proc_run = self.crate.add(
            ContextEntity(
                self.crate,
                "#process-run",
                properties={
                    "@type": "CreateAction",
                    "name": "Execution of process: " + process["name"],
                    "instrument": [
                        {"@id": process.id},
                    ],
                    # "process.py" when the script is copied in the crate, the real file name when it is referenced by URL
                    "description": shlex.join(["python", os.path.basename(process.id), *args]),
                    "actionStatus": "CompletedActionStatus", # We assume to store only completed processes
                },
            )
        )
        if process_org:
            proc_run["agent"] = {"@id": process_org.id}
        if process_prov:
            proc_run["subjectOf"] = {"@id": process_prov.id}
        if start and end:
            proc_run["startTime"] = start.strftime(PROV_TIME_FORMAT)
            proc_run["endTime"] = end.strftime(PROV_TIME_FORMAT)
        if process_outputs:
            proc_run["result"] = [{"@id": o.id} for o in process_outputs]
        if process_environment:
            proc_run["containerImage"] = {"@id": process_environment.id}
        if process_scripts:
            proc_run["instrument"] += [{"@id": s.id} for s in process_scripts]

        objects = []
        if config_file:
            # Add run-specific configuration file
            config_path = self._check_file(config_file)
            _, file_name = os.path.split(config_path)
            mime_type = self._get_mimetype(config_path)
            if args:
                logger.warning(
                    "Command line arguments ignored since config_file is provided: %s",
                    args,
                )
            config = self._add_crate_file(
                config_path,
                dest_path="process/" + file_name,
                properties={
                    "@type": ["File"],
                    "name": file_name,
                    "description": "Configuration for the process run.",
                    "encodingFormat": mime_type,
                },
            )
            objects.append({"@id": config.id})
        else:
            if args:
                for i, v in enumerate(args):
                    # Add run-specific parameter values
                    process_param_val = self.crate.add(
                        ContextEntity(
                            self.crate,
                            "#process-run-arg" + str(i+1),
                            properties={
                                "@type": "PropertyValue",
                                "name": "arg" + str(i+1),
                                "value": v,
                            },
                        )
                    )
                    objects.append({"@id": process_param_val.id})

        # Add FDO catalog and linked datasets to run
        if fdo_catalog:
            objects.append({"@id": fdo_catalog.id})
            objects += [{"@id": d.id} for d in datasets or []]

        if objects:
            proc_run["object"] = objects

        return proc_run