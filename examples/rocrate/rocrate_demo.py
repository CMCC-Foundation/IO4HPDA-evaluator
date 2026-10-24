"""
This class allows to create and writes a full crate directory containing ro-crate-metadata.json
plus payload files (workflow, helper scripts, provenance and output files).

Install the dependency first:
    pip install rocrate roc-validator requests
"""

import json
import mimetypes
import os
import re
from datetime import datetime

import requests
from rocrate.model.computerlanguage import ComputerLanguage
from rocrate.model.contextentity import ContextEntity
from rocrate.model.softwareapplication import SoftwareApplication
from rocrate.rocrate import ROCrate
from rocrate_validator import models, services


class WorkflowCrateDemo:
    def _check_json_file(self, json_path):
        json_path = os.path.abspath(json_path)
        if (
            os.path.exists(json_path)
            and os.path.isfile(json_path)
            and self._get_mimetype(json_path) == "application/json"
        ):
            return json_path
        else:
            print("File does not exists or is not a JSON file")
            return None

    @staticmethod
    def _parse_w3c_prov(prov_path):
        with open(prov_path, "r") as j:
            try:
                contents = json.loads(j.read())
                activity = contents["activity"]
                wf_start = wf_end = None
                for i, (k, v) in enumerate(activity.items()):
                    start = datetime.strptime(v["prov:startTime"], "%Y-%m-%dT%H:%M:%S")
                    end = datetime.strptime(v["prov:endTime"], "%Y-%m-%dT%H:%M:%S")
                    if wf_start is None or start < wf_start:
                        wf_start = start
                    if wf_end is None or end > wf_end:
                        wf_end = end

                    return wf_start, wf_end
            except ValueError as e:
                print(e)
                return None

    # THIS ASSUMES PROVENANCE IS IN W3C-PROV STANDARD
    def _add_provenance(self, prov_path=None, prov_pid=None):
        if prov_path:
            prov_path = self._check_json_file(prov_path)
            if prov_path:
                prov_file = self.crate.add_file(
                    prov_path,
                    dest_path="provenance/provenance.json",
                    properties={
                        "name": "W3C PROV-O provenance record for the workflow run",
                        "description": "Formal provenance description of the workflow execution, expressed in PROV-O",
                        "encodingFormat": "application/json",
                        "conformsTo": {"@id": "https://www.w3.org/TR/prov-json/"},
                    },
                )
                if prov_pid:
                    prov_file["identifier"] = prov_pid
                start, end = self._parse_w3c_prov(prov_path)
            else:
                prov_file = start = end = None
        else:
            prov_file = start = end = None

        return prov_file, start, end

    @staticmethod
    def _get_dockerhub_info(docker_spec):
        # Parse namespace, repo and tag from docker image
        base_url = "https://hub.docker.com"
        m = re.search(r"([^/]+)/([^/:]+)(?::(.+))?$", docker_spec)
        namespace, repo, tag = m.group(1), m.group(2), m.group(3)
        if not tag:
            tag = "latest"

        repo_info = requests.get(
            f"https://hub.docker.com/v2/repositories/{namespace}/{repo}/"
        ).json()
        tag_info = requests.get(
            f"https://hub.docker.com/v2/repositories/{namespace}/{repo}/tags/{tag}/"
        ).json()

        return {
            "url": f"{base_url}/{namespace}/{repo}:{tag}",
            "image_name": f"{namespace}/{repo}",
            "description": repo_info.get("description"),
            "tag": tag_info.get("name"),
            "digest": tag_info.get("digest"),
        }

    def _add_environment(self, docker_spec=None, license=None):
        if docker_spec and license:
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
                        "description": res["description"],
                        "license": {"@id": license.id},
                        "sha256": res["digest"],
                        "url": res["url"],
                        "additionalType": {
                            "@id": "https://w3id.org/ro/terms/workflow-run#DockerImage"
                        },
                    },
                )
            )
        else:
            docker_image = None

        return docker_image

    # FIXED FOR OPHIDIA WORKFLOWS
    def _ophidia_wf_type(self):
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

    @staticmethod
    def _parse_ophidia_json(wf_file):
        with open(wf_file, "r") as j:
            try:
                contents = json.loads(j.read())
                name = contents["name"]
                abstract = contents["abstract"]
                args_count = abstract.count("$")
                args_def = abstract.split("$")[1:]
                description = abstract.split("$")[0]
                if len(args_def) != args_count:
                    print("Error in matching arguments in abstract definition")
                    return None
                else:
                    return args_def, description, name
            except ValueError as e:
                print(e)
                return None

    def _build_input_args(self, args):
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
    def _setup_oph_workflow(
        self,
        wf_path,
        license,
        wf_output_list=None,
        wf_scripts=None,
        wf_environment=None,
        wf_repo=None,
        wf_commit=None,
    ):

        # Check if wf_path exists and it is a json
        wf_path = self._check_json_file(wf_path)
        if not wf_path:
            return None, None

        # Extract info from Ophidia workflow
        args_def, description, name = self._parse_ophidia_json(wf_path)

        # Define Ophidia workflow language (plain JSON DSL)
        oph_lang = self._ophidia_wf_type()

        # Add the workflow itself
        workflow = self.crate.add_file(
            wf_path,
            dest_path="workflow/workflow.json",
            properties={
                "@type": ["File", "SoftwareSourceCode", "ComputationalWorkflow"],
                "name": name,
                "description": description,
                "license": {"@id": license.id},
                "conformsTo": {
                    "@id": "https://bioschemas.org/profiles/ComputationalWorkflow/1.0-RELEASE"
                },
            },
        )
        workflow["programmingLanguage"] = {"@id": oph_lang.id}
        # if wf_url:
        #    workflow["identifier"] = wf_url
        if wf_repo:
            workflow["codeRepository"] = wf_repo
        if wf_commit:
            workflow["version"] = wf_commit
        if wf_environment:
            workflow["softwareRequirements"] = [{"@id": wf_environment.id}]
        if wf_output_list:
            workflow["output"] = [{"@id": o.id} for o in wf_output_list]
        if wf_scripts:
            workflow["hasPart"] = [{"@id": s.id} for s in wf_scripts]

        # If arguments are defined in the abstract of the workflow
        if args_def:
            param_list = self._build_input_args(args_def)
            workflow["input"] = [{"@id": p.id} for p in param_list]
        else:
            param_list = None

        return workflow, param_list

    def _workflow_run(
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
    ):

        if args_list and args_val_list and len(args_list) != len(args_val_list):
            print("Error in matching arguments provided with those in the workflow")
            return None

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
                },
            )
        )
        if wf_org:
            wf_run["agent"] = {"@id": wf_org.id}
        if wf_prov:
            wf_run["subjectOf"] = {"@id": wf_prov.id}
        if start and end:
            wf_run["startTime"] = start.strftime("%Y-%m-%dT%H:%M:%S")
            wf_run["endTime"] = end.strftime("%Y-%m-%dT%H:%M:%S")
        if wf_outputs:
            wf_run["result"] = [{"@id": o.id} for o in wf_outputs]
        if wf_environment:
            wf_run["containerImage"] = {"@id": wf_environment.id}
        if wf_scripts:
            wf_run["instrument"] += (*[{"@id": s.id} for s in wf_scripts],)

        self.crate.root_dataset["mentions"] = {"@id": wf_run.id}

        if args_list:
            wf_run["object"] = []
            for i, v in enumerate(args_list):
                # Add run-specific parameter values
                wf_param_val = self.crate.add(
                    ContextEntity(
                        self.crate,
                        "#workflow-run-" + v["name"],
                        properties={
                            "@type": "PropertyValue",
                            "name": v["name"],
                            "value": args_val_list[i],
                            "exampleOfWork": {"@id": v.id},
                        },
                    )
                )
                v["workExample"] = {"@id": wf_param_val.id}
                wf_run["object"] += [{"@id": wf_param_val.id}]

        return wf_run

    @staticmethod
    def _get_mimetype(filename):
        mime, _ = mimetypes.guess_type(filename)
        return mime or "application/octet-stream"

    @staticmethod
    def _check_output_file(output_path):
        output_path = os.path.abspath(output_path)
        if os.path.exists(output_path) and os.path.isfile(output_path):
            return output_path
        else:
            print("Output file does not exists:" + output_path)
            return None

    def _add_output_files(self, output_names):
        mimetypes.add_type("application/x-netcdf", ".nc")

        # Check if output name is defined and whether it is a single file or a list of files
        if output_names:
            output_files = []
            out_list = []
            if isinstance(output_names, str):
                output_names = [output_names]

            if isinstance(output_names, (list, tuple)):
                for i, v in enumerate(output_names):
                    v = self._check_output_file(v)
                    if not v:
                        return None
                    _, file_name = os.path.split(v)
                    file_type = self._get_mimetype(v)
                    # Add Formal parameter and its value
                    wf_out = self.crate.add(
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
                                "description": "Result "
                                + str(i + 1)
                                + " of the workflow run.",
                                "encodingFormat": file_type,
                            },
                        )
                    )
                    out_list.append(wf_out)
                    of = self.crate.add_file(
                        v,
                        dest_path="data/" + file_name,
                        properties={
                            "name": file_name,
                            "description": "Result "
                            + str(i + 1)
                            + " of the workflow run.",
                            "encodingFormat": file_type,
                            "exampleOfWork": {"@id": wf_out.id},
                        },
                    )
                    output_files.append(of)
                    wf_out["workExample"] = {"@id": of.id}
            else:
                print("Output file[s] not properly defined")
                return None
        else:
            out_list = output_files = None

        return out_list, output_files

    def _add_organization(self, name, url):
        if name and url:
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
        else:
            org = None

        return org

    def _add_language(self, file_type):
        # Define default language entities for script
        # Only supports Python or Bash scripts (versions are fixed for the demo)
        if file_type == "text/x-python":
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
        elif file_type == "application/x-sh":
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
            print("Language not supported")
            lang = None

        return lang

    def _add_workflow_scripts(self, wf_scripts, wf_repo, wf_commit, license):
        # Check if wf scripts is defined and whether it is a single file or a list of files
        if wf_scripts:
            scripts = []
            if isinstance(wf_scripts, str):
                wf_scripts = [wf_scripts]

            if isinstance(wf_scripts, (list, tuple)):
                for i, v in enumerate(wf_scripts):
                    v = self._check_output_file(v)
                    if not v:
                        return None
                    _, file_name = os.path.split(v)
                    file_type = self._get_mimetype(v)
                    lang = self._add_language(file_type)
                    script = self.crate.add_file(
                        v,
                        dest_path="workflow/" + file_name,
                        properties={
                            "@type": ["File", "SoftwareSourceCode"],
                            "name": file_name,
                            "description": "Script used for the workflow run.",
                            "encodingFormat": file_type,
                            "license": {"@id": license.id},
                        },
                    )
                    if lang:
                        script["programmingLanguage"] = {"@id": lang.id}
                    if wf_repo:
                        script["codeRepository"] = wf_repo
                    if wf_commit:
                        script["version"] = wf_commit
                    scripts.append(script)
            else:
                print("Script files not properly defined")
                return None
        else:
            scripts = None

        return scripts

    def __init__(self, new_crate):
        self.crate = new_crate

    @classmethod
    def from_args(
        cls,
        rocrate_name,
        rocrate_description,
        rocrate_keyword,
        rocrate_pid,
        wf_file,
        org_name=None,
        org_url=None,
        wf_repo=None,
        wf_commit=None,
        wf_scripts=None,
        args_val=None,
        env=None,
        prov_filename=None,
        prov_pid=None,
        output_names=None,
    ):
        # Define ROCrate object
        new_crate = cls(ROCrate(version="1.3"))

        # Define default license entities (fixed for the demonstrator)
        cc_by = new_crate.crate.add(
            ContextEntity(
                new_crate.crate,
                "https://creativecommons.org/licenses/by/4.0/",
                properties={
                    "@type": "CreativeWork",
                    "name": "CC BY 4.0",
                    "description": "Creative Commons Attribution 4.0 International License.",
                },
            )
        )
        gpl3 = new_crate.crate.add(
            ContextEntity(
                new_crate.crate,
                "https://spdx.org/licenses/GPL-3.0-only.html",
                properties={
                    "@type": "CreativeWork",
                    "name": "GPL-3.0-only",
                    "description": "GNU General Public License v3.0 only.",
                },
            )
        )

        # Fixed entities for Workflow run RO Crate
        schemas = []
        schemas.append(
            new_crate.crate.add(
                ContextEntity(
                    new_crate.crate,
                    "https://w3id.org/ro/wfrun/process/0.6",
                    properties={
                        "@type": ["CreativeWork", "Profile"],
                        "name": "Process Run Crate",
                        "version": "0.6",
                    },
                )
            )
        )
        schemas.append(
            new_crate.crate.add(
                ContextEntity(
                    new_crate.crate,
                    "https://w3id.org/ro/wfrun/workflow/0.6",
                    properties={
                        "@type": ["CreativeWork", "Profile"],
                        "name": "Workflow Run Crate",
                        "version": "0.6",
                    },
                )
            )
        )
        schemas.append(
            new_crate.crate.add(
                ContextEntity(
                    new_crate.crate,
                    "https://w3id.org/workflowhub/workflow-ro-crate/1.1",
                    properties={
                        "@type": ["CreativeWork", "Profile"],
                        "name": "Workflow RO-Crate",
                        "version": "1.1",
                    },
                )
            )
        )

        # Add organization
        org = new_crate._add_organization(org_name, org_url)

        # Root entity metadata
        new_crate.crate.name = rocrate_name
        new_crate.crate.description = rocrate_description
        new_crate.crate.datePublished = datetime.now().strftime("%Y-%m-%d")
        new_crate.crate.license = cc_by
        new_crate.crate.root_dataset["identifier"] = rocrate_pid
        new_crate.crate.root_dataset["keywords"] = rocrate_keyword
        new_crate.crate.root_dataset["conformsTo"] = [{"@id": s.id} for s in schemas]

        if org:
            new_crate.crate.root_dataset["publisher"] = {"@id": org.id}

        # Include helper scripts if defined for the workflow (license fixed to GPLv3 for the demonstrator)
        script_files = new_crate._add_workflow_scripts(
            wf_scripts, wf_repo, wf_commit, gpl3
        )

        # Include the Docker image from the workflow run
        docker_image = new_crate._add_environment(env, gpl3)

        # Include the provenance record from the workflow run
        prov_file, start, end = new_crate._add_provenance(prov_filename, prov_pid)

        # Include output data from the workflow run
        output_list, output_files = new_crate._add_output_files(output_names)

        # Define Ophidia workflow and arguments
        workflow, param_list = new_crate._setup_oph_workflow(
            wf_file, gpl3, output_list, script_files, docker_image, wf_repo, wf_commit
        )

        if not workflow:
            return

        # Define workflow run and argument values
        run = new_crate._workflow_run(
            workflow,
            docker_image,
            prov_file,
            output_files,
            script_files,
            org,
            start,
            end,
            param_list,
            args_val,
        )

        if not run:
            return

        new_crate.crate.root_dataset["mainEntity"] = {"@id": workflow.id}
        new_crate.crate.root_dataset["mentions"] = {"@id": run.id}

        if prov_file:
            prov_file["about"] = {"@id": run.id}

        # Fixed to latest profile (1.3) + workflow run additional terms (for containerImage)
        new_crate.crate.metadata.extra_contexts = [
            "https://w3id.org/ro/terms/workflow-run/context"
        ]

        return new_crate

    @classmethod
    def from_file(cls, rocrate_path):
        return cls(ROCrate(rocrate_path))

    def write_crate(self, rocrate_path="test-crate", compressed=False):
        # Check path and create ROcrate path
        full_path = os.path.abspath(rocrate_path)
        if os.path.isfile(full_path):
            print("Error the rocrate path is not valid")
            return
        os.makedirs(full_path, exist_ok=True)

        if compressed:
            self.crate.write_zip(full_path + ".zip")
            print("Crate written to: " + full_path + ".zip")
        else:
            self.crate.write(full_path)
            print(f"Crate written to: {full_path}")
        print(
            f"Metadata file:    {os.path.abspath(os.path.join(rocrate_path, 'ro-crate-metadata.json'))}"
        )

    def show_all_entities(self):
        for e in self.crate.get_entities():
            print(e.id, e.type)

    def show_entity(self, entity_id):
        e = self.crate.dereference(entity_id)
        print(e.properties())

    def get_entity(self, entity_id):
        e = self.crate.dereference(entity_id)
        return e.properties()

    def show_environment(self):
        for e in self.crate.get_entities():
            if e.type == "ContainerImage":
                if e.url:
                    print("Get Docker image from: " + e.url)
                else:
                    print("No Docker image URL defined in RO-Crate")
                return

    @staticmethod
    def validate(path):
        # First check JSON
        filename = path + "/ro-crate-metadata.json"
        with open(filename) as file:
            try:
                _ = json.load(file)
                print("RO-Crate Metadata JSON is valid")
            except json.decoder.JSONDecodeError:
                print("RO-Crate Metadata JSON is invalid")
                return False

        settings = services.ValidationSettings(
            rocrate_uri=path,
            # Set the identifier of the RO-Crate profile (fixed for the demonstrator)
            profile_identifier="ro-crate-1.3",
            requirement_severity=models.Severity.REQUIRED,
        )

        # Call the validation service with the settings
        result = services.validate(settings)

        # Check if the validation was successful
        if not result.has_issues():
            print("RO-Crate is valid!")
            return True
        else:
            print("RO-Crate is invalid!")
            for issue in result.get_issues():
                # Every issue object has a reference to the check that failed, the severity of the issue, and a message describing the issue.
                print(
                    f'Detected issue of severity {issue.severity.name} with check "{issue.check.identifier}": {issue.message}'
                )
            return False
