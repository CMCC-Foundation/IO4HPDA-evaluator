#!/usr/bin/env python

import pystac_client
import requests
import json
import warnings
from pathlib import Path
import urllib.request
import shutil


class Dtr:
    """ Dtr class: methods to manage Dtr creation (post), deletion (delete), update (put), metadata retrieval (get)
    via DTR REST API (https://dtr-playground.pidconsortium.eu)
    """

    def __init__(self, testmode: bool) -> None:
        """ DTR constructor
        testmode == True uses https://dtr-playground.pidconsortium.eu
        testmode == False uses https://typeapi.lab.pidconsortium.net
        """
        if testmode:
            # API Token Userebene
            self._apiurl = "https://dtr-playground.pidconsortium.eu/"
        else:
            # API Token Userebene
            self._apiurl = "https://typeapi.lab.pidconsortium.net/v1/types/"

        self._headers = {"accept": "application/json", "Content-Type": "application/json"}
        self._testmode = testmode

    def validate(self, dtr: str, payload: str) -> bool:
        headers = {"accept": "text/plain", "Content-Type": "application/json"}
        response = requests.post(self._apiurl + 'validate/' + dtr, data=payload, headers=headers)

        if response.status_code == 200:
            return True
        else:
            return False


class Handle:
    """ Handle class: methods to manage Handle metadata retrieval (get)
    via Handle REST API (https://hdl.handle.net/api/handles/)
    """

    def __init__(self) -> None:
        self._restapi = "https://hdl.handle.net/api/handles/"

    def get(self, handle: str) -> bytes:
        r = requests.get(self._restapi + handle)
        return r.content


class FDO:
    """ FDO class: methods to manage FDO metadata
    via STAC
    """

    def __init__(self, handle: str) -> None:
        # read FDO config type
        self._hdl = handle
        self._json = Handle.get(Handle(), handle)
        self._FDO_type = self._getfdotype(self._json)

        if self._FDO_type == "FDO_ConfigType_5":
            self._typeref = self._getfdorefs("FDO_Type_Ref", self._json)
            self._genreref = self._getfdorefs("FDO_Genre_Ref", self._json)
            self._data = self._getfdorefs("FDO_Data_MD_Locs", self._json)

            # read catalog json
            r = requests.get(self._data)
            self._validated = self._validate(r.text)

            if self._validated:
                with warnings.catch_warnings():
                    warnings.filterwarnings('ignore')
                    self._catalog = pystac_client.Client.open(self._data)

            else:
                self._catalog = None
        else:
            print("<FDO> FDO type not supported")
            self._typeref = None
            self._genreref = None
            self._data = None
            self._validated = False
            self._catalog = None

    @property
    def data(self):
        return self._data

    def printtec(self) -> None:
        parsed = json.loads(self._json)
        print("<FDO> =====================================================")
        print("<FDO> Handle: ", parsed["handle"])
        print("<FDO> Valid Stac catalog: ", self._validated, "title: ", self._catalog.title)
        for i in range(0, len(parsed["values"])):
            print("<FDO> Index: {} Type: {} Value: {}".format(
                parsed["values"][i]["index"],
                parsed["values"][i]["type"],
                parsed["values"][i]["data"]["value"]))
        print("<FDO> =====================================================")

    def showinfo(self) -> None:
        parsed = json.loads(self._json)
        print("<FDO> =======================================================")
        print("<FDO> Handle: ", parsed["handle"])
        print("<FDO> Valid Stac catalog: ", self._validated, "<checked by DTR>")
        if self._catalog is not None:
            print("<FDO> Location: ", self._data)
            print("<FDO> Id: ", self._catalog)
            print("<FDO> Title: ", self._catalog.title)
            print("<FDO> Description: ", self._catalog.description)
        else:
            print("<FDO> No catalog details")
        print("<FDO> =======================================================")

    @classmethod
    def _getfdotype(cls, jsonbytes: bytes) -> str:
        value = cls._getfdorefs("FDO_Profile_Ref", jsonbytes)
        jsb = Handle.get(Handle(), value)
        xurl = cls._getfdorefs("10320/loc", jsb)
        start = xurl.find("<location href=")
        ende = xurl.find("\" weight=")
        url = xurl[start + 16:ende]
        # diese URL meldet - machmal - Server Fehler 500 ???
        # https://typeapi.lab.pidconsortium.net/v1/types/schema/21.T11969/141bf451b18a79d0fe66
        # url = "https://typeregistry.lab.pidconsortium.net/objects/21.T11969/141bf451b18a79d0fe66"
        r = requests.get(url)
        # print(r.json()['name'])
        # wenn https://typeregistry.lab.pidconsortium.net/ob ... dann name sonst title
        return r.json()['name']

    @staticmethod
    def _getfdorefs(key: str, jsonbytes: bytes) -> str:
        js = json.loads(jsonbytes)
        for i in range(0, len(js["values"])):
            if js["values"][i]["type"] == key:
                return js["values"][i]["data"]["value"]

    def _validate(self, payload: str) -> bool:
        return Dtr(False).validate(self._typeref, payload)

    def get_catalogdata(self) -> []:
        return self._catalog.get_collections()

    def _validquery(self, query: dict) -> bool:
        # CEDA query check
        if self._hdl == "21.T14995/bc915619-6220-4c01-aa64-0047c1026bae":
            if query["collection"] != "" and query["query"] != "":
                return True
        return False

    @staticmethod
    def _matches_asset(asset, filetype: str) -> bool:
        href = str(asset.href).lower()
        media_type = (asset.media_type or "").lower()

        match filetype:
            case "nc":
                return (
                        href.endswith(".nc")
                        or media_type in {
                            "application/x-netcdf",
                            "application/netcdf"
                        }
                )
            case "zarr":
                return (
                        href.endswith(".zarr")
                        or "zarr" in media_type
                )
            case _:
                return False

    def showcollectiondata(self, query: dict) -> list[str]:
        # print(f"<FDO> GET data for catalog = {self._catalog} and filter {query}")
        if not query:
            return [
                    f"collection id: {collection.id}; title: {collection.title}"
                    for collection in self._catalog.get_collections()
                   ]

        if not self._validquery(query):
            return []

        search = self._catalog.search(
                collections=[query["collection"]],
                query=query["query"],
                max_items=1)

        filetype = query["filetype"].lower()
        filelist: list[str] = []

        for item in search.items():
            for assetname, asset in item.assets.items():
                if assetname == "reference_file" or not self._matches_asset(asset, filetype):
                    continue
                filelist.append(str(asset.href))

        return filelist


    """ Download files according to the query filter.
    If a download path exists, it becomes the entrance. If verbose is true, the method explains 
    what is happening. The method checks if a file already exists in the download area and if the 
    source and destination have the same file size. If true, the file is skipped. 
    The method returns a list of paths offering all the files that were actually downloaded.
    """
    def getcollectiondata(self, query: dict, downloadpath: Path = None, verbose: bool = False) -> list[Path]:

        if not query or not self._validquery(query):
            return []

        search = self._catalog.search(
                collections=[query["collection"]],
                query=query["query"],
                max_items=1)

        filelist: list[Path] = []
        filetype = query["filetype"].lower()

        for item in search.items():
            targetdir = (
                Path(item.collection_id) / item.id
                if not downloadpath
                else Path(downloadpath) / item.collection_id / item.id
            )

            targetdir.mkdir(parents=True, exist_ok=True)

            for assetname, asset in item.assets.items():
                if assetname == "reference_file" or not self._matches_asset(asset, filetype):
                    continue
                destination = targetdir / Path(asset.href).name

                with urllib.request.urlopen(asset.href) as strp:
                    sizebsrc = strp.length
                    if destination.exists():
                        sizebdest = destination.stat().st_size
                    else:
                        sizebdest = 0
                    if sizebsrc is not None and sizebsrc == sizebdest:
                        if verbose:
                            print(f"{destination} aready exists -> SKIP")
                        continue
                    if verbose:
                        print(f"Download {asset.href} length in bytes {sizebsrc}")

                    with destination.open("wb") as fp:
                        shutil.copyfileobj(strp, fp)

                filelist.append(destination)

        return filelist


def main():
    # CEDA STAC demo
    # open CEDA STAC catalog using FDO
    fdo = FDO("21.T14995/bc915619-6220-4c01-aa64-0047c1026bae")
    # show some FDO details
    fdo.showinfo()

    # show CEDA catalog collection entries - method 1
    collections = fdo.get_catalogdata()
    for coll in collections:
        print(coll)

    # show CEDA catalog collection entries - method 2
    print(fdo.showcollectiondata({}))

    # get CEDA CMIP6 collection data
    # example 1
    query = {"collection": "cmip6",
             "filetype": "nc",
             "query": {"cmip6:variable_id": {"eq": "tas"},
                       "cmip6:institution_id": {"eq": "MPI-M"},
                       "cmip6:frequency": {"eq": "mon"},
                       "cmip6:source_id": {"eq": "MPI-ESM1-2-LR"}}}

    files = fdo.showcollectiondata(query)
    print(f"# files found: {len(files)}")
    print(files)
    files = fdo.getcollectiondata(query, Path("downloadarea"), True)
    print(f"# files downloaded: {len(files)}")
    print(files)

    # example 2
    query = {"collection": "cmip6",
             "filetype": "nc",
             "query": {"cmip6:variable_id": {"eq": "tasmin"},
                       "cmip6:experiment_id": {"eq": "ssp245"},
                       "cmip6:institution_id": {"eq": "CMCC"},
                       "cmip6:frequency": {"eq": "day"},
                       "cmip6:source_id": {"eq": "CMCC-ESM2"}}}

    files = fdo.showcollectiondata(query)
    print(f"# files found: {len(files)}")
    print(files)

    # other testcases
    """    
    CMCC/CMCC-ESM2/{scenario}/r1i1p1f1/day/
    where {scenario} is ssp126, ssp245, ssp370, ssp585 if available.
    """
    print("=====================================================")
    print("CMCC/CMCC-ESM2/{scenario}/r1i1p1f1/day/")
    query = {"collection": "cmip6",
             "filetype": "nc",
             "query": {"cmip6:variable_id": {"eq": "tas"},
                       "cmip6:experiment_id": {"eq": "ssp126"},
                       "cmip6:variant_label": {"eq": "r1i1p1f1"},
                       "cmip6:institution_id": {"eq": "CMCC"},
                       "cmip6:frequency": {"eq": "day"},
                       "cmip6:source_id": {"eq": "CMCC-ESM2"}}}
    files = fdo.showcollectiondata(query)
    print(f"# files found: {len(files)}")
    print(files)
    files = fdo.getcollectiondata(query, Path("DOWNLOADS"), True)
    print(f"# files downloaded: {len(files)}")
    print(files)
    print("=====================================================")

    """
    NCC/NorESM2-MM/{scenario}/r1i1p1f1/day/
    where {scenario} is ssp126, ssp245, ssp370, ssp585 if available.
    """
    print("=====================================================")
    print("NCC/NorESM2-MM/{scenario}/r1i1p1f1/day/")
    query = {"collection": "cmip6",
             "filetype": "nc",
             "query": {"cmip6:variable_id": {"eq": "tas"},
                       "cmip6:experiment_id": {"eq": "ssp126"},
                       "cmip6:variant_label": {"eq": "r1i1p1f1"},
                       "cmip6:institution_id": {"eq": "NCC"},
                       "cmip6:frequency": {"eq": "day"},
                       "cmip6:source_id": {"eq": "NorESM2-MM"}}}
    files = fdo.showcollectiondata(query)
    print(f"# files found: {len(files)}")
    print(files)
    print("=====================================================")

    """
    NCAR/CESM2/{scenario}/r1i1p1f1/day/
    where {scenario} is ssp126, ssp245, ssp370, ssp585 if available.
    """
    print("=====================================================")
    print("NCAR/CESM2/{scenario}/r1i1p1f1/day/")
    query = {"collection": "cmip6",
             "filetype": "nc",
             "query": {"cmip6:variable_id": {"eq": "tas"},
                       "cmip6:experiment_id": {"eq": "historical"},
                       "cmip6:variant_label": {"eq": "r1i1p1f1"},
                       "cmip6:institution_id": {"eq": "NCAR"},
                       "cmip6:frequency": {"eq": "day"},
                       "cmip6:source_id": {"eq": "CESM2"}}}
    files = fdo.showcollectiondata(query)
    print(f"# files found: {len(files)}")
    print(files)
    print("=====================================================")

    """
    MPI-M/MPI-ESM1-2-HR/{scenario}/r1i1p1f1/day/
    where {scenario} is ssp126, ssp245, ssp370, ssp585 if available.
    """
    print("=====================================================")
    print("MPI-M/MPI-ESM1-2-HR/{scenario}/r1i1p1f1/day/")
    query = {"collection": "cmip6",
             "filetype": "nc",
             "query": {"cmip6:variable_id": {"eq": "tas"},
                       "cmip6:experiment_id": {"eq": "historical"},
                       "cmip6:variant_label": {"eq": "r1i1p1f1"},
                       "cmip6:institution_id": {"eq": "MPI-M"},
                       "cmip6:frequency": {"eq": "day"},
                       "cmip6:source_id": {"eq": "MPI-ESM1-2-HR"}}}
    files = fdo.showcollectiondata(query)
    print(f"# files found: {len(files)}")
    print(files)
    files = fdo.getcollectiondata(query, Path(""), True)
    print(f"# files downloaded: {len(files)}")
    print(files)
    print("=====================================================")

    """
    CMCC/CMCC-CM2-VHR4/highres-future/r1i1p1f1/6hrPlevPt/
    """
    print("=====================================================")
    print("CMCC/CMCC-CM2-VHR4/highres-future/r1i1p1f1/6hrPlevPt/")
    query = {"collection": "cmip6",
             "filetype": "nc",
             "query": {"cmip6:variable_id": {"eq": "tas"},
                       "cmip6:experiment_id": {"eq": "highres-future"},
                       "cmip6:variant_label": {"eq": "r1i1p1f1"},
                       "cmip6:institution_id": {"eq": "CMCC"},
                       "cmip6:table_id": {"eq": "6hrPlevPt"},
                       "cmip6:source_id": {"eq": "CMCC-CM2-VHR4"}}}
    files = fdo.showcollectiondata(query)
    print(f"# files found: {len(files)}")
    print(files)
    print("=====================================================")

    """
    EC-Earth-Consortium/EC-Earth3P-HR/highres-future/r1i1p2f1/6hrPlevPt/
    """
    print("=====================================================")
    print("EC-Earth-Consortium/EC-Earth3P-HR/highres-future/r1i1p2f1/6hrPlevPt/")
    query = {"collection": "cmip6",
             "filetype": "nc",
             "query": {"cmip6:variable_id": {"eq": "tas"},
                       "cmip6:experiment_id": {"eq": "highres-future"},
                       "cmip6:variant_label": {"eq": "r1i1p2f1"},
                       "cmip6:institution_id": {"eq": "EC-Earth-Consortium"},
                       "cmip6:table_id": {"eq": "6hrPlevPt"},
                       "cmip6:source_id": {"eq": "EC-Earth3P-HR"}}}
    files = fdo.showcollectiondata(query)
    print(f"# files found: {len(files)}")
    print(files)
    print("=====================================================")

    """
    MPI-M/MPI-ESM1-2-HR/highres-future/r1i1p1f1/6hrPlevPt/
    """
    print("=====================================================")
    print("MPI-M/MPI-ESM1-2-HR/highres-future/r1i1p1f1/6hrPlevPt/")
    query = {"collection": "cmip6",
             "filetype": "nc",
             "query": {"cmip6:variable_id": {"eq": "tas"},
                       "cmip6:experiment_id": {"eq": "highres-future"},
                       "cmip6:variant_label": {"eq": "r1i1p1f1"},
                       "cmip6:institution_id": {"eq": "MPI-M"},
                       "cmip6:table_id": {"eq": "6hrPlevPt"},
                       "cmip6:source_id": {"eq": "MPI-ESM1-2-HR"}}}
    files = fdo.showcollectiondata(query)
    print(f"# files found: {len(files)}")
    print(files)
    print("=====================================================")

    """
    CNRM-CERFACS/CNRM-CM6-1-HR/highres-future/r1i1p1f2/6hrPlevPt/
    """
    print("=====================================================")
    print("CNRM-CERFACS/CNRM-CM6-1-HR/highres-future/r1i1p1f2/6hrPlevPt/")
    query = {"collection": "cmip6",
             "filetype": "nc",
             "query": {"cmip6:variable_id": {"eq": "tas"},
                       "cmip6:experiment_id": {"eq": "highres-future"},
                       "cmip6:variant_label": {"eq": "r1i1p1f2"},
                       "cmip6:institution_id": {"eq": "CNRM-CERFACS"},
                       "cmip6:table_id": {"eq": "6hrPlevPt"},
                       "cmip6:source_id": {"eq": "CNRM-CM6-1-HR"}}}
    files = fdo.showcollectiondata(query)
    print(f"# files found: {len(files)}")
    print(files)
    print("=====================================================")


if __name__ == "__main__":
    main()

