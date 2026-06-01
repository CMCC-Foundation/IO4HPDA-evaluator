# Copyright (c) 2025 Beate Kruess, DKRZ
#
# This software is provided "as is" without any express or implied warranties.
# You may use, copy, modify, and distribute this file in accordance with the
# terms of the MIT license.

import pystac_client
import requests
import json
import warnings
import urllib.request
import os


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
        # self._headers = {"Content-Type: application/json"}
        # self._headers = {"accept": "application/json", "authorization": f"Bearer {self._jwt}"}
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
    def __init__(self) -> None:
        self._restapi = "https://hdl.handle.net/api/handles/"

    def get_handle(self, handle: str) -> bytes:
        r = requests.get(self._restapi + handle)
        return r.content


class FDO:
    def __init__(self, handle: str) -> None:
        # read FDO config type
        self._hdl = handle
        self._json = Handle.get_handle(Handle(), handle)
        self._FDO_type = self._getfdotype(self._json)

        if self._FDO_type == "FDO_ConfigType_5":
            self._typeref = self._getfdorefs("FDO_Type_Ref", self._json)
            self._genreref = self._getfdorefs("FDO_Genre_Ref", self._json)
            self._data = self._getfdorefs("FDO_Data_MD_Locs", self._json)
            # self._rightsref = Handle.get_handle(Handle(), self._MDrefs.replace("[", "").replace("]", ""))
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
        jsb = Handle.get_handle(Handle(), value)
        xurl = cls._getfdorefs("10320/loc", jsb)
        start = xurl.find("<location href=")
        ende = xurl.find("\" weight=")
        url = xurl[start+16:ende]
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

    def getcollectiondata(self, cat: str, query: {}, mode: str) -> list:
        print("<FDO> load data for catalog = ", cat)
        print("<FDO> filter = ", query)
        result = []

        if mode == "SHOW":
            if len(query) == 0:
                li = 0
                try:
                    for collection in self._catalog.get_collections():
                        print(li, ": ", collection.id, ' ', collection.title)
                        li = li + 1
                except:
                    print("<FDO> It's not possible to read this catalog: ", cat)

            else:
                if cat == "Ceda":
                    search = self._catalog.search(
                            collections=["cmip6"], query=query,
                            #query={"cmip6:variable_id": {"eq": "tas"},
                            #       "cmip6:experiment_id": {"eq": exp},
                            #       "cmip6:institution_id": {"eq": "MPI-M"},
                            #       "cmip6:frequency": {"eq": "mon"},
                            #       "cmip6:source_id": {"eq": "MPI-ESM1-2-LR"}},
                            max_items=1)

                    li = 0
                    for item in search.items():
                        # print(item.id, item.assets, item.properties, item.extra_fields)
                        download_path = os.path.join(item.collection_id, item.id)
                        for name, asset in item.assets.items():
                            if name != "reference_file" and ".nc" in asset.href:
                                li = li + 1
                                #print(li, ": ", asset.href, os.path.join(download_path, os.path.basename(asset.href)))
                                #result.append(asset.href)
                                result.append(os.path.join(download_path, os.path.basename(asset.href)))

                else:
                    for collection in self._catalog.get_collections():
                        if collection.id == query.get("id") or collection.title == query.get("title"):
                            print(collection.id, collection.title, collection.description)
                            break

                        if cat == 'Clm_air.temp_era5.copernicus':
                            li = 0
                            for item in collection.get_items():
                                # print(item.id, item.assets, item.properties, item.extra_fields)
                                download_path = os.path.join(item.collection_id, item.id)
                                for name, asset in item.assets.items():
                                    if name == query.get("name"):
                                        li = li + 1
                                        #print(li, ": ", name, asset.href, os.path.join(download_path, os.path.basename(asset.href)))
                                        result.append(asset.href)

                        elif cat == 'Copernicus':
                            print("<FDO> catalog does not support item search")
                            print("<FDO> use extra_fields parameter: ", collection.extra_fields.get("sci:doi"))
                            # https://doi.org/10.24381/cds.68d2bb30
                            # r = requests.get("https://doi.org/10.24381/cds.68d2bb30")
                            # print(r.content)

        elif mode == "GET":
            if cat == "Ceda":
                import ssl
                ssl._create_default_https_context = ssl._create_unverified_context
                search = self._catalog.search(
                        collections=["cmip6"], query=query,
                        #query={"cmip6:variable_id": {"eq": "tas"},
                        #       "cmip6:experiment_id": {"eq": exp},
                        #       "cmip6:institution_id": {"eq": "MPI-M"},
                        #       "cmip6:frequency": {"eq": "mon"},
                        #       "cmip6:source_id": {"eq": "MPI-ESM1-2-LR"}},
                        max_items=1)
                for item in search.items():
                    download_path = os.path.join(item.collection_id, item.id)
                    if not os.path.exists(download_path):
                        os.makedirs(download_path, exist_ok=True)
                    for name, asset in item.assets.items():
                        if name != "reference_file" and ".nc" in asset.href:
                            target = os.path.join(download_path, os.path.basename(asset.href))
                            if not os.path.exists(download_path):
                                print("<FDO> get: ", asset.href)
                                urllib.request.urlretrieve(asset.href, target)
                            #result.append(asset.href)
                            result.append(os.path.join(download_path, os.path.basename(asset.href)))

            elif cat == "Copernicus":
                print("<FDO> get: 1ac0fa590cde16b446a279caaef8be97.nc")

        return result

def main():

    # Orcestra catalogue
    fdo = FDO("21.T14995/1554ed15-276a-4ddf-b35d-bd3625c6bb86")
    fdo.showinfo()
    # show collection list
    query = {}
    fdo.getcollectiondata("Orcestra", query, "SHOW")

    # ESA catalogue
    fdo = FDO("21.T14995/3cd32f8d-0baa-4849-854d-a7b75ac6d92e")
    fdo.showinfo()
    # show collection list
    query = {}
    fdo.getcollectiondata("Esamaap", query, "SHOW")
    # show only EarthCARE ESA L2 Products
    query = {"title": "EarthCARE ESA L2 Products"}
    fdo.getcollectiondata("Esamaap", query, "SHOW")

    # Ceda Stac für z.B. CMIP6, hier könnte der Download im Notebook gezeigt werden
    fdo = FDO("21.T14995/bc915619-6220-4c01-aa64-0047c1026bae")
    query = {"cmip6:variable_id": {"eq": "tas"},
             "cmip6:institution_id": {"eq": "MPI-M"},
             "cmip6:frequency": {"eq": "mon"},
             "cmip6:source_id": {"eq": "MPI-ESM1-2-LR"}},
    # Stac Item Anzeige
    fdo.getcollectiondata("Ceda", query, "SHOW")

    # Stac Item Download
    #fdo.getcollectiondata("Ceda", query, "GET")

    # ERA5 Tif, nur Demo, Daten werden nicht gebraucht
    fdo = FDO("21.T14995/d9a69c0d-1599-4560-ae2f-e0fc2427db14")
    fdo.showinfo()
    query = {}
    #fdo.getcollectiondata("Clm_air.temp_era5.copernicus", query, "SHOW")

    query = {"title": "ERA5 monthly land air temperature",
             "name": "clm_air.temp_era5.copernicus_av_1km"}

    # fdo.getcollectiondata("Clm_air.temp_era5.copernicus", query, "SHOW")

    # ERA5 Copernicus, leider müssen die Daten manuell geladen werden, ebenfalls nur Demo
    fdo = FDO("21.T14995/e4ee4e6e-84c4-47b0-ab5c-b70efaab7808")
    fdo.showinfo()
    query = {"title": "ERA5-Land monthly averaged data from 1950 to present",
             "variable": "t2m"}

    # fdo.getcollectiondata("Copernicus", query, "SHOW")
    #fdo.getcollectiondata("Copernicus", query, "GET")



if __name__ == "__main__":
    main()
