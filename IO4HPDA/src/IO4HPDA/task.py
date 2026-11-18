from abc import ABC, abstractmethod
from .dataloader import IO4HPDADataLoader
from .registry import register

class IO4HPDATask(ABC):

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        register(cls)

    def __init__(self, name: str = 'Task', dataloader: IO4HPDADataLoader = None):
        self.name = name
        self.dataloader = dataloader

    def prepare_data(self):
        if self.dataloader is not None:
            self.dataloader.load()

    @abstractmethod
    def run(self):
        """Override this method with the task implementation that must be measured"""
        pass

    @classmethod
    def publish_yprov_from_dict(cls, name: str = None, json_data: str = None, yprov_endpoint: str = None, yprov_token: str = None):
        if json_data is None or yprov_endpoint is None or yprov_token is None:
            print("[*] yProv parameters are not given, provenance publication is not allowed")
            return None
        try:
            import json
            json_data = json.loads(json_data)
        except ImportError:
            print("[*] json is not installed, provenance publication is not allowed")
            return None
        try:
            import requests
        except ImportError:
            print("[*] requests is not installed, provenance publication is not allowed")
            return None
        url = yprov_endpoint.rstrip("/") + "/documents"
        headers = {"Content-Type": "application/json", "Authorization": f"Bearer {yprov_token}"}
        files = {"document_data": json_data}
        print(f"[*] Publish provenance on {yprov_endpoint}...", flush = True)
        try:
            response = requests.post(url, headers=headers, json=files, timeout=120)
        except Exception:
            print("[+] Failed to upload the provenance")
            return None
        print(f"[+] Provenance uploaded (code {response.status_code}: {response.text})", flush = True)
        if response.status_code != 200:
            return None
        response.raise_for_status()
        record = response.json()
        return record

    @classmethod
    def publish_yprov_from_file(cls, name: str = None, filename: str = None, yprov_endpoint: str = None, yprov_token: str = None):
        if filename is None or yprov_endpoint is None or yprov_token is None:
            print("[*] yProv parameters are not given, provenance publication is not allowed")
            return None
        try:
            from pathlib import Path
        except ImportError:
            print("[*] Path is not installed, provenance publication is not allowed")
        try:
            file_path = Path(filename)
        except:
            print(f"[*] Unknow input file '{filename}', provenance publication is not allowed")
            return None
        original = file_path.read_bytes()
        if not original:
            print(f"[*] Input file '{filename}' is not compliant, provenance publication is not allowed")
            return None
        try:
            import requests
        except ImportError:
            print("[*] requests is not installed, provenance publication is not allowed")
            return None
        print(f"[*] Publish provenance on {yprov_endpoint}...", flush = True)
        url = yprov_endpoint.rstrip("/") + "/documents"
        headers = {"Authorization": f"Bearer {yprov_token}"}
        try:
            with file_path.open("rb") as f:
                files = {"document_file": (file_path.name, f, "application/json")}
                response = requests.post(url, headers=headers, files=files, timeout=120)
        except Exception:
            print("[+] Failed to upload the provenance")
            return None
        print(f"[+] Provenance uploaded (code {response.status_code}: {response.text})", flush = True)
        if response.status_code != 200:
            return None
        response.raise_for_status()
        record = response.json()
        return record

