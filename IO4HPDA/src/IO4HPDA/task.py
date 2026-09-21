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
    def publish_yprov(cls, name: str = None, json_data: str = None, yprov_endpoint: str = None, yprov_token: str = None):
        if json_data is None or yprov_endpoint is None or yprov_token is None:
            print("[*] yProv parameters are not given, provenance publication is not allowed")
            return None
        try:
            import requests
        except ImportError:
            print("[*] requests is not installed, provenance publication is not allowed")
            return None
        url = yprov_endpoint.rstrip("/") + "/documents"
        headers = {"Authorization": f"Bearer {yprov_token}"}
        print(f"[*] Publish provenance on {yprov_endpoint}...", flush = True)
        try:
            response = requests.post(url, headers=headers, files={"document_file": (name, json_data, "application/json")}, timeout=120)
        except Exception:
            print("[*] Failed to upload the provenance")
            return None
        print(f"[+] Provenance uploaded (code {response.status_code}: {response.text})", flush = True)
		response.raise_for_status()
        record = response.json()
        return record

