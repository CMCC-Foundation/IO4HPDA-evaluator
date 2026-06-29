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
