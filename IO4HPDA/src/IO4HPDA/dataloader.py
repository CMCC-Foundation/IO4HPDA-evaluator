from abc import ABC, abstractmethod
from .registry import register

class IO4HPDADataLoader(ABC):

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        register(cls)

    def __init__(self, name: str = 'DataLoader'):
        self.name = name
        self.data = None

    @abstractmethod
    def load(self):
        '''Load data'''
        pass