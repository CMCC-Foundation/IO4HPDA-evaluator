from abc import ABC, abstractmethod
class IO4HPDADataLoader(ABC):
    def __init__(self, name: str = 'DataLoader'):
        self.name = name
        self.data = None

    @abstractmethod
    def load(self):
        '''Load data'''
        pass