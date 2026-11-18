from abc import ABC, abstractmethod
from .task import IO4HPDATask
from .registry import register

class IO4HPDAEnvironment(ABC):

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        register(cls)

    def __init__(self, task: IO4HPDATask, name: str = 'Environment'):
        self.task = task
        self.name = name
        self.config = None

    def setup(self):
        """Optional: This method will be called before setting up the environment"""
        pass

    def teardown(self):
        """Optional: This method will be called at the end to clean the environment"""
        pass

    def clear(self):
        """Optional: This method will be called at the end of each run"""
        pass

    def prepare_data(self):
        self.task.prepare_data()

    def run(self):
        self.task.run()

    def get_info(self):
        return None

