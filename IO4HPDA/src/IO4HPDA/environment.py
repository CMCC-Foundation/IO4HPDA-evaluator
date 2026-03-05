from abc import ABC, abstractmethod

from .task import IO4HPDATask

class IO4HPDAEnvironment(ABC):

    def __init__(self, task: IO4HPDATask, name: str = 'Task'):
        self.task = task
        self.name = name
        self.config = None

    def setup(self):
        """Optional: This method will be called before the run to setup the environment"""
        pass

    def teardown(self):
        """Optional: This method will be called at the end of the run to clean the environment"""
        pass

    def run(self):
        self.task.run()

    def get_info(self):
        return None

