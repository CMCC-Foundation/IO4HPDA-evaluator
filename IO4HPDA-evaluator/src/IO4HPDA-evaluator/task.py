from abc import ABC, abstractmethod

class IO4HPDAkTask(ABC):
    @abstractmethod
    def run(self):
        """Override this method with the task implementation that must be measured"""
        pass

    def setup(self):
        """Optional: This method will be called before the run to setup the environment"""
        pass

    def teardown(self):
        """Optional: This method will be called at the end of the run to clean the environment"""
        pass