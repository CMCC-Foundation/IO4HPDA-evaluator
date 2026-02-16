from abc import ABC, abstractmethod

class IO4HPDATask(ABC):

    @abstractmethod
    def run(self):
        """Override this method with the task implementation that must be measured"""
        pass