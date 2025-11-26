"""
Base reader abstract class
"""
from abc import ABC, abstractmethod
from pyspark.sql import DataFrame


class BaseReader(ABC):
    """Abstract base class for data readers"""
    
    @abstractmethod
    def read(self) -> DataFrame:
        """
        Read data from source and return as Spark DataFrame
        
        Returns:
            Spark DataFrame containing the source data
        """
        pass
