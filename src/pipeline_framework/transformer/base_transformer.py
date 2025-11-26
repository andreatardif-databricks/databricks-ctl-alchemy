"""
Base transformer abstract class
"""
from abc import ABC, abstractmethod
from pyspark.sql import DataFrame
from typing import Callable


class BaseTransformer(ABC):
    """Abstract base class for data transformers"""
    
    @abstractmethod
    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Transform a DataFrame - internal implementation
        
        Args:
            df: Input DataFrame
            
        Returns:
            Transformed DataFrame
        """
        pass
    
    def transform(self) -> Callable[[DataFrame], DataFrame]:
        """
        Return a callable that applies the transformation
        
        Returns:
            Lambda function that can be applied to DataFrames
        """
        return lambda df: self._transform(df)
