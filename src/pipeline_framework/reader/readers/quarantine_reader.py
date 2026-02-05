from reader.base_reader import BaseReader


class StaticReader(BaseReader):
    """A wrapper that makes a DataFrame look like a Reader object"""

    def __init__(self, df):
        self.df = df

    def read(self):
        return self.df
