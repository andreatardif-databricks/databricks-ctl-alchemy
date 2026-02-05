import logging

from loader.base_loader import BaseLoader

logger = logging.getLogger("BatchAppendLoader")


class BatchAppendLoader(BaseLoader):
    def __init__(self, config):
        self.config = config

    def build_and_register(self, reader, transformer):
        # 1. Execute the Reader to get the DataFrame
        df = reader.read()

        # 2. Construct the full table path dynamically from tables.yml
        # Uses the catalog, schema, and table name defined in the config
        table_path = f"{self.config.catalog}.{self.config.schema}.{self.config.table}"
        # raise Exception("table catalog, schema, table:"+self.config.catalog+","+self.config.schema+","+self.config.table)
        logger.info(f"Writing data to Delta table: {table_path}")

        # 3. Save the DataFrame using the configured path
        (
            df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(table_path)
        )

        logger.info(f"Successfully appended data to {table_path}")
