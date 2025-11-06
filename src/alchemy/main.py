from databricks.sdk.runtime import spark
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def find_all_taxis() -> DataFrame:
    return spark.read.table("samples.nyctaxi.trips")


def find_abc_users(spark: SparkSession, users_df: DataFrame) -> DataFrame:
    return users_df.filter(
        F.col("name").startswith("A")
        | F.col("name").startswith("B")
        | F.col("name").startswith("C")
    )


def remove_non_word_characters(col):
    """
    The commented line below makes 1 test case fail. Uncomment it to see how the
    output looks like now that we're using Chispa.
    """
    # return F.regexp_replace(col, "[^\\w\\s]+", "")
    return F.regexp_replace(col, "[^A-Za-z\\s]+", "")


def main():
    print("Hello, Alchemy!")
    find_all_taxis().show(5)


if __name__ == "__main__":
    main()
