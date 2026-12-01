import os
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession



# Load environment variables from .env
load_dotenv()


# PostgreSQL connection settings
JDBC_URL = os.getenv("JDBC_URL")

CONNECTION_PROPERTIES = {
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
    "driver": os.getenv("DB_DRIVER")
}


def read_table(spark: SparkSession, table_name: str, id_column: str) -> DataFrame:
    """
    Read a table from PostgreSQL using JDBC.

    Args:
        spark: Active SparkSession.
        table_name: Name of the PostgreSQL table.
        id_column: Name of the ID column for partitioning.

    Returns:
        DataFrame: Loaded Spark DataFrame.
    """
    df =spark.read.jdbc(
        url=JDBC_URL,
        table=f"public.{table_name}",
         column=id_column,
        lowerBound=1,
        upperBound=1000,
        numPartitions=4,
        properties={
            **CONNECTION_PROPERTIES,
            "fetchsize": "10000"
        }
    ).cache()

    return df
