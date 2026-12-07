# src/common/spark.py
"""One way to reach the session, so modules never take spark as a parameter."""
from pyspark.sql import SparkSession


def spark():
    return SparkSession.builder.getOrCreate()
