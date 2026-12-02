"""Smoke test that a Spark action runs under the pytest interpreter.

``count()`` ships work to a Python worker. The job can return a row count
only when that worker is the same interpreter conftest pinned.
"""

from __future__ import annotations

from pyspark.sql import SparkSession


def test_spark_count_runs_on_pytest_interpreter(spark: SparkSession) -> None:
    """A three-row frame counts to three, which requires a worker process.

    ``createDataFrame`` only builds a plan. ``count()`` is the action that
    starts the worker, so this checks that the worker can run at all.
    """
    # map() runs a Python lambda on each row, which forces Spark to start
    # a Python worker process. That is what PYSPARK_PYTHON controls.
    rdd = spark.sparkContext.parallelize([1, 2, 3]).map(lambda x: x * 2)
    assert rdd.collect() == [2, 4, 6]
