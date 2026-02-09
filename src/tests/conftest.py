"""Pytest configuration and shared fixtures for PySpark tests.

Provides a session-scoped SparkSession fixture that is created once and
shared across all test functions. This avoids the overhead of spinning up
a new Spark context for each test.
"""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Create a session-scoped local SparkSession for testing.

    Returns:
        A SparkSession configured in local mode with the app name 'chispa'.
    """
    return SparkSession.builder \
        .master("local") \
        .appName("chispa") \
        .getOrCreate()
