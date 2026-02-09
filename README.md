# PySpark Job Testing

> Unit test PySpark data transformations locally using pytest and chispa, without a running Spark cluster.

## Overview

### What is this?

A ready-to-run test suite that verifies PySpark transformation logic in isolation. It spins up a local SparkSession through a pytest fixture, feeds hand-crafted test data into transformation functions, and compares results against expected outputs using the chispa DataFrame comparison library.

### Why use this?

Data pipeline bugs are expensive to find in production. Running a full Spark cluster just to validate a SQL transformation is slow and wasteful. This project lets you test your PySpark jobs on your laptop in seconds, catching logic errors before code ever reaches a cluster.

### When to use this?

Use this workflow after writing or modifying PySpark transformation functions and before deploying them to a production Spark environment. It is the standard testing pattern for the DataExpert.io Spark Fundamentals module.

**Example use cases:**
- Validating a new SCD Type 2 transformation before deploying to an Iceberg table
- Checking that an aggregation handles empty arrays and null values correctly
- Verifying deduplication logic in a graph-vertex generation job
- Running a pre-commit check on all transformation jobs

---

## Quick Start

### Prerequisites

- Python 3.10+
- Java 8 or 11 (required by PySpark)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-dataexpert-io-data-engineer-handbook-pyspark-job-testing.git
cd workflow-dataexpert-io-data-engineer-handbook-pyspark-job-testing
pip install -r requirements.txt
```

### Run the Tests

```bash
# Run all tests
python -m pytest src/tests/ -v

# Or use the helper script
python scripts/run_tests.py

# Run a single test module
python scripts/run_tests.py --test test_player_scd --verbose
```

---

## Project Structure

```
workflow-dataexpert-io-data-engineer-handbook-pyspark-job-testing/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pytest.ini              # Pytest configuration
├── src/
│   ├── __init__.py
│   ├── jobs/                   # Transformation functions (code under test)
│   │   ├── __init__.py
│   │   ├── players_scd_job.py          # SCD Type 2 transformation
│   │   ├── monthly_user_site_hits_job.py  # Monthly hit aggregation
│   │   └── team_vertex_job.py          # Graph vertex generation
│   └── tests/                  # Test suite
│       ├── __init__.py
│       ├── conftest.py                 # Session-scoped SparkSession fixture
│       ├── test_player_scd.py          # Tests for SCD transformation
│       ├── test_monthly_user_site_hits.py  # Tests for hit aggregation
│       └── test_team_vertex_job.py     # Tests for vertex generation
└── scripts/
    └── run_tests.py            # Test runner entry point
```

**Why this structure?** The project separates the transformation logic (`src/jobs/`) from the tests (`src/tests/`), mirroring a standard Python package layout. This makes it straightforward to import the functions under test and to add new jobs or tests independently. The `conftest.py` fixture is shared across all test modules via pytest's automatic fixture discovery.

---

## Configuration

### Pytest Settings

The `config/pytest.ini` file provides default pytest options:

| Setting | Value | Description |
|---------|-------|-------------|
| `testpaths` | `src/tests` | Directory containing test files |
| `addopts` | `-v --tb=short` | Verbose output with short tracebacks |

Override from the command line:

```bash
# Run with full tracebacks
python -m pytest src/tests/ --tb=long

# Run with specific markers or keywords
python -m pytest src/tests/ -k "scd"
```

### SparkSession Fixture

The SparkSession is configured in `src/tests/conftest.py`:

| Parameter | Value | Description |
|-----------|-------|-------------|
| `scope` | `session` | One SparkSession shared across all tests |
| `master` | `local` | Run Spark in local mode (no cluster needed) |
| `appName` | `chispa` | Application name for the test session |

---

## Detailed Usage

### Step-by-Step Guide

1. **Install dependencies** -- `pip install -r requirements.txt` installs pyspark, pytest, and chispa.

2. **Understand the fixture** -- `conftest.py` creates a single SparkSession that all tests share. The `session` scope means Spark starts once per `pytest` invocation, not once per test.

3. **Define test data** -- Each test file creates input data using Python `namedtuple` objects that match the source table schema. Tests cover normal cases, edge cases (empty arrays, nulls), and boundary conditions (partition filtering).

4. **Call the transformation** -- The transformation function receives the SparkSession and a test DataFrame, registers it as a temp view, runs its SQL, and returns the result.

5. **Assert equality** -- `chispa.assert_df_equality` compares the actual DataFrame against an expected DataFrame. On mismatch it prints a readable diff showing which rows or columns differ.

### Transformation Jobs

| Job | Function | What It Does |
|-----|----------|--------------|
| Player SCD | `do_player_scd_transformation(spark, df)` | Identifies scoring-class streaks and collapses them into SCD Type 2 date ranges |
| Monthly Hits | `do_monthly_user_site_hits_transformation(spark, df, ds)` | Sums hit-array elements by day position, filtered by date partition |
| Team Vertex | `do_team_vertex_transformation(spark, df)` | Deduplicates teams and converts them to graph-vertex format |

### Adding a New Test

1. Create your transformation function in `src/jobs/my_new_job.py`.
2. Add a test file `src/tests/test_my_new_job.py`.
3. Import the `spark` fixture (it's auto-discovered from `conftest.py`).
4. Build input and expected DataFrames from namedtuples.
5. Call `assert_df_equality(actual_df, expected_df)`.

---

## Development

### Running Tests

```bash
# All tests with verbose output
python -m pytest src/tests/ -v

# Single test file
python -m pytest src/tests/test_player_scd.py -v

# Single test function
python -m pytest src/tests/test_player_scd.py::test_scd_generation -v
```

### Code Style

- Transformation functions follow a consistent pattern: register a temp view, run SQL, return a DataFrame.
- Test data uses `namedtuple` for readability and schema documentation.
- Type hints are used on all function signatures.

---

## References

- [DataExpert.io Data Engineer Handbook](https://github.com/DataExpert-io/data-engineer-handbook) -- Source repository
- [pytest documentation](https://docs.pytest.org/) -- Test framework
- [chispa](https://github.com/MrPowers/chispa) -- PySpark DataFrame comparison library
- [PySpark documentation](https://spark.apache.org/docs/latest/api/python/) -- Spark Python API

---

## License

This project is for educational purposes, based on materials from the [DataExpert.io Data Engineer Handbook](https://github.com/DataExpert-io/data-engineer-handbook).
