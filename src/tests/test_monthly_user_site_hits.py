"""Tests for the monthly user site hits aggregation transformation.

Validates that hit arrays are correctly summed by day position, that empty
arrays produce zero counts, and that partition filtering works as expected.
"""

from collections import namedtuple

from chispa.dataframe_comparer import assert_df_equality

from ..jobs.monthly_user_site_hits_job import do_monthly_user_site_hits_transformation

MonthlySiteHit = namedtuple("MonthlySiteHit", "month_start hit_array date_partition")
MonthlySiteHitsAgg = namedtuple(
    "MonthlySiteHitsAgg",
    "month_start num_hits_first_day num_hits_second_day num_hits_third_day",
)


def test_monthly_site_hits(spark):
    """Test aggregation of hit arrays and partition filtering."""
    ds = "2023-03-01"
    new_month_start = "2023-04-01"
    input_data = [
        # Basic case: two records for the same month
        MonthlySiteHit(
            month_start=ds,
            hit_array=[0, 1, 3],
            date_partition=ds,
        ),
        MonthlySiteHit(
            month_start=ds,
            hit_array=[1, 2, 3],
            date_partition=ds,
        ),
        # Edge case: empty array should produce zeros
        MonthlySiteHit(
            month_start=new_month_start,
            hit_array=[],
            date_partition=ds,
        ),
        # Partition filter: this row should be excluded (empty partition)
        MonthlySiteHit(
            month_start=new_month_start,
            hit_array=[],
            date_partition="",
        ),
    ]

    source_df = spark.createDataFrame(input_data)
    actual_df = do_monthly_user_site_hits_transformation(spark, source_df, ds)

    expected_values = [
        MonthlySiteHitsAgg(
            month_start=ds,
            num_hits_first_day=1,
            num_hits_second_day=3,
            num_hits_third_day=6,
        ),
        MonthlySiteHitsAgg(
            month_start=new_month_start,
            num_hits_first_day=0,
            num_hits_second_day=0,
            num_hits_third_day=0,
        ),
    ]
    expected_df = spark.createDataFrame(expected_values)
    assert_df_equality(actual_df, expected_df)
