"""Monthly user site hits aggregation transformation.

Aggregates hit arrays from monthly site-hit records into per-day totals.
Each record contains a hit_array where elements represent hits on
successive days. This job extracts the first three day positions, sums
them across all rows for each month, and filters by a date partition.

Input schema:
    - month_start (str): Start date of the month (e.g., '2023-03-01')
    - hit_array (array<int>): Array of daily hit counts
    - date_partition (str): Partition date for filtering

Output schema:
    - month_start (str): Start date of the month
    - num_hits_first_day (int): Total hits on day 1 across all users
    - num_hits_second_day (int): Total hits on day 2 across all users
    - num_hits_third_day (int): Total hits on day 3 across all users
"""

from pyspark.sql import SparkSession, DataFrame


def do_monthly_user_site_hits_transformation(
    spark: SparkSession, dataframe: DataFrame, ds: str
) -> DataFrame:
    """Aggregate monthly site hits by day position.

    Registers the input DataFrame as a temporary view and runs a SQL query
    that extracts the first three elements from each hit_array, sums them
    per month, and filters to a given date partition.

    Args:
        spark: Active SparkSession.
        dataframe: Input DataFrame with month_start, hit_array, date_partition columns.
        ds: Date partition string to filter on (e.g., '2023-03-01').

    Returns:
        DataFrame with month_start, num_hits_first_day, num_hits_second_day,
        num_hits_third_day columns.
    """
    query = f"""
    SELECT
          month_start,
          SUM(COALESCE(get(hit_array, 0), 0)) AS num_hits_first_day,
          SUM(COALESCE(get(hit_array, 1), 0)) AS num_hits_second_day,
          SUM(COALESCE(get(hit_array, 2), 0)) AS num_hits_third_day
    FROM monthly_user_site_hits
    WHERE date_partition = '{ds}'
    GROUP BY month_start
    """
    dataframe.createOrReplaceTempView("monthly_user_site_hits")
    return spark.sql(query)


def main() -> None:
    """Run the monthly user site hits aggregation as a standalone job."""
    ds = "2023-01-01"
    spark = SparkSession.builder \
        .master("local") \
        .appName("monthly_user_site_hits") \
        .getOrCreate()
    output_df = do_monthly_user_site_hits_transformation(
        spark, spark.table("monthly_user_site_hits"), ds
    )
    output_df.write.mode("overwrite").insertInto("monthly_user_site_hits_agg")


if __name__ == "__main__":
    main()
