"""Player SCD (Slowly Changing Dimension) Type 2 transformation.

Identifies streaks of consecutive seasons where a player maintained the same
scoring class, then collapses each streak into a single row with start and
end dates. This is a standard SCD Type 2 pattern used in dimensional data
modeling.

Input schema:
    - player_name (str): Player's name
    - current_season (int): Season year
    - scoring_class (str): Classification of the player's scoring performance

Output schema:
    - player_name (str): Player's name
    - scoring_class (str): Classification during the streak
    - start_date (int): First season of the streak
    - end_date (int): Last season of the streak
"""

from pyspark.sql import SparkSession, DataFrame

query = """
WITH streak_started AS (
    SELECT player_name,
           current_season,
           scoring_class,
           LAG(scoring_class, 1) OVER
               (PARTITION BY player_name ORDER BY current_season) <> scoring_class
               OR LAG(scoring_class, 1) OVER
               (PARTITION BY player_name ORDER BY current_season) IS NULL
               AS did_change
    FROM players
),
     streak_identified AS (
         SELECT
            player_name,
                scoring_class,
                current_season,
            SUM(CASE WHEN did_change THEN 1 ELSE 0 END)
                OVER (PARTITION BY player_name ORDER BY current_season) as streak_identifier
         FROM streak_started
     ),
     aggregated AS (
         SELECT
            player_name,
            scoring_class,
            streak_identifier,
            MIN(current_season) AS start_date,
            MAX(current_season) AS end_date
         FROM streak_identified
         GROUP BY 1,2,3
     )

     SELECT player_name, scoring_class, start_date, end_date
     FROM aggregated
"""


def do_player_scd_transformation(spark: SparkSession, dataframe: DataFrame) -> DataFrame:
    """Apply SCD Type 2 transformation to player season data.

    Registers the input DataFrame as a temporary view named 'players' and
    executes a SQL query that identifies scoring-class streaks and collapses
    them into date ranges.

    Args:
        spark: Active SparkSession.
        dataframe: Input DataFrame with player_name, current_season, scoring_class columns.

    Returns:
        DataFrame with player_name, scoring_class, start_date, end_date columns.
    """
    dataframe.createOrReplaceTempView("players")
    return spark.sql(query)


def main() -> None:
    """Run the player SCD transformation as a standalone job."""
    spark = SparkSession.builder \
        .master("local") \
        .appName("players_scd") \
        .getOrCreate()
    output_df = do_player_scd_transformation(spark, spark.table("players"))
    output_df.write.mode("overwrite").insertInto("players_scd")


if __name__ == "__main__":
    main()
