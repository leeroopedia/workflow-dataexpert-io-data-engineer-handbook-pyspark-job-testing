"""Team vertex generation transformation.

Converts raw team records into a graph-vertex format suitable for graph
analytics. Deduplicates teams by team_id and produces a vertex record
containing an identifier, a type label, and a properties map.

Input schema:
    - team_id (int): Unique team identifier
    - abbreviation (str): Team abbreviation (e.g., 'GSW')
    - nickname (str): Team nickname (e.g., 'Warriors')
    - city (str): Team city
    - arena (str): Home arena name
    - yearfounded (int): Year the team was founded

Output schema:
    - identifier (int): Vertex identifier (team_id)
    - type (str): Vertex type label ('team')
    - properties (map<str,str>): Map of team attributes
"""

from pyspark.sql import SparkSession, DataFrame

query = """
WITH teams_deduped AS (
    SELECT *, ROW_NUMBER() OVER(PARTITION BY team_id ORDER BY team_id) as row_num
    FROM teams
)
SELECT
    team_id AS identifier,
    'team' AS `type`,
    map(
        'abbreviation', abbreviation,
        'nickname', nickname,
        'city', city,
        'arena', arena,
        'year_founded', CAST(yearfounded AS STRING)
        ) AS properties
FROM teams_deduped
WHERE row_num = 1
"""


def do_team_vertex_transformation(spark: SparkSession, dataframe: DataFrame) -> DataFrame:
    """Transform team records into graph vertex format.

    Deduplicates teams by team_id and reshapes each record into a vertex
    with an identifier, type, and properties map.

    Args:
        spark: Active SparkSession.
        dataframe: Input DataFrame with team columns.

    Returns:
        DataFrame with identifier, type, properties columns.
    """
    dataframe.createOrReplaceTempView("teams")
    return spark.sql(query)


def main() -> None:
    """Run the team vertex transformation as a standalone job."""
    spark = SparkSession.builder \
        .master("local") \
        .appName("team_vertex") \
        .getOrCreate()
    output_df = do_team_vertex_transformation(spark, spark.table("teams"))
    output_df.write.mode("overwrite").insertInto("team_vertex")


if __name__ == "__main__":
    main()
