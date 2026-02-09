"""Tests for the team vertex generation transformation.

Validates that duplicate teams are deduplicated and that the output conforms
to the expected graph vertex format with identifier, type, and properties map.
"""

from collections import namedtuple

from chispa.dataframe_comparer import assert_df_equality

from ..jobs.team_vertex_job import do_team_vertex_transformation

TeamVertex = namedtuple("TeamVertex", "identifier type properties")
Team = namedtuple("Team", "team_id abbreviation nickname city arena yearfounded")


def test_vertex_generation(spark):
    """Test deduplication and vertex format generation for teams."""
    input_data = [
        Team(1, "GSW", "Warriors", "San Francisco", "Chase Center", 1900),
        Team(1, "GSW", "Bad Warriors", "San Francisco", "Chase Center", 1900),
    ]

    input_dataframe = spark.createDataFrame(input_data)
    actual_df = do_team_vertex_transformation(spark, input_dataframe)

    expected_output = [
        TeamVertex(
            identifier=1,
            type="team",
            properties={
                "abbreviation": "GSW",
                "nickname": "Warriors",
                "city": "San Francisco",
                "arena": "Chase Center",
                "year_founded": "1900",
            },
        )
    ]
    expected_df = spark.createDataFrame(expected_output)
    assert_df_equality(actual_df, expected_df, ignore_nullable=True)
