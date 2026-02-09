"""Tests for the player SCD Type 2 transformation.

Validates that consecutive seasons with the same scoring class are correctly
collapsed into date-range rows, and that changes in scoring class produce
new SCD records.
"""

from collections import namedtuple

from chispa.dataframe_comparer import assert_df_equality

from ..jobs.players_scd_job import do_player_scd_transformation

PlayerSeason = namedtuple("PlayerSeason", "player_name current_season scoring_class")
PlayerScd = namedtuple("PlayerScd", "player_name scoring_class start_date end_date")


def test_scd_generation(spark):
    """Test that scoring-class streaks are identified and collapsed correctly."""
    source_data = [
        PlayerSeason("Michael Jordan", 2001, "Good"),
        PlayerSeason("Michael Jordan", 2002, "Good"),
        PlayerSeason("Michael Jordan", 2003, "Bad"),
        PlayerSeason("Someone Else", 2003, "Bad"),
    ]
    source_df = spark.createDataFrame(source_data)

    actual_df = do_player_scd_transformation(spark, source_df)

    expected_data = [
        PlayerScd("Michael Jordan", "Good", 2001, 2002),
        PlayerScd("Michael Jordan", "Bad", 2003, 2003),
        PlayerScd("Someone Else", "Bad", 2003, 2003),
    ]
    expected_df = spark.createDataFrame(expected_data)
    assert_df_equality(actual_df, expected_df)
