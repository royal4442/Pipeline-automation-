"""Phase 1 smoke tests: the source datasets are present and match the
configuration and the expected profile before any pipeline step runs."""

import logging

import pandas as pd
import pytest

logger = logging.getLogger(__name__)

SOURCES = ["customers", "orders"]


@pytest.mark.smoke
@pytest.mark.parametrize("source_name", SOURCES)
def test_source_file_exists(source_dir, config, source_name):
    path = source_dir / config["sources"][source_name]["file"]
    logger.info("Checking source file %s", path.name)
    assert path.is_file(), f"Source file not found: {path}"


@pytest.mark.smoke
@pytest.mark.parametrize("source_name", SOURCES)
def test_source_columns_match_config(source_dir, config, source_name):
    source = config["sources"][source_name]
    actual = list(pd.read_csv(source_dir / source["file"], nrows=0).columns)
    expected = list(source["columns"])
    logger.info("%s columns: %s", source_name, actual)
    assert actual == expected, (
        f"{source_name}: column mismatch\nexpected={expected}\nactual={actual}"
    )


@pytest.mark.smoke
@pytest.mark.parametrize("source_name", SOURCES + ["orders_incremental"])
def test_source_row_count_matches_profile(source_dir, expected_profile, source_name):
    profile = expected_profile[source_name]
    actual = len(pd.read_csv(source_dir / profile["file"], dtype=str))
    logger.info("%s: actual rows=%d expected=%d",
                source_name, actual, profile["total_rows"])
    assert actual == profile["total_rows"]


@pytest.mark.smoke
@pytest.mark.parametrize("source_name", SOURCES)
def test_known_duplicates_present_in_source(source_dir, config, expected_profile,
                                            source_name):
    """The source is intentionally dirty: confirm the seeded duplicate keys
    exist so later duplicate validations have something real to detect."""
    pk = config["sources"][source_name]["primary_key"]
    df = pd.read_csv(source_dir / config["sources"][source_name]["file"], dtype=str)
    duplicates = sorted(df.loc[df[pk].duplicated(), pk].unique())
    expected = expected_profile[source_name]["known_defects"]["duplicate_primary_keys"]
    logger.info("%s duplicate %s values: %s", source_name, pk, duplicates)
    assert duplicates == expected
