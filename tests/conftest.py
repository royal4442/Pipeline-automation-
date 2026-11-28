"""Shared PyTest fixtures available to every test module."""

from pathlib import Path

import pytest
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _load_yaml(path):
    with open(path, encoding="utf-8") as handle:
        return yaml.safe_load(handle)


@pytest.fixture(scope="session")
def project_root():
    """Absolute path of the framework root folder."""
    return PROJECT_ROOT


@pytest.fixture(scope="session")
def config():
    """Parsed config/config.yaml, loaded once per test session."""
    return _load_yaml(PROJECT_ROOT / "config" / "config.yaml")


@pytest.fixture(scope="session")
def expected_profile():
    """Parsed answer key describing the source datasets and known defects."""
    return _load_yaml(PROJECT_ROOT / "data" / "expected" / "expected_source_profile.yaml")


@pytest.fixture(scope="session")
def source_dir(config):
    """Folder containing the raw source files."""
    return PROJECT_ROOT / config["paths"]["source_dir"]
