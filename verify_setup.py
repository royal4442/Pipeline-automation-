"""Phase 1 environment check.

Verifies that the Python version, installed packages, folder structure,
configuration files and source datasets are all ready before any pipeline
or test code runs. Exits with code 1 if a required check fails, so it can
also be used as the first step of a CI/CD pipeline.

Usage:
    python verify_setup.py
"""

import importlib
import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent

REQUIRED_PACKAGES = {
    "pandas": "pandas",
    "numpy": "numpy",
    "snowflake.connector": "snowflake-connector-python",
    "sqlalchemy": "SQLAlchemy",
    "yaml": "PyYAML",
    "dotenv": "python-dotenv",
    "pytest": "pytest",
    "pytest_html": "pytest-html",
    "allure": "allure-pytest",
}

REQUIRED_DIRS = [
    "config", "data/source", "data/expected", "sql",
    "src/connections", "src/extract", "src/transform", "src/load",
    "src/validations", "tests", "reports", "logs",
]

SNOWFLAKE_ENV_VARS = [
    "SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_DATABASE", "SNOWFLAKE_ROLE",
]

results = []


def record(status, check, detail=""):
    """Store and print one check result (PASS / FAIL / WARN)."""
    results.append(status)
    print(f"[{status:<4}] {check}" + (f" -> {detail}" if detail else ""))


def check_python_version():
    version = ".".join(map(str, sys.version_info[:3]))
    if sys.version_info >= (3, 9):
        record("PASS", "Python version", version)
    else:
        record("FAIL", "Python version", f"{version} (3.9+ required)")


def check_packages():
    for module_name, package_name in REQUIRED_PACKAGES.items():
        try:
            module = importlib.import_module(module_name)
            version = getattr(module, "__version__", "installed")
            record("PASS", f"Package {package_name}", version)
        except ImportError as exc:
            record("FAIL", f"Package {package_name}", str(exc))


def check_directories():
    for rel_path in REQUIRED_DIRS:
        status = "PASS" if (PROJECT_ROOT / rel_path).is_dir() else "FAIL"
        record(status, f"Directory {rel_path}/")


def load_yaml(rel_path):
    """Parse a YAML file, recording the outcome. Returns None on failure."""
    import yaml

    try:
        with open(PROJECT_ROOT / rel_path, encoding="utf-8") as handle:
            data = yaml.safe_load(handle)
        record("PASS", f"Config {rel_path}", "parsed")
        return data
    except (OSError, yaml.YAMLError) as exc:
        record("FAIL", f"Config {rel_path}", str(exc))
        return None


def check_source_files(config, expected):
    """Confirm each configured source file exists, has the configured
    columns, and has the row count recorded in the expected profile."""
    import pandas as pd

    source_dir = PROJECT_ROOT / config["paths"]["source_dir"]
    for name, source in config["sources"].items():
        path = source_dir / source["file"]
        if not path.is_file():
            record("FAIL", f"Source file {source['file']}", "not found")
            continue

        # dtype=str keeps IDs, phones and dates exactly as written in the file.
        df = pd.read_csv(path, dtype=str)
        missing = set(source["columns"]) - set(df.columns)
        extra = set(df.columns) - set(source["columns"])
        if missing or extra:
            record("FAIL", f"Columns {source['file']}",
                   f"missing={sorted(missing)} extra={sorted(extra)}")
        else:
            record("PASS", f"Columns {source['file']}",
                   f"{len(df.columns)} columns")

        expected_rows = expected[name]["total_rows"]
        status = "PASS" if len(df) == expected_rows else "FAIL"
        record(status, f"Row count {source['file']}",
               f"actual={len(df)} expected={expected_rows}")


def check_environment_variables():
    """Snowflake credentials are optional in Phase 1, so missing ones warn."""
    from dotenv import load_dotenv

    env_file = PROJECT_ROOT / ".env"
    if env_file.is_file():
        load_dotenv(env_file)
        record("PASS", ".env file", "found")
    else:
        record("WARN", ".env file", "not found (copy .env.example to .env)")

    missing = [var for var in SNOWFLAKE_ENV_VARS if not os.getenv(var)]
    if missing:
        record("WARN", "Snowflake credentials", f"not set: {', '.join(missing)}")
    else:
        record("PASS", "Snowflake credentials", "all variables set")


def main():
    print("=" * 70)
    print("Data Pipeline Automation Framework - Phase 1 setup verification")
    print("=" * 70)

    check_python_version()
    check_packages()
    check_directories()
    config = load_yaml("config/config.yaml")
    expected = load_yaml("data/expected/expected_source_profile.yaml")
    if config and expected:
        check_source_files(config, expected)
    check_environment_variables()

    print("-" * 70)
    print(f"PASS={results.count('PASS')}  FAIL={results.count('FAIL')}  "
          f"WARN={results.count('WARN')}")
    if "FAIL" in results:
        print("Setup verification FAILED")
        sys.exit(1)
    print("Setup verification PASSED")


if __name__ == "__main__":
    main()
