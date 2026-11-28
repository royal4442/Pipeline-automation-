# End-to-End Data Pipeline Automation Framework

A Python, SQL, PyTest, and Snowflake framework that validates an e-commerce data pipeline from source files through RAW, STAGING, and TRANSFORMED layers.

The framework checks completeness, accuracy, source-to-target reconciliation, duplicates, NULLs, schema, transformations, Snowflake loads, and incremental loads. Every check returns PASS or FAIL with the records that caused the failure, writes an execution log, and produces an HTML or Allure report. A failing critical check fails the CI/CD pipeline.

**Current status: Phase 1 complete.** Folder structure, configuration, sample datasets, environment verification, and smoke tests are in place and passing. Connectors, transformations, Snowflake loads, validation modules, and the CI pipeline are added in later phases. See [Delivery roadmap](#14-delivery-roadmap).

---

## Table of contents

1. [What this project demonstrates](#1-what-this-project-demonstrates)
2. [Business scenario](#2-business-scenario)
3. [What gets validated](#3-what-gets-validated)
4. [Architecture](#4-architecture)
5. [Technology stack](#5-technology-stack)
6. [Repository layout](#6-repository-layout)
7. [Sample datasets](#7-sample-datasets)
8. [Configuration and secrets](#8-configuration-and-secrets)
9. [Prerequisites and setup](#9-prerequisites-and-setup)
10. [How to run Phase 1](#10-how-to-run-phase-1)
11. [Sample results](#11-sample-results)
12. [How to debug](#12-how-to-debug)
13. [Coding standards](#13-coding-standards)
14. [Delivery roadmap](#14-delivery-roadmap)
15. [How to explain this in an interview](#15-how-to-explain-this-in-an-interview)

---

## 1. What this project demonstrates

| Role | What you can show |
|---|---|
| Data Engineer | Layered warehouse design, incremental load with a watermark, config-driven sources |
| Data Quality Engineer | Named checks with expected versus actual, seeded defects, an answer key kept separate from source data |
| ETL Testing Engineer | Source-to-target reconciliation, schema checks, transformation rules, positive and negative tests |
| SDET | PyTest fixtures, markers, parameterization, HTML reports, logs, and a CI gate on critical failures |

Design rules used throughout:

- **One config, many tables.** A new source is a new block in `config/config.yaml` plus a file. Validation code is not copied per table.
- **Secrets stay out of code.** Account, user, and password come from environment variables. `.env` is gitignored.
- **Source, actual, and expected stay separate.** `data/source/` is the input. Pipeline output lands in Snowflake (and later local extracts). `data/expected/` is the answer key.
- **Tests fail when the data is wrong.** A duplicate, a NULL in a mandatory column, or a count mismatch is a failed test, not a log line that the build ignores.

---

## 2. Business scenario

An e-commerce company receives customer and order data from more than one system.

| Source | System | File in this project |
|---|---|---|
| Customer master | Daily CSV drop from the CRM | `data/source/customers.csv` |
| Orders | Operational database (simulated locally; Snowflake is the warehouse) | `data/source/orders.csv` |
| Orders, next batch | Same operational database, later extract | `data/source/orders_incremental.csv` |

The pipeline is:

```
Source  →  Extract  →  Transform  →  Load  →  Snowflake
```

Snowflake is organised as a medallion-style warehouse in database `ECOM_DQ_DB`:

| Schema | Role | What a row looks like |
|---|---|---|
| `RAW` | Landing zone. Nothing is cleaned. | Every column stored as text, plus load timestamp and source file name |
| `STAGING` | Cleaned and typed. | Trimmed text, one row per primary key, ISO dates, numeric quantity and price |
| `TRANSFORMED` | Business-ready. | Order amount, tax, net amount, order value category (Low / Medium / High) |

The automation framework checks the data at every hop, not only at the end. A defect is then tied to the step that introduced it.

Business rules (all live in `config/config.yaml`, not in Python):

| Rule | Value | Why it matters |
|---|---|---|
| Tax rate | 18% | Applied to the discounted line amount |
| Maximum discount | 50% | `O50038` is seeded at 60% and must fail |
| Minimum customer age at signup | 18 | `C1023` signed up at 17 and must fail |
| Default segment | `Standard` | Used when `customer_segment` is blank (`C1006`) |
| Accepted date formats | `YYYY-MM-DD` and `DD/MM/YYYY` | Source files mix both |
| Order statuses | PENDING, SHIPPED, DELIVERED, CANCELLED, RETURNED | Case and spaces are cleaned in STAGING |
| Order value bands | Low `< 10,000`, Medium `< 50,000`, High `≥ 50,000` | Derived in TRANSFORMED from net amount |

Line amount used by reconciliation and transformation checks:

```
gross_amount = quantity * unit_price
discount     = gross_amount * (discount_pct / 100)
net_amount   = gross_amount - discount
tax_amount   = net_amount * 0.18
total_amount = net_amount + tax_amount
```

Cancelled and returned orders stay in the warehouse but are excluded from revenue totals.

---

## 3. What gets validated

Each module is an independent Python class. It returns a result object with status, expected value, actual value, and the failing keys. PyTest asserts `status == PASS`.

| # | Module | Question it answers | Typical failure |
|---|---|---|---|
| 1 | Completeness | Did every source row land in the target? | Source count ≠ target count |
| 2 | Accuracy | Do field values match, key by key? | A name or amount changed without a rule |
| 3 | Reconciliation | Do counts and money totals agree? | Sum of `total_amount` drifts |
| 4 | Duplicate | Is the primary key unique? | `C1012`, `O50030` |
| 5 | NULL | Are mandatory columns populated? | `C1015.first_name`, `O50012.unit_price` |
| 6 | Schema | Do column names and types match the contract? | A renamed or extra column |
| 7 | Transformation | Did the business rule produce the right value? | Wrong tax, wrong category, age rule missed |
| 8 | Load | Did the Snowflake load actually commit the rows? | Target table empty or partial |
| 9 | Incremental | Were new rows inserted and changed rows updated? | Watermark missed `O50041`–`O50045`, or `O50003` stayed SHIPPED |

Positive tests use clean expectations. Negative tests use the seeded defects and must fail (or must report exactly those defects). Boundary tests cover zero quantity, negative quantity, a leap-day date of birth (`C1022`, 2000-02-29), and the discount cap.

---

## 4. Architecture

```
 ┌──────────────── SOURCE SYSTEMS ────────────────┐
 │  customers.csv   orders.csv   source OLTP (SQL) │
 └────────────┬───────────┬──────────────┬─────────┘
              │           │              │
              ▼           ▼              ▼
        ┌─────────────────────────────────────┐
        │  src/connections                    │
        │  CSV reader · SQLAlchemy · Snowflake│
        └──────────────────┬──────────────────┘
                           ▼
        ┌─────────────────────────────────────┐
        │  src/extract                        │
        │  row counts · file exists · schema  │
        └──────────────────┬──────────────────┘
                           ▼
        ┌─────────────────────────────────────┐
        │  src/transform                      │
        │  trim · names · dates · tax · bands │
        └──────────────────┬──────────────────┘
                           ▼
        ┌─────────────────────────────────────┐
        │  src/load                           │
        │  RAW → STAGING → TRANSFORMED        │
        │  incremental MERGE on watermark     │
        └──────────────────┬──────────────────┘
                           ▼
        ┌─────────────────────────────────────┐
        │  Snowflake  ECOM_DQ_DB              │
        │  RAW  ·  STAGING  ·  TRANSFORMED    │
        └──────────────────┬──────────────────┘
                           ▼
        ┌─────────────────────────────────────┐
        │  src/validations  +  tests/         │
        │  PASS / FAIL  +  failing keys       │
        └────────────┬─────────────┬──────────┘
                     ▼             ▼
               logs/*.log    reports/*.html
                             allure-results/
```

**Incremental load.** `orders.updated_at` is the watermark. The initial file is the first load. `orders_incremental.csv` is the next batch:

- `O50003` and `O50010` already exist and move from SHIPPED to DELIVERED (updates).
- `O50041`–`O50045` are new (inserts).
- After the merge the warehouse must contain **45 distinct orders** (40 from the first file, minus nothing, plus 5 new). The duplicate `O50030` is removed during staging, which is why the starting distinct count is 40, not 41.

**Why RAW stores strings.** Pandas and Snowflake will guess types if you let them. Phone numbers lose leading zeros, and a blank price becomes `NaN` before you can report it. RAW keeps the file as received. Typing happens in STAGING, where a failed cast is itself a data-quality finding.

---

## 5. Technology stack

| Technology | Role | Package |
|---|---|---|
| Python 3.9+ | Automation code. This workspace uses 3.14. | — |
| Pandas | Read CSVs, compare frames, profile defects | `pandas` |
| SQL | DDL and reconciliation queries | `sql/` |
| Snowflake | Cloud warehouse | `snowflake-connector-python` |
| SQLAlchemy | Source database connectivity (SQLite locally, swappable to Postgres) | `SQLAlchemy` |
| PyTest | Test runner, fixtures, markers, parameterization | `pytest` |
| pytest-html | Self-contained HTML report | `pytest-html` |
| Allure | Rich test report (results collected in CI) | `allure-pytest` |
| PyYAML | `config.yaml` and the expected profile | `PyYAML` |
| python-dotenv | Load `.env` without hardcoding secrets | `python-dotenv` |
| Logging | `pytest.ini` writes `logs/pytest_execution.log` | stdlib |
| GitHub Actions | CI: install, test, publish report, fail on critical checks | added in the CI phase |

Pinned expectations are minimum versions in `requirements.txt`. The environment used to verify Phase 1 resolved to:

| Package | Verified version |
|---|---|
| pandas | 3.1.1 |
| numpy | 2.5.5 |
| snowflake-connector-python | 5.2.0 |
| SQLAlchemy | 2.1.9 |
| PyYAML | 6.0.3 |
| pytest | 9.2.0 |
| pytest-html | 4.2.0 |
| allure-pytest | 2.16.2 |

---

## 6. Repository layout

```
data-pipeline-automation/
├── config/
│   └── config.yaml                 # sources, schemas, business rules (no secrets)
├── data/
│   ├── source/
│   │   ├── customers.csv           # 26 rows, intentionally dirty
│   │   ├── orders.csv              # 41 rows, initial load
│   │   └── orders_incremental.csv  # 7 rows, next batch
│   └── expected/
│       └── expected_source_profile.yaml   # answer key
├── sql/                            # Snowflake DDL and validation SQL (later phases)
├── src/
│   ├── connections/                # CSV, SQL, Snowflake connectors
│   ├── extract/                    # extraction and source checks
│   ├── transform/                  # business transformations
│   ├── load/                       # RAW, STAGING, TRANSFORMED, MERGE
│   ├── validations/                # reusable PASS/FAIL modules
│   └── utils/                      # config loader, logging helpers
├── tests/
│   ├── conftest.py                 # session fixtures: config, profile, paths
│   └── test_phase1_setup.py        # smoke tests for Phase 1
├── reports/                        # generated HTML reports (gitignored except .gitkeep)
├── logs/                           # generated logs (gitignored except .gitkeep)
├── verify_setup.py                 # environment gate, exit 1 on any FAIL
├── requirements.txt
├── pytest.ini
├── .env.example
├── .gitignore
└── README.md
```

`src/` packages are empty on purpose in Phase 1. The folders exist so later phases drop modules into a stable layout instead of rearranging the project.

---

## 7. Sample datasets

Counts below are the contract. `verify_setup.py` and the smoke tests fail if a file drifts from them.

| File | Rows | Distinct keys | Grain |
|---|---|---|---|
| `customers.csv` | 26 | 25 `customer_id` | One customer |
| `orders.csv` | 41 | 40 `order_id` | One order line (one product per order in this sample) |
| `orders_incremental.csv` | 7 | 2 updates + 5 inserts | Same grain as orders |

### Customer columns

`customer_id`, `first_name`, `last_name`, `email`, `phone`, `gender`, `date_of_birth`, `city`, `state`, `country`, `signup_date`, `customer_segment`, `is_active`, `updated_at`

Mandatory: `customer_id`, `first_name`, `last_name`, `signup_date`.

### Order columns

`order_id`, `customer_id`, `order_date`, `product_id`, `product_name`, `category`, `quantity`, `unit_price`, `discount_pct`, `payment_method`, `order_status`, `shipping_city`, `updated_at`

Mandatory: `order_id`, `customer_id`, `order_date`, `product_id`, `quantity`, `unit_price`.

Categories in the sample: Electronics, Apparel, Footwear, Home & Kitchen, Books, Accessories.

### Seeded defects

These are deliberate. The answer key is `data/expected/expected_source_profile.yaml`. If you edit a CSV, update that file in the same change.

**Customers**

| Defect | Keys | What you see in the file |
|---|---|---|
| Duplicate primary key | `C1012` | Meera Pillai appears on two identical rows |
| NULL mandatory field | `C1015` | `first_name` is empty |
| NULL optional fields | `C1005` email, `C1008` phone, `C1006` segment | Allowed to be empty; segment is defaulted later |
| Untrimmed whitespace | `C1003`, `C1009` | `"  Rohan  "`, `"  gupta"` |
| Inconsistent name case | `C1002`, `C1004`, `C1009` | `priya`, `ANANYA`, `rahul` |
| Non-ISO dates | `C1003`, `C1006`, `C1011`, `C1017` | `signup_date` stored as `DD/MM/YYYY` |
| Under-age signup | `C1023` | Born 2005-11-17, signed up 2023-07-20 (age 17) |
| Leap-day boundary | `C1022` | `date_of_birth` = 2000-02-29 |

**Orders**

| Defect | Keys | What you see in the file |
|---|---|---|
| Duplicate primary key | `O50030` | Same Nike order repeated |
| NULL mandatory field | `O50012` | `unit_price` is empty (Sony headphones) |
| Zero quantity | `O50018` | `quantity = 0` |
| Negative quantity | `O50023` | `quantity = -1` |
| Orphan customer | `O50027` | `customer_id = C9999`, not in the customer file |
| Discount above cap | `O50038` | `discount_pct = 60` (cap is 50) |
| Dirty status | `O50007` | `payment_method` and `order_status` have spaces and lower case (`" delivered "`) |
| Non-ISO date | `O50035` | `order_date = 20/02/2024` |

**Incremental batch**

| Order | Treatment | Detail |
|---|---|---|
| `O50003`, `O50010` | Update | Status changes from SHIPPED to DELIVERED; `updated_at` moves to 2024-03-04 |
| `O50041`–`O50045` | Insert | New orders dated 2024-03-03 and 2024-03-04, status PENDING |
| After merge | 45 distinct orders | 40 distinct from the initial file + 5 new |

---

## 8. Configuration and secrets

### `config/config.yaml`

Non-secret settings only.

- `paths` — where source files, the answer key, SQL, reports, and logs live.
- `snowflake` — database `ECOM_DQ_DB`, warehouse `ECOM_DQ_WH`, role `ECOM_DQ_ROLE`, and the three schema names.
- `sources` — one block per dataset: file name, primary key, watermark column, mandatory columns, and the expected column-to-type map. Schema validation compares the file to this map.
- `business_rules` — tax, discount cap, age, date formats, statuses, and order-value bands.

`project.environment` defaults to `dev`. At runtime the `APP_ENV` environment variable overrides it.

### `.env` (never committed)

Copy the template and fill in real values when you have a Snowflake account:

```bash
cp .env.example .env
```

| Variable | Purpose |
|---|---|
| `APP_ENV` | `dev`, `qa`, or `ci` |
| `SNOWFLAKE_ACCOUNT` | Account locator, for example `xy12345.ap-south-1` |
| `SNOWFLAKE_USER` / `SNOWFLAKE_PASSWORD` | Login. Prefer key-pair auth in a real deployment |
| `SNOWFLAKE_ROLE` | `ECOM_DQ_ROLE` |
| `SNOWFLAKE_WAREHOUSE` | `ECOM_DQ_WH` |
| `SNOWFLAKE_DATABASE` | `ECOM_DQ_DB` |
| `SOURCE_DB_URL` | SQLAlchemy URL. Default `sqlite:///data/source/source_oltp.db` needs no server |

Phase 1 does not connect to Snowflake. Missing credentials are warnings, not failures.

### `pytest.ini`

- `testpaths = tests` so collection stays inside the suite.
- `--strict-markers` turns a typo such as `@pytest.mark.smok` into an error instead of a test that quietly never runs.
- `log_cli` prints INFO logs in the terminal. `log_file = logs/pytest_execution.log` stores DEBUG logs with file name and line number.
- Markers (`smoke`, `critical`, `completeness`, `accuracy`, `reconciliation`, `duplicate`, `nulls`, `schema`, `transformation`, `load`, `incremental`, `snowflake`) let you run one group, for example `pytest -m critical`. The CI job will fail the build when any `critical` test fails.

---

## 9. Prerequisites and setup

- Python 3.9 or newer (`python3 --version`)
- `pip`
- Git
- A Snowflake account only when you reach the load phase. A 30-day trial is enough. Phase 1 runs fully offline.

From the project directory:

```bash
cd data-pipeline-automation

python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate

python -m pip install --upgrade pip
pip install -r requirements.txt

cp .env.example .env               # edit when Snowflake credentials exist
python verify_setup.py
```

**This workspace already has a virtual environment** one level up, at `P1/.venv` (Python 3.14). You can use that instead of creating a new one:

```bash
cd "/Users/dqlabs/DQ Labs pytest API/Projects/P1/data-pipeline-automation"
source ../.venv/bin/activate
pip install -r requirements.txt
python verify_setup.py
```

In PyCharm, set the interpreter to that `.venv` and mark `data-pipeline-automation` as the project root (or Sources Root) so `tests` and `src` import cleanly.

`verify_setup.py` checks, in order:

1. Python is 3.9+.
2. Every required package imports.
3. Every project folder exists.
4. `config.yaml` and the expected profile parse as YAML.
5. Each source file exists, its header matches `sources.*.columns`, and its row count matches the profile.
6. Snowflake variables are present. Missing ones are `WARN` in Phase 1.

The script prints a line per check and exits `0` when nothing failed, `1` when anything failed. That exit code is what CI will use as a gate.

---

## 10. How to run Phase 1

Run commands from `data-pipeline-automation/` with the virtual environment active.

```bash
# Environment gate
python verify_setup.py

# Smoke tests only (9 tests)
pytest -m smoke

# Same run, with a single-file HTML report
pytest -m smoke \
  --html=reports/phase1_smoke_report.html \
  --self-contained-html

# Allure results (open with the Allure CLI if it is installed)
pytest -m smoke --alluredir=reports/allure-results
```

Useful selectors once later phases add more tests:

```bash
pytest -m "smoke or critical"          # CI-style gate
pytest -m "not snowflake"              # everything that does not need Snowflake
pytest -k duplicates -vv               # tests whose names contain "duplicates"
pytest --lf                            # last failed only
pytest --pdb                           # drop into the debugger on failure
```

---

## 11. Sample results

Verified on Python 3.14.7 after `pip install -r requirements.txt`.

### `python verify_setup.py`

```
======================================================================
Data Pipeline Automation Framework - Phase 1 setup verification
======================================================================
[PASS] Python version -> 3.14.7
[PASS] Package pandas -> 3.1.1
[PASS] Package numpy -> 2.5.5
[PASS] Package snowflake-connector-python -> 5.2.0
[PASS] Package SQLAlchemy -> 2.1.9
[PASS] Package PyYAML -> 6.0.3
[PASS] Package python-dotenv -> installed
[PASS] Package pytest -> 9.2.0
[PASS] Package pytest-html -> 4.2.0
[PASS] Package allure-pytest -> installed
[PASS] Directory config/
[PASS] Directory data/source/
[PASS] Directory data/expected/
[PASS] Directory sql/
[PASS] Directory src/connections/
[PASS] Directory src/extract/
[PASS] Directory src/transform/
[PASS] Directory src/load/
[PASS] Directory src/validations/
[PASS] Directory tests/
[PASS] Directory reports/
[PASS] Directory logs/
[PASS] Config config/config.yaml -> parsed
[PASS] Config data/expected/expected_source_profile.yaml -> parsed
[PASS] Columns customers.csv -> 14 columns
[PASS] Row count customers.csv -> actual=26 expected=26
[PASS] Columns orders.csv -> 13 columns
[PASS] Row count orders.csv -> actual=41 expected=41
[WARN] .env file -> not found (copy .env.example to .env)
[WARN] Snowflake credentials -> not set: SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, ...
----------------------------------------------------------------------
PASS=28  FAIL=0  WARN=2
Setup verification PASSED
```

The two warnings are expected until `.env` exists. They do not fail the script.

### `pytest -m smoke`

```
tests/test_phase1_setup.py::test_source_file_exists[customers] PASSED
tests/test_phase1_setup.py::test_source_file_exists[orders] PASSED
tests/test_phase1_setup.py::test_source_columns_match_config[customers] PASSED
tests/test_phase1_setup.py::test_source_columns_match_config[orders] PASSED
tests/test_phase1_setup.py::test_source_row_count_matches_profile[customers] PASSED
tests/test_phase1_setup.py::test_source_row_count_matches_profile[orders] PASSED
tests/test_phase1_setup.py::test_source_row_count_matches_profile[orders_incremental] PASSED
tests/test_phase1_setup.py::test_known_duplicates_present_in_source[customers] PASSED
tests/test_phase1_setup.py::test_known_duplicates_present_in_source[orders] PASSED

9 passed
```

HTML report: `reports/phase1_smoke_report.html`  
Execution log: `logs/pytest_execution.log`

The duplicate test is a positive check of a negative condition: the source is supposed to contain `C1012` and `O50030` twice. If someone "cleans" the file early, this test fails and tells you the answer key and the file no longer agree.

### What a real failure looks like

Delete the last data line of `orders.csv` and rerun:

```bash
pytest -m smoke -k "row_count and orders" --tb=short
```

Expected failure:

```
AssertionError: assert 40 == 41
```

Restore the line afterwards. The row is the `O50040` order. This is the behaviour to demo: the test fails because the data is wrong, and the message shows expected versus actual.

---

## 12. How to debug

| Symptom | What to check |
|---|---|
| `ModuleNotFoundError: pandas` (or pytest) | Wrong interpreter. `which python` must point at the `.venv` you installed into |
| `Setup verification FAILED` on row count | A CSV line was added or removed. Compare with `expected_source_profile.yaml` |
| `Setup verification FAILED` on columns | Header renamed or a comma added inside an unquoted field |
| Smoke tests not collected | You are not in `data-pipeline-automation/`, or `pytest.ini` is not visible |
| `WARN` on Snowflake variables | Normal in Phase 1. Copy `.env.example` to `.env` when you start the load phase |
| HTML report missing | Re-run with `--html=reports/phase1_smoke_report.html --self-contained-html` |
| Need the exact assertion | `pytest -vv --tb=short` and then `logs/pytest_execution.log` |

`logs/pytest_execution.log` format:

```
2026-11-17 09:04:09 | INFO     | tests.test_phase1_setup | test_phase1_setup.py:48 | customers duplicate customer_id values: ['C1012']
```

---

## 13. Coding standards

- PEP 8. `flake8 --max-line-length=100` is clean on Phase 1 modules.
- Docstrings on modules, public functions, and fixtures.
- Exceptions caught only where the framework can report them as a failed check. Unexpected errors still fail the test.
- No passwords, account names, or tokens in Python, YAML, or SQL.
- Read CSVs with `dtype=str` at the boundary so IDs and phone numbers are not recast.
- Comments explain why a rule exists (watermark, RAW-as-text, seeded duplicate), not what a line of Python already says.
- New validation modules follow the same shape: input frames or queries in, a result with status and failing keys out. Tests only assert. They do not reimplement the rule.

---

## 14. Delivery roadmap

Work is incremental. Each phase is runnable on its own before the next one starts.

| Phase | Delivered | Status |
|---|---|---|
| 1. Foundation | Layout, datasets, config, answer key, `verify_setup.py`, smoke tests, this README | **Done** |
| 2. Connectivity and extract | Config loader, logging utility, CSV and SQL connectors, Snowflake connector, extractor (counts, file check, schema), Snowflake DDL | Next |
| 3. Transform | Name standardisation, trim, dates, tax, order bands, NULL handling, orphan flag | Planned |
| 4. Load | RAW, STAGING, TRANSFORMED loads and incremental MERGE | Planned |
| 5. Validations | The nine reusable modules, each returning PASS or FAIL | Planned |
| 6. PyTest suites | Positive, negative, boundary, and parameterized tests per module | Planned |
| 7. Reporting | Run-level report: test id, module, source, target, expected, actual, status, error, timestamp. HTML and Allure | Planned |
| 8. CI/CD | GitHub Actions: install, test, publish reports, fail on `critical` | Planned |

---

## 15. How to explain this in an interview

Use one minute on the business, one minute on the design, then show a failure.

**Business.** "Orders and customers arrive from a CSV drop and an operational database. They land in Snowflake RAW as received, get cleaned in STAGING, and become revenue-ready facts in TRANSFORMED. I validate each hop so a duplicate or a bad amount is pinned to a layer."

**Design.** "Sources are declared in YAML: file, primary key, watermark, mandatory columns, and types. The validation code is generic. Adding a payments table is a config block and a file, not a new framework. Credentials are environment variables. Expected results live in a separate answer key, so tests are not checking the data against itself."

**Demo.** Run `python verify_setup.py` (28 checks, 2 expected warnings). Run `pytest -m smoke` (9 passed). Then show the seeded duplicate: the log line `customers duplicate customer_id values: ['C1012']`. Optionally break one row and show `assert 40 == 41` so it is obvious the suite fails closed.

**Questions you should be ready for**

| Question | Short answer |
|---|---|
| Why three schemas? | RAW is the audit copy, STAGING is the clean typed copy, TRANSFORMED is what finance and downstream jobs read. |
| How do you handle incremental load? | Watermark on `updated_at`. MERGE inserts new order ids and updates existing ones. The batch is proven by 2 updates, 5 inserts, and a distinct count of 45. |
| How do you avoid false type bugs? | RAW is all strings. Casts happen in STAGING, and a failed cast is reported. |
| What is a critical versus a warning defect? | Duplicate keys, mandatory NULLs, count mismatch, and revenue mismatch fail the build. Optional NULLs such as phone are profiled and do not fail the pipeline by themselves. |
| How would CI work? | Install from `requirements.txt`, run `verify_setup.py`, run `pytest -m critical`, publish the HTML report, and fail the job on a non-zero exit. |

---

## License

Sample project for learning and interview demonstration. Dataset rows are fictional.
