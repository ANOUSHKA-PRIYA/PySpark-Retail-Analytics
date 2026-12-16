# PySpark Retail Analytics

A small, portfolio-ready data engineering project that turns raw retail CSV files into clean,
query-friendly datasets and sales reports.

The project is intentionally compact: it is large enough to demonstrate practical PySpark
skills, but small enough to run locally and explain clearly in an interview.

## What it demonstrates

- Explicit Spark schemas instead of automatic type inference
- CDC-style deduplication using a window function and `updated_at`
- Data-quality rules with rejected-record quarantine
- Customer and product dimension joins
- Decimal-safe revenue calculations
- Daily and category-level aggregations
- Partitioned Parquet output for analytical workloads
- Unit and end-to-end tests with `pytest`
- Automated linting and tests with GitHub Actions

## Pipeline

```mermaid
flowchart LR
    A[Raw CSV files] --> B[Schema enforcement]
    B --> C[Latest-record deduplication]
    C --> D{Data quality}
    D -->|Valid| E[Customer and product joins]
    D -->|Invalid| F[Rejected JSON]
    E -->|Missing key| F
    E --> G[Curated partitioned Parquet]
    G --> H[Daily sales CSV]
    G --> I[Category sales CSV]
```

## Quick start

Prerequisites:

- Python 3.10 through 3.13
- Java 17 or Java 21

On macOS, select Java 17 if multiple Java versions are installed:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
```

Create an environment and install the project:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

Run the demo:

```bash
retail-analytics --input-dir data/raw --output-dir output
```

Run the checks:

```bash
ruff check .
pytest
```

## Generated output

```text
output/
├── curated/
│   └── sales/                 # Parquet, partitioned by order_date
├── rejected/
│   └── orders/                # Invalid and missing-dimension records as JSON
├── reports/
│   ├── category_sales/        # Ranked category KPIs as CSV
│   └── daily_sales/           # Daily KPIs as CSV
└── run_summary.json           # Observable pipeline row counts
```

Rerunning the job is deterministic and overwrites only its generated output directories.

## Data-quality behavior

The sample data deliberately includes:

- A duplicate order update, where only the latest version is retained
- An order with zero quantity
- An order with a discount above 100%
- An unknown customer key
- An unknown product key

Bad records are preserved with readable rejection reasons instead of being silently dropped.

## Project structure

```text
.
├── .github/workflows/ci.yml
├── data/raw/
├── src/retail_analytics/
│   ├── job.py
│   ├── schemas.py
│   └── transforms.py
├── tests/
├── LICENSE
├── pyproject.toml
└── README.md
```

## License

MIT
