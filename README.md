<div align="center">

# AMFI NAV Fetcher

**A checkpointed Python ETL pipeline for downloading and analysing historical Indian mutual-fund NAV data from AMFI.**

</div>

This project downloads daily Net Asset Value history from the [Association of Mutual Funds in India](https://www.amfiindia.com/) portal, cleans and deduplicates the records, and exports analysis-ready datasets in CSV, Parquet, and optionally SQLite formats.

It also includes a small analysis script that ranks schemes by NAV growth across the downloaded period.

> [!CAUTION]
> The output is historical market data, not investment advice. NAV growth alone does not represent total return, risk, suitability, fees, taxation, survivorship bias, or future performance. Verify data against official sources before using it for research or decisions.

## Features

- Downloads one or more years of daily NAV history for AMFI schemes.
- Splits requests into safe 85-day chunks to stay within the source endpoint's date-range constraints.
- Uses concurrent workers, connection pooling, retries, exponential backoff, timeouts, and configurable request pacing.
- Saves every completed chunk as a Parquet checkpoint and resumes interrupted runs automatically.
- Normalizes dates and numeric fields, removes invalid rows, and deduplicates by scheme and date.
- Supports Direct, Regular, and Growth-only filtering.
- Writes CSV, Snappy-compressed Parquet, metadata JSON, rotating logs, and optional indexed SQLite output.
- Produces a complete NAV-growth ranking and prints the top three schemes for the fetched period.

## Pipeline

```text
AMFI NAV history endpoint
          |
          v
85-day date chunks -> concurrent downloads -> Parquet checkpoints
          |
          v
parse + normalize + filter + deduplicate
          |
          +--> CSV
          +--> Parquet
          +--> SQLite (optional)
          +--> metadata JSON and logs
          |
          v
NAV growth ranking
```

## Included data snapshot

The checked-in metadata describes a completed one-year run:

| Field | Value |
| --- | ---: |
| Rows | 2,053,097 |
| Unique scheme codes | 8,495 |
| Date range | 20 May 2025 – 19 May 2026 |
| Successful chunks | 5 |
| Failed chunks | 0 |

The current sample is stored in `data/amfi_nav_1y.parquet`; per-chunk recovery files are under `checkpoints/`.

## Requirements

- Python 3.10 or newer
- Internet access to `portal.amfiindia.com`

Install the dependencies:

```bash
git clone https://github.com/vianmangal/AMFI-MF.git
cd AMFI-MF

python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

On Windows, activate the environment with `.venv\Scripts\activate`.

## Usage

Fetch the last year using the defaults:

```bash
python amfi_fetch.py
```

Choose the history length and download concurrency:

```bash
python amfi_fetch.py --years 3 --workers 8
```

Use a slower request interval when the AMFI endpoint is under load:

```bash
python amfi_fetch.py --sleep 1.5
```

Export an indexed SQLite database in addition to CSV and Parquet:

```bash
python amfi_fetch.py --sqlite
```

Filter the dataset:

```bash
# Direct plans only
python amfi_fetch.py --direct-only

# Regular plans only
python amfi_fetch.py --regular-only

# Growth options only
python amfi_fetch.py --growth-only

# Combine compatible options
python amfi_fetch.py --direct-only --growth-only --sqlite
```

Increase log detail:

```bash
python amfi_fetch.py --log-level DEBUG
```

Run `python amfi_fetch.py --help` for the complete CLI reference.

## Resume an interrupted run

Every completed date range is written to `checkpoints/chunk_<from>_<to>.parquet`. Re-run the same command after an interruption and the pipeline will reuse valid checkpoints rather than downloading those chunks again.

Delete the checkpoint files only when you intentionally want a completely fresh fetch.

## Outputs

| Path | Description |
| --- | --- |
| `data/amfi_nav_1y.csv` | Full cleaned NAV history in CSV format |
| `data/amfi_nav_1y.parquet` | Snappy-compressed, analysis-friendly Parquet dataset |
| `data/amfi_nav_1y.db` | Optional SQLite database containing an indexed `nav_history` table |
| `data/amfi_nav_1y_metadata.json` | Row counts, coverage dates, chunk status, and runtime |
| `data/nav_growth_ranked.csv` | All schemes ranked by NAV percentage growth |
| `checkpoints/chunk_*.parquet` | Resumable per-date-range downloads |
| `logs/amfi_fetch.log` | Rotating execution log |

## Dataset schema

| Column | Type | Description |
| --- | --- | --- |
| `scheme_code` | string | AMFI scheme identifier |
| `scheme_name` | string | Scheme name reported by AMFI |
| `isin_growth` | string | Growth or dividend-payout ISIN where available |
| `isin_reinvestment` | string | Dividend-reinvestment ISIN where available |
| `nav` | float | Net Asset Value |
| `repurchase_price` | float | Repurchase price where reported |
| `sale_price` | float | Sale price where reported |
| `date` | datetime | NAV observation date |

## Rank schemes by NAV growth

After the fetch completes, run:

```bash
python top3_nav_growth.py
```

The script compares the first and last available NAV for every scheme code, prints the three largest percentage increases, and writes the complete ranking to `data/nav_growth_ranked.csv`.

This is a simple descriptive calculation. It does not account for distributions, scheme mergers, category differences, volatility, drawdowns, fees, or risk-adjusted return.

## Project structure

```text
AMFI-MF/
├── amfi_fetch.py          # ETL command-line application
├── top3_nav_growth.py     # Historical NAV-growth calculation
├── requirements.txt       # Python dependencies
├── EXECUTION_GUIDE.md     # Extended operational guide
├── checkpoints/           # Resumable chunk data
├── data/                  # Final datasets and metadata
└── logs/                  # Rotating runtime log
```

## Data source and responsible use

The downloader uses AMFI's historical NAV report endpoint. Keep a polite delay between requests, reduce `--workers` if the source begins rate-limiting, and follow AMFI's applicable terms and data policies.
