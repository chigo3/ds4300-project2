# DS 4300 Project 2: Growth, Carbon, and Coastlines

Chigozirim Ike, Ugochi Onyejiaka

Dataset pair 10 (World Development Indicators + REST Countries) plus Our World in Data CO₂ as the third dataset.
One `docker compose up` loads the sources, extracts them to S3, cleans them into Iceberg tables with Spark,
joins them into curated tables, registers everything in Glue, answers the two business questions with Athena
saved queries, and writes a validation report.

- **BQ1:** Since 2000, which countries grew GDP per capita while cutting CO₂ per capita, and how does that differ by region, income group, and OECD membership?
- **BQ2:** Do landlocked countries trail their coastal neighbours on GDP per capita, electricity access, and renewables, and do they emit less CO₂?

## Data

Shared folder: https://drive.google.com/drive/folders/1KzmAXJ7VSJMwVcmuW8gt862HtRLmUs1O?usp=sharing

Download these three files from the shared folder into `data/source/` (the folder is git-ignored):

| File | Size | Source |
|---|---|---|
| `WDI_CSV.zip` | ~282 MB | World Bank bulk download (databank.worldbank.org/data/download/WDI_CSV.zip) |
| `owid-co2-data.csv` | ~15 MB | github.com/owid/co2-data |
| `restcountries_v5.json` | ~0.7 MB | REST Countries v5 API, the 254 countries we pulled (3 requests) |

You should end up with `data/source/WDI_CSV.zip`, `data/source/owid-co2-data.csv`, and `data/source/restcountries_v5.json`.

If a file is missing, the `sources` container downloads WDI and OWID itself. REST Countries needs an API key for that:
copy `.env.example` to `.env` and set `RESTCOUNTRIES_API_KEY` (free key from restcountries.com). No key is needed when
`restcountries_v5.json` is already in `data/source/`.

## Run

Needs Docker Desktop with about 8 GB of memory.

```bash
docker compose up --build
```

About 2–3 minutes from a clean start (134 s measured); building the images the first time adds a few minutes.
Floci stays running afterwards so you can look around; `docker compose down` stops it.

To run a single stage again (for example the extract, which is safe to rerun on the same day):

```bash
docker compose run --rm pipeline spark-submit jobs/extract_to_bronze.py
```

## What runs

| Container | Does |
|---|---|
| `floci` | Emulated AWS: S3, Glue (Iceberg REST catalog), Athena, RDS Postgres, DocumentDB |
| `sources` | One-shot: creates RDS `devecon-db` and DocumentDB `countries-docdb`, loads the three files, writes baseline counts |
| `pipeline` | One-shot Spark 3.5 + Iceberg 1.9 container that runs `scripts/run_pipeline.sh` |

Pipeline stages (`jobs/`):

1. `extract_to_bronze.py`: RDS and DocumentDB → `s3://ds4300-lake/raw/<dataset>/<load_date>/` (Parquet / JSON Lines) with a `_manifest.json` per folder; fails if counts don't match the source.
2. `bronze_to_silver.py`: explicit types, WDI unpivot, REST flattened with child tables for each array, ISO3 / name / ccn3 key normalization, duplicate handling → 12 Iceberg tables in Glue database `silver`.
3. `silver_to_gold.py`: join report for unmatched keys, then 4 curated tables in Glue database `gold`.
4. `serve_athena.py`: lists the Glue catalog, creates and runs the 6 Athena saved queries.
5. `validate.py`: row counts by layer, null / unique key checks, 3 record traces (CAN, NPL, STP).

## Outputs (`output/`)

| File | Contents |
|---|---|
| `baseline_counts.json` | Source row / document counts |
| `manifests/<date>.json` | Copies of the bronze manifests |
| `silver_metrics.json` | Rows in/out, duplicates removed and flagged, per silver table |
| `join_report.json` | Keys that failed to join between each pair of sources |
| `glue_catalog.json` | Tables registered in Glue |
| `athena/*.csv` | Results of each saved query |
| `validation_report.md` | All validation checks and the record traces |

## Report

`report/DS4300-Project2-Report.pdf` is the submitted deck. `report/build_deck.py` fills the course template from the files in `output/`.
