# Growth, Carbon, and Coastlines

DS 4300 Project 2 · Chigozirim Ike and Ugochi Onyejiaka

Between 2000 and 2024, Uzbekistan more than tripled its GDP per person and cut its CO₂ per person by a third.
Nepal sits between China and India with no coastline, and from 2018 to 2022 it produced about $1,060 of GDP
per person while its two neighbours averaged $6,370. We built this pipeline to find out which of those
stories is the rule.

**Can a country get richer while it emits less?** 63 of the 195 countries with enough data did it, and most
of them are rich: 31 of 35 high-income OECD members made the cut, and none of the 23 low-income countries
did. In Europe 76% of countries pulled it off; in Africa, 12%.

**Does a missing coastline hold a country back?** In Asia and Africa, yes. 28 of the 40 landlocked countries
with GDP data earn less per person than their coastal neighbours, about half as much in Asia and 40% less in
Africa. Europe flips the pattern. Switzerland and Luxembourg earn more than twice what their neighbours do.

Answering both questions takes three datasets that disagree about what a country is. The World Bank's World
Development Indicators carry the economics in one wide table, a column per year, which we unpivot from 398,468
rows into 9 million values. REST Countries supplies geography as nested JSON: borders, the landlocked flag, OECD
membership. Our World in Data adds the CO₂ figures. The three agree on 206 countries. Kosovo goes by two
different codes, and the World Bank publishes nothing for Taiwan.

One `docker compose up` runs the whole pipeline on emulated AWS. It loads the sources into RDS and DocumentDB,
extracts them to S3, cleans them into Iceberg tables with Spark, joins them, registers everything in Glue,
answers both questions with Athena saved queries, and writes a validation report.

The business questions as the report states them (dataset pair 10 plus OWID CO₂ as the third dataset):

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
