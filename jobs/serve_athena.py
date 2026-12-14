"""Serve the gold tables through Athena: saved queries for the business questions.

    python3 /home/iceberg/jobs/serve_athena.py

Glue registration: every table Spark writes through the `glue` catalog (Glue's
Iceberg REST endpoint) is registered in the Glue Data Catalog as it is created,
so gold.* is queryable in Athena with no crawler. This script lists what is
registered, (re)creates one Athena saved query per question, runs each one, and
writes the results to output/athena/<name>.csv.

Floci's Athena runs on DuckDB and does not keep CREATE VIEW between queries, so
saved queries are the serving layer here; the SQL sticks to functions that both
Athena (Trino) and DuckDB support.
"""

import csv
import json
import os
import time

import boto3

OUTPUT = os.environ.get("OUTPUT_DIR", "/home/iceberg/output")
DATABASE = "gold"
athena = boto3.client("athena")
glue = boto3.client("glue")

QUERIES = {
    # ---------------------------------------------------------------- BQ1
    "bq1_decoupling_leaders": (
        "BQ1: countries that grew GDP per capita while cutting CO2 per capita, biggest GDP gains first",
        """SELECT country_name, region, income_group, base_year, end_year,
       gdp_pc_change_pct, co2_pc_change_pct
FROM gold.country_decoupling
WHERE decoupling_status = 'absolute decoupling'
ORDER BY gdp_pc_change_pct DESC
LIMIT 15"""),
    "bq1_decoupling_by_region": (
        "BQ1: how many countries in each region decoupled, relatively or absolutely",
        """SELECT region,
       count(*) AS countries,
       count_if(decoupling_status = 'absolute decoupling') AS absolute_decoupling,
       count_if(decoupling_status = 'relative decoupling') AS relative_decoupling,
       count_if(decoupling_status = 'coupled growth') AS coupled_growth,
       count_if(decoupling_status = 'no GDP growth') AS no_gdp_growth,
       round(100.0 * count_if(decoupling_status = 'absolute decoupling') / count(*), 1) AS pct_absolute,
       round(avg(gdp_pc_change_pct), 1) AS avg_gdp_pc_change_pct,
       round(avg(co2_pc_change_pct), 1) AS avg_co2_pc_change_pct
FROM gold.country_decoupling
WHERE decoupling_status <> 'insufficient data'
GROUP BY region
ORDER BY pct_absolute DESC"""),
    "bq1_decoupling_by_income_oecd": (
        "BQ1: decoupling share by World Bank income group and OECD membership",
        """SELECT income_group,
       CASE WHEN is_oecd THEN 'OECD' ELSE 'non-OECD' END AS oecd,
       count(*) AS countries,
       count_if(decoupling_status = 'absolute decoupling') AS absolute_decoupling,
       round(100.0 * count_if(decoupling_status = 'absolute decoupling') / count(*), 1) AS pct_absolute,
       round(avg(gdp_pc_change_pct), 1) AS avg_gdp_pc_change_pct,
       round(avg(co2_pc_change_pct), 1) AS avg_co2_pc_change_pct
FROM gold.country_decoupling
WHERE decoupling_status <> 'insufficient data'
GROUP BY income_group, CASE WHEN is_oecd THEN 'OECD' ELSE 'non-OECD' END
ORDER BY pct_absolute DESC"""),
    # ---------------------------------------------------------------- BQ2
    "bq2_landlocked_vs_coastal": (
        "BQ2: landlocked vs coastal countries, 2018-2022 averages",
        """SELECT CASE WHEN landlocked THEN 'landlocked' ELSE 'coastal' END AS geography,
       count(*) AS countries,
       round(avg(avg_gdp_per_capita_usd), 0) AS gdp_per_capita_usd,
       round(avg(avg_electricity_access_pct), 1) AS electricity_access_pct,
       round(avg(avg_renewable_energy_pct), 1) AS renewable_energy_pct,
       round(avg(avg_co2_per_capita_t), 2) AS co2_per_capita_t,
       round(avg(avg_co2_per_gdp_kg), 3) AS co2_per_gdp_kg
FROM gold.country_profile
GROUP BY CASE WHEN landlocked THEN 'landlocked' ELSE 'coastal' END
ORDER BY geography"""),
    "bq2_landlocked_neighbor_gaps": (
        "BQ2: each landlocked country against the average of its coastal land neighbours",
        """SELECT landlocked_country, region,
       count(*) AS coastal_neighbors,
       round(avg(landlocked_gdp_per_capita_usd), 0) AS gdp_pc,
       round(avg(neighbor_gdp_per_capita_usd), 0) AS neighbors_gdp_pc,
       round(100.0 * (avg(landlocked_gdp_per_capita_usd) / avg(neighbor_gdp_per_capita_usd) - 1), 1) AS gdp_pc_gap_pct,
       round(avg(landlocked_electricity_access_pct) - avg(neighbor_electricity_access_pct), 1) AS electricity_gap_pts,
       round(avg(landlocked_renewable_energy_pct) - avg(neighbor_renewable_energy_pct), 1) AS renewable_gap_pts,
       round(avg(landlocked_co2_per_capita_t) - avg(neighbor_co2_per_capita_t), 2) AS co2_pc_gap_t
FROM gold.landlocked_neighbor_pairs
GROUP BY landlocked_country, region
ORDER BY gdp_pc_gap_pct"""),
    "bq2_neighbor_gap_summary": (
        "BQ2: how often a landlocked country trails its coastal neighbours, by region",
        """SELECT region,
       count(*) AS landlocked_countries,
       count_if(gdp_pc_gap_pct < 0) AS poorer_than_neighbors,
       round(avg(gdp_pc_gap_pct), 1) AS avg_gdp_pc_gap_pct,
       round(avg(electricity_gap_pts), 1) AS avg_electricity_gap_pts,
       round(avg(renewable_gap_pts), 1) AS avg_renewable_gap_pts,
       round(avg(co2_pc_gap_t), 2) AS avg_co2_pc_gap_t
FROM (
  SELECT landlocked_country, region,
         100.0 * (avg(landlocked_gdp_per_capita_usd) / avg(neighbor_gdp_per_capita_usd) - 1) AS gdp_pc_gap_pct,
         avg(landlocked_electricity_access_pct) - avg(neighbor_electricity_access_pct) AS electricity_gap_pts,
         avg(landlocked_renewable_energy_pct) - avg(neighbor_renewable_energy_pct) AS renewable_gap_pts,
         avg(landlocked_co2_per_capita_t) - avg(neighbor_co2_per_capita_t) AS co2_pc_gap_t
  FROM gold.landlocked_neighbor_pairs
  GROUP BY landlocked_country, region
) g
GROUP BY region
ORDER BY landlocked_countries DESC"""),
}


def run(sql):
    qid = athena.start_query_execution(
        QueryString=sql, QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": "s3://athena-results/"})["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] not in ("QUEUED", "RUNNING"):
            break
        time.sleep(0.5)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"{status['State']}: {status.get('StateChangeReason')}")
    rows, token = [], None
    while True:
        kw = {"QueryExecutionId": qid, **({"NextToken": token} if token else {})}
        page = athena.get_query_results(**kw)
        rows += [[c.get("VarCharValue") for c in r["Data"]] for r in page["ResultSet"]["Rows"]]
        token = page.get("NextToken")
        if not token:
            return rows


def main():
    os.makedirs(f"{OUTPUT}/athena", exist_ok=True)

    tables = glue.get_tables(DatabaseName=DATABASE)["TableList"]
    catalog = [{"database": DATABASE, "table": t["Name"], "type": t.get("Parameters", {}).get("table_type", t.get("TableType")),
                "location": t.get("StorageDescriptor", {}).get("Location") or t.get("Parameters", {}).get("metadata_location")}
               for t in tables]
    with open(f"{OUTPUT}/glue_catalog.json", "w") as f:
        json.dump(catalog, f, indent=2)
    print(f"Glue database '{DATABASE}': {[c['table'] for c in catalog]}")

    # Recreate saved queries by name so reruns don't pile up duplicates.
    existing = athena.list_named_queries().get("NamedQueryIds", [])
    if existing:
        for nq in athena.batch_get_named_query(NamedQueryIds=existing)["NamedQueries"]:
            if nq["Name"] in QUERIES:
                athena.delete_named_query(NamedQueryId=nq["NamedQueryId"])

    for name, (description, sql) in QUERIES.items():
        athena.create_named_query(Name=name, Description=description, Database=DATABASE, QueryString=sql)
        rows = run(sql)
        with open(f"{OUTPUT}/athena/{name}.csv", "w", newline="") as f:
            csv.writer(f).writerows(rows)
        print(f"\n-- {name}: {description} ({len(rows) - 1} rows)")
        for r in rows[:8]:
            print("  " + " | ".join("" if v is None else v for v in r))
    print(f"\nsaved queries: {len(QUERIES)}; results in {OUTPUT}/athena/")


if __name__ == "__main__":
    main()
