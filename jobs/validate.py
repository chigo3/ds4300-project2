"""Validate the pipeline end to end and write output/validation_report.md.

    spark-submit /home/iceberg/jobs/validate.py

1. Row counts: source (baseline) -> bronze (raw files) -> silver -> gold.
2. Join-key checks on the gold tables: no NULL keys, keys unique where they should be.
3. Record traces: three countries followed from the source systems to a gold row.
"""

import json
import os
from datetime import datetime, timezone

import boto3
from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

OUTPUT = os.environ.get("OUTPUT_DIR", "/home/iceberg/output")
BUCKET = "ds4300-lake"
PG_LOGIN = {"user": "etluser", "password": "etlpassword", "driver": "org.postgresql.Driver"}
# Canada: a plain match. Nepal: landlocked (BQ2). Sao Tome and Principe: accented name in REST Countries only.
TRACE = ["CAN", "NPL", "STP"]
TRACE_YEAR = 2020
GDP = "NY.GDP.PCAP.KD"

lines = []


def out(s=""):
    print(s)
    lines.append(s)


def table_md(header, rows):
    out("| " + " | ".join(header) + " |")
    out("|" + "---|" * len(header))
    for r in rows:
        out("| " + " | ".join("" if v is None else str(v) for v in r) + " |")
    out()


def main():
    spark = SparkSession.builder.appName("validate").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    metrics = json.load(open(f"{OUTPUT}/silver_metrics.json"))
    load_date = metrics["load_date"]
    baseline = json.load(open(f"{OUTPUT}/baseline_counts.json"))["counts"]
    manifest = {m["dataset"]: m for m in json.load(open(f"{OUTPUT}/manifests/{load_date}.json"))}
    raw = lambda d: f"s3a://{BUCKET}/raw/{d}/{load_date}/"  # noqa: E731
    count = lambda t: spark.table(t).count()  # noqa: E731

    out(f"# Validation report\n\nGenerated {datetime.now(timezone.utc).isoformat(timespec='seconds')} for bronze load `{load_date}`.\n")

    # ------------------------------------------------------------ 1. row counts
    out("## 1. Row counts: source -> raw -> clean\n")
    wdi_wide = spark.read.parquet(raw("wdi_data"))
    nonnull_cells = wdi_wide.select(sum(F.col(f"`{c}`").isNotNull().cast("long") for c in wdi_wide.columns if c.isdigit()).alias("n")) \
        .agg(F.sum("n")).first()[0]
    rc_raw = spark.read.json(raw("restcountries")).count()
    rows = [
        ["wdi_data", baseline["wdi_data"]["rows"], manifest["wdi_data"]["landed_row_count"], "silver.wdi_values",
         count("silver.wdi_values"),
         f"unpivoted: {manifest['wdi_data']['landed_row_count']} rows x 66 year columns = "
         f"{manifest['wdi_data']['landed_row_count'] * 66} cells, {nonnull_cells} non-empty kept"],
        ["wdi_data", "", "", "silver.wdi_indicators", count("silver.wdi_indicators"), "one row per distinct indicator code"],
        ["wdi_country", baseline["wdi_country"]["rows"], manifest["wdi_country"]["landed_row_count"], "silver.wdi_countries",
         count("silver.wdi_countries"), "1:1"],
        ["owid_co2", baseline["owid_co2"]["rows"], manifest["owid_co2"]["landed_row_count"], "silver.owid_co2",
         count("silver.owid_co2"), "1:1"],
        ["restcountries", baseline["restcountries"]["documents"], rc_raw, "silver.countries", count("silver.countries"),
         "1:1 (one row per document)"],
    ]
    for child in ["country_borders", "country_languages", "country_currencies", "country_timezones",
                  "country_continents", "country_capitals", "country_gini"]:
        rows.append(["restcountries", "", "", f"silver.{child}", count(f"silver.{child}"), "exploded child table"])
    table_md(["dataset", "source", "raw (S3)", "clean table", "clean rows", "difference explained"], rows)

    dups = [[k, v["rows_in"], v["exact_duplicates_removed"], v["rows_flagged_duplicate_key"], ", ".join(v["duplicate_key"])]
            for k, v in metrics.items() if isinstance(v, dict) and "rows_in" in v]
    out("Duplicates (silver):\n")
    table_md(["table", "rows in", "exact duplicates removed", "rows flagged (duplicate key)", "key"], dups)

    out("## 2. Row counts: curated (gold)\n")
    report = json.load(open(f"{OUTPUT}/join_report.json"))
    n = report["countries_in_all_three"]
    landlocked = spark.table("gold.country_profile").where("landlocked").count()
    pairs_expected = (spark.table("silver.country_borders").alias("b")
                      .join(spark.table("gold.country_profile").where("landlocked").alias("l"), F.col("b.iso3") == F.col("l.iso3"))
                      .join(spark.table("gold.country_profile").where("NOT landlocked").alias("c"), F.col("b.border_iso3") == F.col("c.iso3"))
                      .count())
    gold_rows = [
        ["gold.country_year_metrics", "countries + wdi_countries + wdi_values + owid_co2", count("gold.country_year_metrics"),
         f"{n} shared countries x 25 years (2000-2024) = {n * 25}"],
        ["gold.country_decoupling", "country_year_metrics", count("gold.country_decoupling"), f"one per shared country = {n}"],
        ["gold.country_profile", "country_year_metrics + country_borders", count("gold.country_profile"), f"one per shared country = {n}"],
        ["gold.landlocked_neighbor_pairs", "country_borders + country_profile", count("gold.landlocked_neighbor_pairs"),
         f"border pairs where one side is one of the {landlocked} landlocked shared countries and the other a coastal shared country = {pairs_expected}"],
    ]
    table_md(["curated table", "built from", "rows", "expected rows and why"], gold_rows)

    # ------------------------------------------------------------ 3. key checks
    out("## 3. Join-key checks on curated tables\n")
    checks = []
    for table, keys in [("gold.country_year_metrics", ["iso3", "year"]), ("gold.country_decoupling", ["iso3"]),
                        ("gold.country_profile", ["iso3"]), ("gold.landlocked_neighbor_pairs", ["landlocked_iso3", "neighbor_iso3"])]:
        df = spark.table(table)
        nulls = df.where(" OR ".join(f"{k} IS NULL" for k in keys)).count()
        total, distinct = df.count(), df.select(*keys).distinct().count()
        checks.append([table, ", ".join(keys), nulls, total, distinct,
                       "PASS" if nulls == 0 and total == distinct else "FAIL"])
    table_md(["table", "key", "null keys", "rows", "distinct keys", "result"], checks)

    # ------------------------------------------------------------ 4. traces
    out(f"## 4. Record traces ({', '.join(TRACE)}; GDP per capita and CO2 per capita in {TRACE_YEAR})\n")
    endpoint = boto3.client("rds").describe_db_instances(DBInstanceIdentifier="devecon-db")["DBInstances"][0]["Endpoint"]
    url = f"jdbc:postgresql://{endpoint['Address']}:{endpoint['Port']}/devecon"
    pg = lambda q: spark.read.jdbc(url, f"({q}) AS q", properties=PG_LOGIN).collect()  # noqa: E731
    c = boto3.client("docdb").describe_db_clusters(DBClusterIdentifier="countries-docdb")["DBClusters"][0]
    mongo = MongoClient(host=c["Endpoint"], port=c["Port"], username="docdbuser", password="docdbpassword")
    coll = mongo["restcountries"]["countries"]
    wdi_raw, owid_raw = spark.read.parquet(raw("wdi_data")), spark.read.parquet(raw("owid_co2"))
    rc_raw_df = spark.read.json(raw("restcountries"))

    for iso in TRACE:
        doc = coll.find_one({"codes.alpha_3": iso}, {"names.common": 1, "codes.alpha_3": 1, "landlocked": 1, "region": 1})
        src_wdi = pg(f"SELECT country_code, country_name, \"{TRACE_YEAR}\" AS v FROM wdi_data WHERE country_code = '{iso}' AND indicator_code = '{GDP}'")
        src_owid = pg(f"SELECT iso_code, country, co2_per_capita FROM owid_co2 WHERE iso_code = '{iso}' AND year = {TRACE_YEAR}")
        raw_wdi = wdi_raw.where(f"country_code = '{iso}' AND indicator_code = '{GDP}'").select(f"`{TRACE_YEAR}`").collect()
        raw_owid = owid_raw.where(f"iso_code = '{iso}' AND year = {TRACE_YEAR}").select("co2_per_capita").collect()
        raw_rc = rc_raw_df.where(F.col("codes.alpha_3") == iso).select("names.common", "landlocked").collect()
        s_wdi = spark.table("silver.wdi_values").where(f"country_code = '{iso}' AND indicator_code = '{GDP}' AND year = {TRACE_YEAR}").collect()
        s_owid = spark.table("silver.owid_co2").where(f"iso_code = '{iso}' AND year = {TRACE_YEAR}").select("country", "name_key", "co2_per_capita").collect()
        s_rc = spark.table("silver.countries").where(f"iso3 = '{iso}'").select("common_name", "name_key", "landlocked", "region").collect()
        g = spark.table("gold.country_year_metrics").where(f"iso3 = '{iso}' AND year = {TRACE_YEAR}") \
            .select("country_name", "region", "landlocked", "gdp_per_capita_usd", "co2_per_capita_t").collect()
        gd = spark.table("gold.country_decoupling").where(f"iso3 = '{iso}'").select("decoupling_status", "gdp_pc_change_pct", "co2_pc_change_pct").collect()

        out(f"### {iso}\n")
        table_md(["stage", "where", "what we see"], [
            ["source", "DocumentDB restcountries.countries", f"names.common={doc['names']['common'] if doc else None}, landlocked={doc.get('landlocked') if doc else None}, region={doc.get('region') if doc else None}"],
            ["source", "RDS wdi_data (wide)", f"{GDP} \"{TRACE_YEAR}\" = {src_wdi[0]['v'] if src_wdi else None} ({src_wdi[0]['country_name'] if src_wdi else ''})"],
            ["source", "RDS owid_co2", f"co2_per_capita = {src_owid[0]['co2_per_capita'] if src_owid else None} ({src_owid[0]['country'] if src_owid else ''})"],
            ["raw", f"raw/restcountries/{load_date}/countries.jsonl", f"{raw_rc[0].asDict() if raw_rc else None}"],
            ["raw", f"raw/wdi_data/{load_date}/*.parquet", f"\"{TRACE_YEAR}\" = {raw_wdi[0][0] if raw_wdi else None}"],
            ["raw", f"raw/owid_co2/{load_date}/*.parquet", f"co2_per_capita = {raw_owid[0][0] if raw_owid else None}"],
            ["clean", "silver.countries", f"{s_rc[0].asDict() if s_rc else None}"],
            ["clean", "silver.wdi_values", f"year={TRACE_YEAR}, value={s_wdi[0]['value'] if s_wdi else None}"],
            ["clean", "silver.owid_co2", f"{s_owid[0].asDict() if s_owid else None}"],
            ["curated", "gold.country_year_metrics", f"{g[0].asDict() if g else None}"],
            ["curated", "gold.country_decoupling", f"{gd[0].asDict() if gd else None}"],
        ])
    mongo.close()

    with open(f"{OUTPUT}/validation_report.md", "w") as f:
        f.write("\n".join(lines) + "\n")
    print(f"wrote {OUTPUT}/validation_report.md")
    spark.stop()
    failed = [c[0] for c in checks if c[-1] != "PASS"]
    if failed:
        raise SystemExit(f"key checks failed: {failed}")


if __name__ == "__main__":
    main()
