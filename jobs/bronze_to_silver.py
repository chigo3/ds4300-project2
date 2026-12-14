"""Clean the bronze files into typed silver Iceberg tables.

    spark-submit /home/iceberg/jobs/bronze_to_silver.py

Reads s3://ds4300-lake/raw/<dataset>/<LOAD_DATE>/ (latest load if LOAD_DATE is unset).

Silver table                 One row per                                Built from
---------------------------  -----------------------------------------  -------------
silver.wdi_values            economy x indicator x year (non-null)      wdi_data (unpivoted)
silver.wdi_indicators        WDI indicator                              wdi_data
silver.wdi_countries         WDI economy (countries and aggregates)     wdi_country
silver.owid_co2              OWID entity x year                         owid_co2
silver.countries             REST Countries country (flattened)         restcountries
silver.country_borders       country x land-border neighbour            restcountries.borders[]
silver.country_languages     country x language                         restcountries.languages[]
silver.country_currencies    country x currency                         restcountries.currencies[]
silver.country_timezones     country x UTC offset                       restcountries.timezones[]
silver.country_continents    country x continent                        restcountries.continents[]
silver.country_capitals      country x capital                          restcountries.capitals[]
silver.country_gini          country x year with a Gini value           restcountries.economy.gini_coefficient{}

Join keys (ISO alpha-3) are normalized the same way everywhere: whitespace
(including non-breaking spaces) removed, upper-cased, empty -> NULL. Country
names also get an ASCII `name_key` (accents stripped, punctuation dropped) so
codes that fail to join can be checked by name in silver_to_gold.py.
Counts of removed/flagged duplicates go to output/silver_metrics.json.
"""

import json
import os
import unicodedata

import boto3
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

BUCKET = "ds4300-lake"
OUTPUT = os.environ.get("OUTPUT_DIR", "/home/iceberg/output")
metrics = {}


# ------------------------------------------------------------------ helpers

def latest_load_date():
    if os.environ.get("LOAD_DATE"):
        return os.environ["LOAD_DATE"]
    pages = boto3.client("s3").list_objects_v2(Bucket=BUCKET, Prefix="raw/restcountries/", Delimiter="/")
    return sorted(p["Prefix"].split("/")[2] for p in pages.get("CommonPrefixes", []))[-1]


def iso_key(c):
    """Normalize an ISO alpha-3 code: strip all whitespace (incl. NBSP), upper-case, '' -> NULL."""
    cleaned = F.upper(F.regexp_replace(F.col(c) if isinstance(c, str) else c, r"[\s\u00A0]+", ""))
    return F.when(cleaned == "", None).otherwise(cleaned)


@F.udf(T.StringType())
def name_key(name):
    """'Côte d'Ivoire' -> 'COTEDIVOIRE', 'Curaçao' -> 'CURACAO': ASCII, upper, letters/digits only."""
    if name is None:
        return None
    ascii_ = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
    return "".join(ch for ch in ascii_.upper() if ch.isalnum()) or None


def dedupe(df, name, key_cols):
    """Remove exact duplicate rows; flag rows whose key still repeats (conflicting values)."""
    before = df.count()
    df = df.dropDuplicates()
    after = df.count()
    w = Window.partitionBy(*key_cols)
    # A row with a NULL key can't join anything; count it separately instead of
    # treating every NULL-key row as a duplicate of the others.
    key_missing = " OR ".join(f"{k} IS NULL" for k in key_cols)
    df = df.withColumn("is_duplicate_key", ~F.expr(key_missing) & (F.count(F.lit(1)).over(w) > 1))
    flagged = df.filter("is_duplicate_key").count()
    missing = df.filter(key_missing).count()
    metrics[name] = {"rows_in": before, "exact_duplicates_removed": before - after,
                     "duplicate_key": key_cols, "rows_flagged_duplicate_key": flagged,
                     "rows_with_null_key": missing, "rows_out": after}
    print(f"{name}: {before} rows in, {before - after} exact duplicates removed, "
          f"{flagged} rows flagged on key {key_cols}, {missing} with a NULL key, {after} rows out")
    return df


def write(spark, df, table):
    """Full refresh of an Iceberg table; the previous version stays as an older snapshot."""
    if spark.catalog.tableExists(table):
        df.writeTo(table).overwrite(F.lit(True))
    else:
        df.writeTo(table).using("iceberg").tableProperty("format-version", "2").create()
    n = spark.table(table).count()
    metrics.setdefault("tables", {})[table] = n
    print(f"  -> {table}: {n} rows")


# ------------------------------------------------------------------ WDI

def clean_wdi(spark, paths):
    wide = spark.read.parquet(paths["wdi_data"])
    years = sorted(c for c in wide.columns if c.isdigit())
    # Unpivot the 66 year columns into (year, value) rows; empty cells are dropped.
    stack = "stack({}, {}) AS (year, value)".format(len(years), ", ".join(f"'{y}', `{y}`" for y in years))
    long = (
        wide.select(
            iso_key("country_code").alias("country_code"),
            F.trim("indicator_code").alias("indicator_code"),
            F.expr(stack),
        )
        .where(F.col("value").isNotNull())
        .select(
            F.col("country_code").cast("string"),
            F.col("indicator_code").cast("string"),
            F.col("year").cast("int"),
            F.col("value").cast("double"),
        )
    )
    metrics["wdi_data_unpivot"] = {"wide_rows": wide.count(), "year_columns": len(years)}
    write(spark, dedupe(long, "wdi_values", ["country_code", "indicator_code", "year"]), "silver.wdi_values")

    # wdi_data repeats each indicator once per economy; collapse to one row per indicator
    # first so the duplicate check below only counts real conflicts.
    indicators = wide.select(
        F.trim("indicator_code").cast("string").alias("indicator_code"),
        F.trim("indicator_name").cast("string").alias("indicator_name"),
    ).distinct()
    write(spark, dedupe(indicators, "wdi_indicators", ["indicator_code"]), "silver.wdi_indicators")

    c = spark.read.parquet(paths["wdi_country"])
    countries = c.select(
        iso_key("country_code").cast("string").alias("country_code"),
        iso_key("alpha_2_code").cast("string").alias("iso2"),
        F.trim("short_name").cast("string").alias("short_name"),
        F.trim("table_name").cast("string").alias("table_name"),
        F.trim("long_name").cast("string").alias("long_name"),
        F.nullif(F.trim("region"), F.lit("")).cast("string").alias("region"),
        F.nullif(F.trim("income_group"), F.lit("")).cast("string").alias("income_group"),
        F.trim("currency_unit").cast("string").alias("currency_unit"),
        F.trim("lending_category").cast("string").alias("lending_category"),
        # WDI lists regions and income groups (WLD, EAS, HIC, ...) alongside countries; they have no region.
        F.col("region").isNull().alias("is_aggregate"),
        name_key(F.col("table_name")).alias("name_key"),
    )
    write(spark, dedupe(countries, "wdi_countries", ["country_code"]), "silver.wdi_countries")


# ------------------------------------------------------------------ OWID

def clean_owid(spark, paths):
    o = spark.read.parquet(paths["owid_co2"])
    numeric = [c for c in o.columns if c not in ("country", "year", "iso_code")]
    owid = o.select(
        F.trim("country").cast("string").alias("country"),
        F.col("year").cast("int").alias("year"),
        iso_key("iso_code").cast("string").alias("iso_code"),
        # OWID rows without an ISO code are aggregates (World, Africa, High-income countries, ...).
        iso_key("iso_code").isNull().alias("is_aggregate"),
        name_key(F.col("country")).alias("name_key"),
        *[F.col(c).cast("double").alias(c) for c in numeric],
    )
    write(spark, dedupe(owid, "owid_co2", ["country", "year"]), "silver.owid_co2")


# ------------------------------------------------------------------ REST Countries

BOOL = T.BooleanType()
S = T.StringType()
D = T.DoubleType()
COUNTRY_SCHEMA = T.StructType([
    T.StructField("_id", S),
    T.StructField("uuid", S),
    T.StructField("names", T.StructType([
        T.StructField("common", S), T.StructField("official", S), T.StructField("alternates", T.ArrayType(S))])),
    T.StructField("codes", T.StructType([T.StructField(k, S) for k in
                                         ["alpha_2", "alpha_3", "ccn3", "cioc", "fifa", "fips", "gec"]])),
    T.StructField("region", S),
    T.StructField("subregion", S),
    T.StructField("continents", T.ArrayType(S)),
    T.StructField("landlocked", BOOL),
    T.StructField("borders", T.ArrayType(S)),
    T.StructField("area", T.StructType([T.StructField("kilometers", D), T.StructField("miles", D)])),
    T.StructField("coordinates", T.StructType([T.StructField("lat", D), T.StructField("lng", D)])),
    T.StructField("population", T.LongType()),
    T.StructField("government_type", S),
    T.StructField("timezones", T.ArrayType(S)),
    T.StructField("calling_codes", T.ArrayType(S)),
    T.StructField("tlds", T.ArrayType(S)),
    T.StructField("languages", T.ArrayType(T.StructType([T.StructField(k, S) for k in
                                                         ["bcp47", "iso639_1", "iso639_2b", "iso639_2t", "iso639_3", "name", "native_name"]]))),
    T.StructField("currencies", T.ArrayType(T.StructType([T.StructField(k, S) for k in ["code", "name", "symbol"]]))),
    T.StructField("capitals", T.ArrayType(T.StructType([
        T.StructField("name", S),
        T.StructField("coordinates", T.StructType([T.StructField("lat", D), T.StructField("lng", D)])),
        T.StructField("attributes", T.MapType(S, BOOL)),
    ]))),
    # Keyed by year ("2018": 32.5, ...), so a map, not a struct.
    T.StructField("economy", T.StructType([T.StructField("gini_coefficient", T.MapType(S, D))])),
    T.StructField("memberships", T.MapType(S, BOOL)),
    T.StructField("classification", T.StructType([
        T.StructField("dependency", BOOL), T.StructField("dependency_type", S), T.StructField("disputed", BOOL),
        T.StructField("iso_status", S), T.StructField("sovereign", BOOL), T.StructField("un_member", BOOL),
        T.StructField("un_observer", BOOL)])),
    T.StructField("cars", T.StructType([T.StructField("driving_side", S), T.StructField("signs", T.ArrayType(S))])),
])


def clean_countries(spark, paths):
    docs = spark.read.schema(COUNTRY_SCHEMA).json(paths["restcountries"])
    docs = docs.withColumn("iso3", iso_key("codes.alpha_3"))
    mem = lambda k: F.coalesce(F.col("memberships")[k], F.lit(False))  # noqa: E731

    flat = docs.select(
        F.col("iso3").cast("string"),
        iso_key("codes.alpha_2").cast("string").alias("iso2"),
        # ISO numeric codes are 3 digits with leading zeros (Afghanistan = 004); restore any that were lost.
        # (Pad only real codes: a blank one must stay NULL, not become '000'.)
        F.lpad(F.nullif(F.trim("codes.ccn3"), F.lit("")), 3, "0").cast("string").alias("ccn3"),
        F.col("uuid").cast("string").alias("country_uuid"),
        F.trim("names.common").cast("string").alias("common_name"),
        F.trim("names.official").cast("string").alias("official_name"),
        name_key(F.col("names.common")).alias("name_key"),
        F.trim("region").cast("string").alias("region"),
        F.nullif(F.trim("subregion"), F.lit("")).cast("string").alias("subregion"),
        F.col("landlocked").cast("boolean"),
        F.col("area.kilometers").cast("double").alias("area_km2"),
        F.col("coordinates.lat").cast("double").alias("lat"),
        F.col("coordinates.lng").cast("double").alias("lng"),
        F.col("population").cast("bigint").alias("population"),
        F.col("government_type").cast("string"),
        F.col("classification.sovereign").cast("boolean").alias("is_sovereign"),
        F.col("classification.un_member").cast("boolean").alias("is_un_member"),
        F.col("classification.dependency").cast("boolean").alias("is_dependency"),
        mem("oecd").alias("is_oecd"), mem("eu").alias("is_eu"), mem("g20").alias("is_g20"),
        mem("opec").alias("is_opec"), mem("african_union").alias("is_african_union"),
        F.col("cars.driving_side").cast("string").alias("driving_side"),
        F.size(F.coalesce("borders", F.array())).cast("int").alias("border_count"),
    )
    write(spark, dedupe(flat, "countries", ["iso3"]), "silver.countries")

    children = {
        "silver.country_borders": docs.select("iso3", F.explode("borders").alias("b"))
            .select("iso3", iso_key("b").cast("string").alias("border_iso3")),
        "silver.country_languages": docs.select("iso3", F.explode("languages").alias("l"))
            .select("iso3", F.col("l.iso639_3").cast("string").alias("iso639_3"),
                    F.col("l.name").cast("string").alias("language_name"),
                    F.col("l.native_name").cast("string").alias("native_name")),
        "silver.country_currencies": docs.select("iso3", F.explode("currencies").alias("c"))
            .select("iso3", F.upper(F.trim("c.code")).cast("string").alias("currency_code"),
                    F.col("c.name").cast("string").alias("currency_name"),
                    F.col("c.symbol").cast("string").alias("currency_symbol")),
        "silver.country_timezones": docs.select("iso3", F.explode("timezones").alias("utc_offset"))
            .select("iso3", F.trim("utc_offset").cast("string").alias("utc_offset")),
        "silver.country_continents": docs.select("iso3", F.explode("continents").alias("continent"))
            .select("iso3", F.trim("continent").cast("string").alias("continent")),
        "silver.country_capitals": docs.select("iso3", F.explode("capitals").alias("c"))
            .select("iso3", F.col("c.name").cast("string").alias("capital_name"),
                    F.col("c.coordinates.lat").cast("double").alias("lat"),
                    F.col("c.coordinates.lng").cast("double").alias("lng"),
                    F.coalesce(F.col("c.attributes")["primary"], F.lit(False)).alias("is_primary")),
        "silver.country_gini": docs.select("iso3", F.explode("economy.gini_coefficient").alias("year", "gini"))
            .select("iso3", F.col("year").cast("int"), F.col("gini").cast("double")),
    }
    keys = {"silver.country_borders": ["iso3", "border_iso3"], "silver.country_languages": ["iso3", "iso639_3"],
            "silver.country_currencies": ["iso3", "currency_code"], "silver.country_timezones": ["iso3", "utc_offset"],
            "silver.country_continents": ["iso3", "continent"], "silver.country_capitals": ["iso3", "capital_name"],
            "silver.country_gini": ["iso3", "year"]}
    for table, df in children.items():
        write(spark, dedupe(df, table.split(".")[1], keys[table]), table)


def main():
    spark = SparkSession.builder.appName("bronze-to-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE DATABASE IF NOT EXISTS silver LOCATION 's3://warehouse/silver'")

    load_date = latest_load_date()
    print(f"reading bronze load {load_date}")
    paths = {d: f"s3a://{BUCKET}/raw/{d}/{load_date}/" for d in ["wdi_data", "wdi_country", "owid_co2", "restcountries"]}
    clean_wdi(spark, paths)
    clean_owid(spark, paths)
    clean_countries(spark, paths)

    metrics["load_date"] = load_date
    os.makedirs(OUTPUT, exist_ok=True)
    with open(f"{OUTPUT}/silver_metrics.json", "w") as f:
        json.dump(metrics, f, indent=2)
    spark.stop()


if __name__ == "__main__":
    main()
