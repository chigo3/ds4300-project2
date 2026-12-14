"""Integrate the three cleaned datasets into gold Iceberg tables for the business questions.

    spark-submit /home/iceberg/jobs/silver_to_gold.py

Join key: ISO 3166-1 alpha-3, normalized in silver
    REST Countries  silver.countries.iso3
    WDI             silver.wdi_countries.country_code / silver.wdi_values.country_code
    OWID            silver.owid_co2.iso_code

Gold table                        One row per
--------------------------------  ---------------------------------------------------------------
gold.country_year_metrics         country x year (2000-2024), for countries present in all three
gold.country_decoupling           country: GDP/capita vs CO2/capita change since 2000      (BQ1)
gold.country_profile              country: 2018-2022 averages + landlocked/border facts    (BQ2)
gold.landlocked_neighbor_pairs    landlocked country x coastal land neighbour              (BQ2)

Unmatched keys on every side of every join go to output/join_report.json.
"""

import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

OUTPUT = os.environ.get("OUTPUT_DIR", "/home/iceberg/output")
YEARS = (2000, 2024)
PROFILE_YEARS = (2018, 2022)  # recent window, averaged so one missing year doesn't drop a country

WDI_INDICATORS = {
    "NY.GDP.PCAP.KD": "gdp_per_capita_usd",       # GDP per capita, constant 2015 US$
    "SP.POP.TOTL": "population",
    "EG.ELC.ACCS.ZS": "electricity_access_pct",   # % of population with electricity
    "EG.FEC.RNEW.ZS": "renewable_energy_pct",     # renewables, % of final energy consumption
}
OWID_COLUMNS = {
    "co2": "co2_mt",                              # million tonnes CO2 (fossil + industry)
    "co2_per_capita": "co2_per_capita_t",
    "co2_per_gdp": "co2_per_gdp_kg",              # kg CO2 per international-$ of GDP
    "energy_per_capita": "energy_per_capita_kwh",
}


def write(spark, df, table):
    if spark.catalog.tableExists(table):
        df.writeTo(table).overwrite(F.lit(True))
    else:
        df.writeTo(table).using("iceberg").tableProperty("format-version", "2").create()
    print(f"  -> {table}: {spark.table(table).count()} rows")


def side_report(left, right, lkey, rkey, lname, rname):
    """Keys on each side that have no partner on the other side, with names for the write-up."""
    l_only = left.join(right, left[lkey] == right[rkey], "left_anti")
    r_only = right.join(left, right[rkey] == left[lkey], "left_anti")
    to_list = lambda df, k: sorted([r.asDict() for r in df.select(F.col(k).alias("code"), "name").collect()],  # noqa: E731
                                   key=lambda d: d["code"] or "")
    return {f"{lname}_only": to_list(l_only, lkey), f"{rname}_only": to_list(r_only, rkey),
            f"{lname}_only_count": l_only.count(), f"{rname}_only_count": r_only.count()}


def main():
    spark = SparkSession.builder.appName("silver-to-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE DATABASE IF NOT EXISTS gold LOCATION 's3://warehouse/gold'")

    rc = spark.table("silver.countries").where("NOT is_duplicate_key")
    wdi_c = spark.table("silver.wdi_countries").where("NOT is_duplicate_key")
    wdi_v = spark.table("silver.wdi_values").where("NOT is_duplicate_key")
    owid = spark.table("silver.owid_co2").where("NOT is_duplicate_key")

    # ---------------------------------------------------------- join diagnostics
    rc_keys = rc.select(F.col("iso3"), F.col("common_name").alias("name"), F.col("name_key"))
    wdi_keys = wdi_c.where("NOT is_aggregate").select(F.col("country_code"), F.col("table_name").alias("name"), "name_key")
    owid_keys = owid.where("NOT is_aggregate").groupBy("iso_code").agg(F.first("country").alias("name"), F.first("name_key").alias("name_key"))

    report = {
        "restcountries_vs_wdi": side_report(rc_keys, wdi_keys, "iso3", "country_code", "restcountries", "wdi"),
        "restcountries_vs_owid": side_report(rc_keys, owid_keys, "iso3", "iso_code", "restcountries", "owid"),
        "wdi_vs_owid": side_report(wdi_keys, owid_keys, "country_code", "iso_code", "wdi", "owid"),
        # Rows that can never join by design: regional/income aggregates carry no country ISO code.
        "excluded_aggregates": {
            "wdi_aggregate_economies": wdi_c.where("is_aggregate").count(),
            "wdi_value_rows_for_aggregates": wdi_v.join(wdi_c.where("is_aggregate"), "country_code", "left_semi").count(),
            "wdi_value_rows_for_codes_missing_from_wdi_country": wdi_v.join(wdi_c, "country_code", "left_anti").count(),
            "owid_rows_without_iso_code": owid.where("is_aggregate").count(),
        },
    }
    # Same country under different codes? Re-try every unmatched pair by accent-free name.
    rescued = []
    for a, b, ak, bk in [(rc_keys, wdi_keys, "iso3", "country_code"), (rc_keys, owid_keys, "iso3", "iso_code"),
                         (wdi_keys, owid_keys, "country_code", "iso_code")]:
        la = a.join(b, a[ak] == b[bk], "left_anti")
        lb = b.join(a, b[bk] == a[ak], "left_anti")
        for r in la.alias("x").join(lb.alias("y"), "name_key").select(
                F.col(f"x.{ak}").alias("code_a"), F.col(f"y.{bk}").alias("code_b"), F.col("x.name").alias("name")).collect():
            rescued.append(r.asDict())
    report["unmatched_codes_with_same_name"] = rescued

    # ---------------------------------------------------------- the shared country list
    # Countries present in all three datasets (inner joins on the normalized ISO3 key).
    spine = (
        rc.alias("r")
        .join(wdi_c.where("NOT is_aggregate").alias("w"), F.col("r.iso3") == F.col("w.country_code"))
        .join(owid_keys.alias("o"), F.col("r.iso3") == F.col("o.iso_code"))
        .select(
            F.col("r.iso3"), F.col("r.common_name").alias("country_name"), F.col("r.region"), F.col("r.subregion"),
            F.col("w.income_group"), F.col("r.landlocked"), F.col("r.is_oecd"), F.col("r.border_count"),
            F.col("r.area_km2"),
        )
    )
    report["countries_in_all_three"] = spine.count()

    # ---------------------------------------------------------- gold.country_year_metrics
    years = spark.range(YEARS[0], YEARS[1] + 1).select(F.col("id").cast("int").alias("year"))
    wdi_wide = (
        wdi_v.where(F.col("indicator_code").isin(list(WDI_INDICATORS)))
        .where(F.col("year").between(*YEARS))
        .groupBy("country_code", "year")
        .pivot("indicator_code", list(WDI_INDICATORS))
        .agg(F.first("value"))
    )
    for code, name in WDI_INDICATORS.items():
        wdi_wide = wdi_wide.withColumnRenamed(code, name)
    owid_y = owid.where("NOT is_aggregate").where(F.col("year").between(*YEARS)).select(
        F.col("iso_code"), F.col("year"), *[F.col(c).alias(n) for c, n in OWID_COLUMNS.items()])

    # Every shared country gets every year, so the row count is exactly countries x 25;
    # a missing indicator value is a NULL, not a missing row.
    cym = (
        spine.crossJoin(years).alias("s")
        .join(wdi_wide.alias("w"), (F.col("s.iso3") == F.col("w.country_code")) & (F.col("s.year") == F.col("w.year")), "left")
        .join(owid_y.alias("o"), (F.col("s.iso3") == F.col("o.iso_code")) & (F.col("s.year") == F.col("o.year")), "left")
        .select("s.*", *[F.col(f"w.{n}") for n in WDI_INDICATORS.values()], *[F.col(f"o.{n}") for n in OWID_COLUMNS.values()])
        .withColumn("population", F.col("population").cast("bigint"))
    )
    write(spark, cym, "gold.country_year_metrics")
    cym = spark.table("gold.country_year_metrics")

    # ---------------------------------------------------------- gold.country_decoupling (BQ1)
    both = cym.where("gdp_per_capita_usd IS NOT NULL AND co2_per_capita_t IS NOT NULL")
    base = (both.where(F.col("year").between(2000, 2005)).groupBy("iso3").agg(F.min("year").alias("base_year")))
    end = both.groupBy("iso3").agg(F.max("year").alias("end_year"))
    at = lambda alias: both.select("iso3", "year", F.col("gdp_per_capita_usd").alias(f"gdp_pc_{alias}"),  # noqa: E731
                                   F.col("co2_per_capita_t").alias(f"co2_pc_{alias}"))
    dec = (
        spine.join(base, "iso3", "left").join(end, "iso3", "left")
        .join(at("base").withColumnRenamed("year", "base_year"), ["iso3", "base_year"], "left")
        .join(at("end").withColumnRenamed("year", "end_year"), ["iso3", "end_year"], "left")
        .withColumn("gdp_pc_change_pct", F.round((F.col("gdp_pc_end") / F.col("gdp_pc_base") - 1) * 100, 1))
        .withColumn("co2_pc_change_pct", F.round((F.col("co2_pc_end") / F.col("co2_pc_base") - 1) * 100, 1))
        .withColumn(
            "decoupling_status",
            F.when(F.col("gdp_pc_change_pct").isNull() | F.col("co2_pc_change_pct").isNull()
                   | (F.col("end_year") - F.col("base_year") < 10), "insufficient data")
            .when(F.col("gdp_pc_change_pct") <= 0, "no GDP growth")
            .when(F.col("co2_pc_change_pct") < 0, "absolute decoupling")
            .when(F.col("co2_pc_change_pct") < F.col("gdp_pc_change_pct"), "relative decoupling")
            .otherwise("coupled growth"),
        )
        .select("iso3", "country_name", "region", "subregion", "income_group", "is_oecd", "landlocked",
                "base_year", "end_year", "gdp_pc_base", "gdp_pc_end", "gdp_pc_change_pct",
                "co2_pc_base", "co2_pc_end", "co2_pc_change_pct", "decoupling_status")
    )
    write(spark, dec, "gold.country_decoupling")

    # ---------------------------------------------------------- gold.country_profile (BQ2)
    metrics = list(WDI_INDICATORS.values())[:1] + ["electricity_access_pct", "renewable_energy_pct",
                                                    "co2_per_capita_t", "co2_per_gdp_kg", "energy_per_capita_kwh"]
    recent = cym.where(F.col("year").between(*PROFILE_YEARS)).groupBy("iso3").agg(
        *[F.round(F.avg(m), 3).alias(f"avg_{m}") for m in metrics])
    borders = spark.table("silver.country_borders").where("NOT is_duplicate_key")
    coastal_flags = rc.select(F.col("iso3").alias("border_iso3"), F.col("landlocked").alias("nb_landlocked"))
    nb = (borders.join(coastal_flags, "border_iso3", "left").groupBy("iso3").agg(
        F.count("*").alias("land_neighbors"),
        F.sum(F.when(~F.col("nb_landlocked"), 1).otherwise(0)).cast("int").alias("coastal_land_neighbors")))
    profile = (
        spine.join(recent, "iso3", "left").join(nb, "iso3", "left")
        .withColumn("land_neighbors", F.coalesce("land_neighbors", F.lit(0)).cast("int"))
        .withColumn("coastal_land_neighbors", F.coalesce("coastal_land_neighbors", F.lit(0)))
        .withColumn("profile_years", F.lit(f"{PROFILE_YEARS[0]}-{PROFILE_YEARS[1]}"))
    )
    write(spark, profile, "gold.country_profile")
    profile = spark.table("gold.country_profile")

    # ---------------------------------------------------------- gold.landlocked_neighbor_pairs (BQ2)
    L = profile.where("landlocked").alias("l")
    C = profile.where("NOT landlocked").alias("c")
    pairs = (
        borders.alias("b")
        .join(L, F.col("b.iso3") == F.col("l.iso3"))
        .join(C, F.col("b.border_iso3") == F.col("c.iso3"))
        .select(
            F.col("l.iso3").alias("landlocked_iso3"), F.col("l.country_name").alias("landlocked_country"),
            F.col("l.region"), F.col("c.iso3").alias("neighbor_iso3"), F.col("c.country_name").alias("neighbor_country"),
            *[F.col(f"l.avg_{m}").alias(f"landlocked_{m}") for m in metrics],
            *[F.col(f"c.avg_{m}").alias(f"neighbor_{m}") for m in metrics],
        )
    )
    write(spark, pairs, "gold.landlocked_neighbor_pairs")

    os.makedirs(OUTPUT, exist_ok=True)
    with open(f"{OUTPUT}/join_report.json", "w") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
    print(json.dumps({k: v for k, v in report.items() if not isinstance(v, dict)} | {
        k: {kk: vv for kk, vv in v.items() if kk.endswith("count") or not isinstance(vv, list)}
        for k, v in report.items() if isinstance(v, dict)}, indent=1, ensure_ascii=False)[:3000])
    spark.stop()


if __name__ == "__main__":
    main()
