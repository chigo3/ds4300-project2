"""Extract every dataset from its source system into the bronze landing zone, unchanged.

    spark-submit /home/iceberg/jobs/extract_to_bronze.py

Dataset         Source system                       Bronze path (s3://ds4300-lake/...)         Format
-------------   ---------------------------------   ----------------------------------------   -----------
wdi_data        RDS Postgres devecon-db (JDBC)      raw/wdi_data/<date_loaded>/                Parquet
wdi_country     RDS Postgres devecon-db (JDBC)      raw/wdi_country/<date_loaded>/             Parquet
owid_co2        RDS Postgres devecon-db (JDBC)      raw/owid_co2/<date_loaded>/                Parquet
restcountries   DocumentDB countries-docdb (Mongo)  raw/restcountries/<date_loaded>/           JSON Lines

No transformation: the Postgres tables keep their columns and types (Parquet
stores them), and every country document is written back exactly as it sits
in DocumentDB, nesting included.

Safe to rerun on the same day: each dataset's <date_loaded> folder is cleared
and rewritten, so a second run replaces the first instead of adding to it.
Each folder also gets a _manifest.json (Spark skips files that start with _).
"""

import json
import os
import time
from datetime import datetime, timezone

import boto3
from pymongo import MongoClient
from pyspark.sql import SparkSession

BUCKET = "ds4300-lake"
LOAD_DATE = os.environ.get("LOAD_DATE") or datetime.now(timezone.utc).strftime("%Y-%m-%d")
OUTPUT = os.environ.get("OUTPUT_DIR", "/home/iceberg/output")

PG_INSTANCE, PG_DB = "devecon-db", "devecon"
PG_LOGIN = {"user": "etluser", "password": "etlpassword", "driver": "org.postgresql.Driver"}
PG_TABLES = ["wdi_data", "wdi_country", "owid_co2"]

DOC_CLUSTER = "countries-docdb"
DOC_LOGIN = ("docdbuser", "docdbpassword")
DOC_DB, DOC_COLLECTION = "restcountries", "countries"

s3 = boto3.client("s3")


def prefix(dataset):
    return f"raw/{dataset}/{LOAD_DATE}/"


def clear_prefix(dataset):
    """Delete whatever an earlier run on the same day left behind."""
    keys = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix(dataset))
            for o in page.get("Contents", [])]
    for i in range(0, len(keys), 1000):
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]]})
    return len(keys)


def data_files(dataset):
    return [o["Key"].rsplit("/", 1)[1] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix(dataset)).get("Contents", [])
            if not o["Key"].rsplit("/", 1)[1].startswith(("_", "."))]


def write_manifest(dataset, manifest):
    s3.put_object(Bucket=BUCKET, Key=prefix(dataset) + "_manifest.json",
                  Body=json.dumps(manifest, indent=2).encode(), ContentType="application/json")


def extract_postgres(spark):
    endpoint = boto3.client("rds").describe_db_instances(DBInstanceIdentifier=PG_INSTANCE)["DBInstances"][0]["Endpoint"]
    url = f"jdbc:postgresql://{endpoint['Address']}:{endpoint['Port']}/{PG_DB}"
    manifests = []
    for table in PG_TABLES:
        started = datetime.now(timezone.utc)
        source_rows = spark.read.jdbc(url, f"(SELECT count(*) AS n FROM {table}) AS q", properties=PG_LOGIN).first()["n"]
        removed = clear_prefix(table)
        df = spark.read.jdbc(url, table, properties=PG_LOGIN)
        target = f"s3a://{BUCKET}/{prefix(table)}"
        df.write.mode("overwrite").parquet(target)
        landed_rows = spark.read.parquet(target).count()
        m = {
            "dataset": table,
            "source_system": f"Amazon RDS for PostgreSQL ({PG_INSTANCE}), database {PG_DB}, table {table}",
            "extract_started_utc": started.isoformat(timespec="seconds"),
            "extract_finished_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "s3_prefix": f"s3://{BUCKET}/{prefix(table)}",
            "format": "parquet",
            "files": data_files(table),
            "source_row_count": source_rows,
            "landed_row_count": landed_rows,
            "counts_match": source_rows == landed_rows,
            "objects_replaced_from_earlier_run": removed,
        }
        write_manifest(table, m)
        manifests.append(m)
        print(f"{table}: {source_rows} source rows -> {landed_rows} rows in {m['s3_prefix']} "
              f"({len(m['files'])} files, match={m['counts_match']})")
    return manifests


def extract_docdb():
    c = boto3.client("docdb").describe_db_clusters(DBClusterIdentifier=DOC_CLUSTER)["DBClusters"][0]
    client = MongoClient(host=c["Endpoint"], port=c["Port"], username=DOC_LOGIN[0], password=DOC_LOGIN[1])
    coll = client[DOC_DB][DOC_COLLECTION]
    started = datetime.now(timezone.utc)
    source_docs = coll.count_documents({})
    # One document per line, exactly as stored (sorted by _id so reruns are byte-identical).
    body = "".join(json.dumps(doc, ensure_ascii=False) + "\n" for doc in coll.find().sort("_id", 1))
    client.close()

    removed = clear_prefix("restcountries")
    key = prefix("restcountries") + "countries.jsonl"
    s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode("utf-8"), ContentType="application/x-ndjson")
    landed = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read().decode("utf-8").count("\n")
    m = {
        "dataset": "restcountries",
        "source_system": f"Amazon DocumentDB ({DOC_CLUSTER}), database {DOC_DB}, collection {DOC_COLLECTION}",
        "extract_started_utc": started.isoformat(timespec="seconds"),
        "extract_finished_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "s3_prefix": f"s3://{BUCKET}/{prefix('restcountries')}",
        "format": "jsonl",
        "files": data_files("restcountries"),
        "source_row_count": source_docs,
        "landed_row_count": landed,
        "counts_match": source_docs == landed,
        "objects_replaced_from_earlier_run": removed,
    }
    write_manifest("restcountries", m)
    print(f"restcountries: {source_docs} documents -> {landed} lines in {m['s3_prefix']} (match={m['counts_match']})")
    return m


def main():
    t0 = time.time()
    spark = SparkSession.builder.appName("extract-to-bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print(f"load date: {LOAD_DATE}")

    manifests = extract_postgres(spark) + [extract_docdb()]
    spark.stop()

    os.makedirs(f"{OUTPUT}/manifests", exist_ok=True)
    with open(f"{OUTPUT}/manifests/{LOAD_DATE}.json", "w") as f:
        json.dump(manifests, f, indent=2)
    bad = [m["dataset"] for m in manifests if not m["counts_match"]]
    print(f"extract finished in {time.time() - t0:.0f}s; mismatched counts: {bad or 'none'}")
    if bad:
        raise SystemExit(f"row counts do not match the source for: {bad}")


if __name__ == "__main__":
    main()
