"""Create the three source systems on Floci and load the raw datasets into them.

    docker compose up            (runs as the one-shot `sources` service)

Source system                         Dataset                      Table / collection
-----------------------------------   --------------------------   -----------------------------------
RDS for PostgreSQL  `devecon-db`      WDI bulk download (CSV)      wdi_data, wdi_country
RDS for PostgreSQL  `devecon-db`      OWID CO2 data (CSV)          owid_co2
DocumentDB          `countries-docdb` REST Countries v5 (JSON)     restcountries.countries

The files come from data/source/ (see README for the shared-folder link). If a
file is missing it is downloaded once and cached there, so reruns never hit the
upstream sites again. REST Countries needs RESTCOUNTRIES_API_KEY for that first
download.

Safe to rerun: a table or collection that already holds the expected number of
rows is left alone; one that doesn't is dropped and reloaded.
"""

import csv
import io
import json
import os
import re
import time
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg
from botocore.exceptions import ClientError
from pymongo import MongoClient

DATA = Path(os.environ.get("DATA_DIR", "/data/source"))
OUTPUT = Path(os.environ.get("OUTPUT_DIR", "/output"))

WDI_ZIP = DATA / "WDI_CSV.zip"
WDI_URL = "https://databank.worldbank.org/data/download/WDI_CSV.zip"
OWID_CSV = DATA / "owid-co2-data.csv"
OWID_URL = "https://raw.githubusercontent.com/owid/co2-data/master/owid-co2-data.csv"
RC_JSON = DATA / "restcountries_v5.json"
RC_URL = "https://api.restcountries.com/countries/v5"
# Heavy branches we never use (translations in ~25 languages, flag palettes,
# leader photos). Dropping them at request time keeps each page small.
RC_OMIT = "names.translations,flag,leaders,assets,descriptions"

PG_INSTANCE = "devecon-db"
PG_DB = "devecon"
PG_MASTER = ("postgresuser", "postgrespw")

DOC_CLUSTER = "countries-docdb"
DOC_MASTER = ("docdbuser", "docdbpassword")
DOC_DB, DOC_COLLECTION = "restcountries", "countries"


def log(msg):
    print(f"[sources] {msg}", flush=True)


# ---------------------------------------------------------------- downloads

def download(url, dest, headers=None):
    log(f"downloading {url}")
    req = urllib.request.Request(url, headers={"User-Agent": "ds4300-project", **(headers or {})})
    with urllib.request.urlopen(req, timeout=300) as resp, open(dest, "wb") as out:
        out.write(resp.read())


def fetch_restcountries():
    """Page through /countries/v5 (100 per page on the free plan): 3 requests in total."""
    key = os.environ.get("RESTCOUNTRIES_API_KEY", "").strip()
    if not key:
        raise SystemExit(f"{RC_JSON} is missing and RESTCOUNTRIES_API_KEY is not set (see README).")
    objects, offset = [], 0
    while True:
        url = f"{RC_URL}?limit=100&offset={offset}&response_fields_omit={RC_OMIT}"
        log(f"GET {url}")
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {key}", "User-Agent": "ds4300-project"})
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.load(resp)["data"]
        objects.extend(data["objects"])
        if not data["meta"].get("more"):
            break
        offset += 100
        time.sleep(1)
    RC_JSON.write_text(json.dumps(objects, ensure_ascii=False))
    log(f"saved {len(objects)} countries to {RC_JSON}")


def ensure_files():
    DATA.mkdir(parents=True, exist_ok=True)
    if not WDI_ZIP.exists():
        download(WDI_URL, WDI_ZIP)
    if not OWID_CSV.exists():
        download(OWID_URL, OWID_CSV)
    if not RC_JSON.exists():
        fetch_restcountries()


# ---------------------------------------------------------------- RDS Postgres

def ensure_rds():
    rds = boto3.client("rds")
    try:
        rds.create_db_instance(
            DBInstanceIdentifier=PG_INSTANCE, Engine="postgres", DBInstanceClass="db.t3.micro",
            AllocatedStorage=20, DBName=PG_DB, MasterUsername=PG_MASTER[0], MasterUserPassword=PG_MASTER[1],
        )
        log(f"creating RDS instance {PG_INSTANCE}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBInstanceAlreadyExists", "DBInstanceAlreadyExistsFault"):
            raise
        log(f"RDS instance {PG_INSTANCE} exists")
    while True:
        db = rds.describe_db_instances(DBInstanceIdentifier=PG_INSTANCE)["DBInstances"][0]
        if db["DBInstanceStatus"] == "available":
            return db["Endpoint"]
        time.sleep(2)


def pg_connect(endpoint):
    deadline = time.monotonic() + 180
    while True:
        try:
            return psycopg.connect(host=endpoint["Address"], port=endpoint["Port"], dbname=PG_DB,
                                   user=PG_MASTER[0], password=PG_MASTER[1], autocommit=True)
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def snake(name):
    """'Country Code' -> country_code, '2-alpha code' -> alpha_2_code. Year headers stay as '1960'."""
    s = re.sub(r"[^0-9a-zA-Z]+", "_", name.strip()).strip("_").lower()
    return "alpha_2_code" if s == "2_alpha_code" else s


def load_csv(conn, table, header, rows, col_types, expected=None):
    """(Re)create `table` from a csv reader unless it already holds `expected` rows."""
    if expected is not None:
        exists = conn.execute("SELECT to_regclass(%s)", (table,)).fetchone()[0]
        if exists and conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == expected:
            log(f"{table}: already loaded ({expected} rows)")
            return expected
    cols = [snake(h) for h in header]
    ddl = ", ".join(f'"{c}" {col_types(c)}' for c in cols)
    conn.execute(f"DROP TABLE IF EXISTS {table}")
    conn.execute(f"CREATE TABLE {table} ({ddl})")
    n = 0
    with conn.cursor().copy(f"COPY {table} FROM STDIN") as cp:
        for row in rows:
            # Empty CSV cells become SQL NULLs; everything else is loaded as-is.
            cp.write_row([v if v != "" else None for v in row])
            n += 1
    log(f"{table}: loaded {n} rows")
    return n


def count_csv_rows(open_fn):
    with open_fn() as f:
        return sum(1 for _ in csv.reader(f)) - 1


def load_postgres(endpoint):
    conn = pg_connect(endpoint)
    counts = {}

    def wdi_open(name):
        return lambda: io.TextIOWrapper(zipfile.ZipFile(WDI_ZIP).open(name), encoding="utf-8-sig", newline="")

    # WDI indicators: wide format, one numeric column per year (1960..2025).
    for table, member, typer in [
        ("wdi_data", "WDICSV.csv", lambda c: "DOUBLE PRECISION" if c.isdigit() else "TEXT"),
        ("wdi_country", "WDICountry.csv", lambda c: "TEXT"),
    ]:
        opener = wdi_open(member)
        expected = count_csv_rows(opener)
        with opener() as f:
            r = csv.reader(f)
            counts[table] = load_csv(conn, table, next(r), r, typer, expected)

    # OWID CO2: already snake_case; country/iso_code are text, year an int, the rest numeric.
    opener = lambda: open(OWID_CSV, encoding="utf-8", newline="")  # noqa: E731
    expected = count_csv_rows(opener)
    with opener() as f:
        r = csv.reader(f)
        counts["owid_co2"] = load_csv(
            conn, "owid_co2", next(r), r,
            lambda c: "TEXT" if c in ("country", "iso_code") else "INTEGER" if c == "year" else "DOUBLE PRECISION",
            expected,
        )

    # Read-only login for the extract job (least privilege, as in the class lab).
    conn.execute("""
        DO $$ BEGIN
          IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'etluser') THEN
            CREATE USER etluser WITH PASSWORD 'etlpassword';
          END IF;
        END $$;""")
    conn.execute(f"GRANT CONNECT ON DATABASE {PG_DB} TO etluser")
    conn.execute("GRANT USAGE ON SCHEMA public TO etluser")
    conn.execute("GRANT SELECT ON ALL TABLES IN SCHEMA public TO etluser")
    conn.close()
    return counts


# ---------------------------------------------------------------- DocumentDB

def ensure_docdb():
    docdb = boto3.client("docdb")
    try:
        docdb.create_db_cluster(DBClusterIdentifier=DOC_CLUSTER, Engine="docdb",
                                MasterUsername=DOC_MASTER[0], MasterUserPassword=DOC_MASTER[1])
        log(f"creating DocumentDB cluster {DOC_CLUSTER}")
    except ClientError as e:
        if "AlreadyExists" not in e.response["Error"]["Code"]:
            raise
        log(f"DocumentDB cluster {DOC_CLUSTER} exists")
    while True:
        c = docdb.describe_db_clusters(DBClusterIdentifier=DOC_CLUSTER)["DBClusters"][0]
        if c["Status"] == "available":
            return c["Endpoint"], c["Port"]
        time.sleep(2)


def load_docdb(host, port):
    countries = json.loads(RC_JSON.read_text())
    client = MongoClient(host=host, port=port, username=DOC_MASTER[0], password=DOC_MASTER[1],
                         serverSelectionTimeoutMS=60000)
    coll = client[DOC_DB][DOC_COLLECTION]
    if coll.count_documents({}) == len(countries):
        log(f"{DOC_DB}.{DOC_COLLECTION}: already loaded ({len(countries)} documents)")
    else:
        coll.drop()
        # The API's own uuid becomes _id, so a document can never be inserted twice.
        coll.insert_many([{"_id": c["uuid"], **c} for c in countries])
        log(f"{DOC_DB}.{DOC_COLLECTION}: loaded {len(countries)} documents")
    n = coll.count_documents({})
    client.close()
    return n


def main():
    ensure_files()
    endpoint = ensure_rds()
    log(f"RDS available at {endpoint['Address']}:{endpoint['Port']}")
    counts = load_postgres(endpoint)
    host, port = ensure_docdb()
    log(f"DocumentDB available at {host}:{port}")
    counts["restcountries"] = load_docdb(host, port)

    OUTPUT.mkdir(parents=True, exist_ok=True)
    baseline = {
        "recorded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "counts": {
            "wdi_data": {"system": f"RDS Postgres {PG_INSTANCE}/{PG_DB}", "object": "wdi_data", "rows": counts["wdi_data"]},
            "wdi_country": {"system": f"RDS Postgres {PG_INSTANCE}/{PG_DB}", "object": "wdi_country", "rows": counts["wdi_country"]},
            "owid_co2": {"system": f"RDS Postgres {PG_INSTANCE}/{PG_DB}", "object": "owid_co2", "rows": counts["owid_co2"]},
            "restcountries": {"system": f"DocumentDB {DOC_CLUSTER}", "object": f"{DOC_DB}.{DOC_COLLECTION}", "documents": counts["restcountries"]},
        },
    }
    (OUTPUT / "baseline_counts.json").write_text(json.dumps(baseline, indent=2))
    log(f"baseline counts: { {k: v.get('rows', v.get('documents')) for k, v in baseline['counts'].items()} }")
    log("done")


if __name__ == "__main__":
    main()
