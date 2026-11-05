# Databricks notebook source
# MAGIC %md
# MAGIC # Lakehouse → Ladybug graph: end-to-end demo
# MAGIC
# MAGIC This notebook shows three things, in order:
# MAGIC
# MAGIC 1. **Basic** — create Delta tables in Unity Catalog and query them through the
# MAGIC    Ladybug gateway/engine (`ATTACH` → pushdown SQL over the warehouse).
# MAGIC 2. **Mapping** — when the warehouse tables/columns don't match your graph model,
# MAGIC    declare node/relationship tables explicitly and load them with `COPY`.
# MAGIC 3. **Columnar copy** — bulk-load data into Ladybug's own columnar tables
# MAGIC    (from `hf://` parquet) for faster repeated traversals, and compare timings.
# MAGIC
# MAGIC **Architecture:** notebook --HTTPS--> gateway (Databricks App) --> engine
# MAGIC (`ladybug-adbc-rs`) --> warehouse (`databricks://` via the official `adbc`
# MAGIC extension).
# MAGIC
# MAGIC > **Important — FlightSQL executes statements twice** (once to infer the
# MAGIC > result schema, once for effect). Plain DML such as
# MAGIC > `UNWIND … CREATE` / `MERGE` therefore double-inserts and is not usable.
# MAGIC > Use `COPY` (bulk load) and `CREATE NODE TABLE … AS <query>` (CTAS) instead.
# MAGIC > This notebook only uses those two write paths.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configure
# MAGIC
# MAGIC * `catalog` / `schema` must match the app's `DB_CATALOG` / `DB_SCHEMA` env, because the
# MAGIC   gateway issues the `ATTACH` (alias `dbx`) for you.
# MAGIC * `app_url` is the Databricks App URL. Use `http://localhost:8000` when running
# MAGIC   against a local `docker compose up` stack (the Spark cells still need a workspace).
# MAGIC * Auth: inside a workspace the notebook's ambient credentials are sent as the
# MAGIC   OAuth bearer **and** as `x-forwarded-access-token`, so the engine queries the
# MAGIC   warehouse under the *calling user's* identity (OBO).

# COMMAND ----------

# MAGIC %pip install --quiet databricks-sdk requests pandas

# COMMAND ----------

import json
import time

import pandas as pd
import requests

dbutils.widgets.text("catalog", "ladybug_demo", "Unity Catalog catalog")
dbutils.widgets.text("schema", "default", "Schema")
dbutils.widgets.text("app_url", "http://localhost:8000", "Ladybug gateway URL")
dbutils.widgets.dropdown("cleanup", "true", ["true", "false"], "Drop native graph tables at the end?")

CATALOG = dbutils.widgets.get("catalog").strip().strip("`")
SCHEMA = dbutils.widgets.get("schema").strip().strip("`")
APP_URL = dbutils.widgets.get("app_url").strip().rstrip("/")
CLEANUP = dbutils.widgets.get("cleanup") == "true"

# Engine-side alias used by the gateway's ATTACH (databricks_adbc.DB_ALIAS default).
ALIAS = "dbx"


def _app_headers() -> dict:
    """OAuth headers for the App (empty for a local docker-compose gateway)."""
    if APP_URL.startswith(("http://localhost", "http://127.0.0.1")):
        return {}
    from databricks.sdk import WorkspaceClient

    headers = dict(WorkspaceClient().config.authenticate())
    bearer = headers.get("Authorization") or headers.get("authorization")
    if bearer:
        # OBO passthrough: the gateway uses this identity for warehouse + UC calls.
        headers["x-forwarded-access-token"] = bearer.split(" ", 1)[1]
    return headers


HEADERS = _app_headers()
SESSION = requests.Session()


def engine(cypher: str, source: str = "local", fmt: str = "json", catalog: str | None = None):
    """Run one Cypher statement on the engine and return a DataFrame.

    source="local"        -> engine only (DDL, COPY, native tables)
    source="databricks"   -> ATTACH the lakehouse, then run Cypher over <alias>.<table>
    source="databricks-sql" -> raw Spark SQL on the warehouse (no Ladybug involved)
    """
    payload = {"cypher": cypher, "format": fmt, "source": source}
    if catalog:
        payload["catalog"] = catalog
    r = SESSION.post(f"{APP_URL}/v1/query", json=payload, headers=HEADERS, timeout=600)
    if r.status_code != 200:
        raise RuntimeError(f"{source} query failed [{r.status_code}]: {r.text[:800]}")
    body = r.json()
    return pd.DataFrame(body["rows"], columns=[c["name"] for c in body["schema"]])


def gateway(path: str):
    r = SESSION.get(f"{APP_URL}{path}", headers=HEADERS, timeout=120)
    r.raise_for_status()
    return r.json()


def timed(cypher: str, source: str, runs: int = 5) -> float:
    """Median wall-clock ms over `runs` calls (one warm-up call excluded)."""
    engine(cypher, source=source)  # warm plan cache
    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        engine(cypher, source=source)
        samples.append((time.perf_counter() - t0) * 1000)
    samples.sort()
    return samples[len(samples) // 2]


print("gateway:", APP_URL, "| catalog:", CATALOG, "| schema:", SCHEMA)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Basic — create lakehouse tables, query via the engine
# MAGIC
# MAGIC The four tables use the names/columns the gateway's default `DB_TABLES` expects
# MAGIC (`demo_user,demo_city,demo_follows,demo_lives_in`). Writes are idempotent, so the
# MAGIC notebook can be re-run.

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")

DDL = f"""
CREATE TABLE IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.demo_user (id LONG, name STRING, age LONG) USING DELTA;
INSERT OVERWRITE `{CATALOG}`.`{SCHEMA}`.demo_user VALUES
  (1,'Alice',30),(2,'Bob',25),(3,'Carol',35),(4,'Dave',28),(5,'Eve',22);

CREATE TABLE IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.demo_city (id LONG, name STRING, population LONG) USING DELTA;
INSERT OVERWRITE `{CATALOG}`.`{SCHEMA}`.demo_city VALUES
  (1,'San Francisco',874961),(2,'New York',8336817),(3,'Chicago',2693976);

CREATE TABLE IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.demo_follows (src LONG, dst LONG, since LONG) USING DELTA;
INSERT OVERWRITE `{CATALOG}`.`{SCHEMA}`.demo_follows VALUES
  (1,2,2020),(1,3,2021),(2,4,2022),(3,5,2023),(4,1,2021),(5,2,2024);

CREATE TABLE IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.demo_lives_in (user_id LONG, city_id LONG) USING DELTA;
INSERT OVERWRITE `{CATALOG}`.`{SCHEMA}`.demo_lives_in VALUES
  (1,1),(2,2),(3,1),(4,3),(5,2);
"""

for stmt in [s.strip() for s in DDL.split(";") if s.strip()]:
    spark.sql(stmt)

display(spark.sql(f"SELECT * FROM `{CATALOG}`.`{SCHEMA}`.demo_user ORDER BY id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1a. Check the gateway can reach the warehouse
# MAGIC `configured: false` means the app has no warehouse credentials — set
# MAGIC `DATABRICKS_*` on the App (or call from a workspace so OBO is forwarded).

# COMMAND ----------

status = gateway("/v1/databricks/status")
print("configured:", status["configured"], "| mode:", status["mode"], "| catalog:", status["catalog"])
print("url:", status["url"], "| auth:", status["auth"]["configured"])
if status["catalog"] != CATALOG:
    print(
        f"WARNING: app DB_CATALOG={status['catalog']!r} but notebook catalog={CATALOG!r}; "
        "the ATTACH alias will point at the wrong catalog."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1b. Cypher over the attached warehouse tables
# MAGIC `ATTACH '<databricks://…>' AS dbx (dbtype adbc, driver='databricks', tables=…, schema=…, catalog=…)`
# MAGIC exposes **every** warehouse table as a node table named `dbx.<table>`. Edge tables keep
# MAGIC their `src`/`dst` columns, so traversals are written as explicit joins.

# COMMAND ----------

display(engine(
    f"MATCH (u:{ALIAS}.demo_user) RETURN u.id, u.name, u.age ORDER BY u.id",
    source="databricks",
))

display(engine(
    f"""MATCH (a:{ALIAS}.demo_user), (f:{ALIAS}.demo_follows), (b:{ALIAS}.demo_user)
        WHERE a.id = f.src AND f.dst = b.id
        RETURN a.name AS follower, b.name AS followed, f.since
        ORDER BY f.since""",
    source="databricks",
))

display(engine(
    f"""MATCH (u:{ALIAS}.demo_user), (l:{ALIAS}.demo_lives_in), (c:{ALIAS}.demo_city)
        WHERE u.id = l.user_id AND l.city_id = c.id
        RETURN u.name AS person, c.name AS city, c.population
        ORDER BY c.population DESC""",
    source="databricks",
))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1c. Raw Spark SQL through the same gateway
# MAGIC `source=databricks-sql` runs the statement on the warehouse without involving Ladybug
# MAGIC (no extension, no ATTACH). Useful for shaping/verifying the source tables.

# COMMAND ----------

display(engine(
    f"SELECT name, age FROM `{CATALOG}`.`{SCHEMA}`.demo_user ORDER BY age DESC",
    source="databricks-sql",
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Advanced — map tables/columns onto node & relationship tables
# MAGIC
# MAGIC `ATTACH` is 1:1: table name → label, column names unchanged. When that is *not* your
# MAGIC model, declare the graph explicitly:
# MAGIC
# MAGIC | Warehouse | Graph |
# MAGIC |---|---|
# MAGIC | `demo_user(id, name, age)` | node `GraphUser(id, display_name, age)` |
# MAGIC | `demo_city(id, name, population)` | node `GraphCity(id, city_name, population)` |
# MAGIC | `demo_follows(src, dst, since)` | relationship `GraphFollows(FROM GraphUser TO GraphUser, since)` |
# MAGIC | `demo_lives_in(user_id, city_id)` | relationship `GraphLivesIn(FROM GraphUser TO GraphCity)` |
# MAGIC
# MAGIC Two load mechanisms are used, both safe under the double-execution caveat:
# MAGIC * `CREATE NODE TABLE … AS <query>` (CTAS) for nodes — first column becomes the PK.
# MAGIC * `CREATE REL TABLE …` + `COPY … FROM (<query>)` for relationships.
# MAGIC
# MAGIC To map tables that are **not** in the app's `DB_TABLES`, add them to the App env and
# MAGIC restart it (or issue your own `ATTACH`); the DDL below is the same either way.

# COMMAND ----------

# Relationships first: drops respect dependencies.
for rel in ("GraphFollows", "GraphLivesIn"):
    engine(f"DROP TABLE IF EXISTS {rel}")
for node in ("GraphUser", "GraphCity"):
    engine(f"DROP TABLE IF EXISTS {node}")

display(engine(
    f"""CREATE NODE TABLE GraphUser AS
        MATCH (u:{ALIAS}.demo_user)
        RETURN u.id AS id, u.name AS display_name, u.age""",
    source="databricks",
))

display(engine(
    f"""CREATE NODE TABLE GraphCity AS
        MATCH (c:{ALIAS}.demo_city)
        RETURN c.id AS id, c.name AS city_name, c.population""",
    source="databricks",
))

display(engine(
    "CREATE REL TABLE GraphFollows (FROM GraphUser TO GraphUser, since INT64)"
))

display(engine(
    f"""COPY GraphFollows FROM (
          MATCH (a:{ALIAS}.demo_user), (f:{ALIAS}.demo_follows), (b:{ALIAS}.demo_user)
          WHERE a.id = f.src AND f.dst = b.id
          RETURN a.id, b.id, f.since
        )""",
    source="databricks",
))

display(engine(
    "CREATE REL TABLE GraphLivesIn (FROM GraphUser TO GraphCity)"
))

display(engine(
    f"""COPY GraphLivesIn FROM (
          MATCH (u:{ALIAS}.demo_user), (l:{ALIAS}.demo_lives_in), (c:{ALIAS}.demo_city)
          WHERE u.id = l.user_id AND l.city_id = c.id
          RETURN u.id, c.id
        )""",
    source="databricks",
))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2a. Traverse the mapped graph
# MAGIC Relationships are now first-class edges, so two-hop patterns are natural and readable.

# COMMAND ----------

display(engine(
    """MATCH (a:GraphUser)-[f:GraphFollows]->(b:GraphUser)
       RETURN a.display_name AS follower, b.display_name AS followed, f.since
       ORDER BY f.since"""
))

display(engine(
    """MATCH (a:GraphUser)-[:GraphFollows]->(b:GraphUser)-[:GraphLivesIn]->(c:GraphCity)
       RETURN a.display_name AS start, b.display_name AS via, c.city_name AS city
       ORDER BY start, via"""
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Advanced — copy into a Ladybug columnar table (higher performance)
# MAGIC
# MAGIC Attached tables are re-fetched from the warehouse on every query (good for fresh data,
# MAGIC but you pay network + warehouse latency each time). Native Ladybug tables store
# MAGIC **columnar** pages inside the engine, so repeated traversals avoid the warehouse.
# MAGIC
# MAGIC Bulk load uses `COPY … FROM <source>`. The engine can read local paths and, with the
# MAGIC `httpfs` extension, remote URLs — including Hugging Face `hf://`. The published demo
# MAGIC dataset works as-is:
# MAGIC
# MAGIC ```
# MAGIC hf://datasets/ladybugdb/demo-db/main/demo-db/parquet/{user,city,follows,lives-in}.parquet
# MAGIC ```
# MAGIC
# MAGIC > `COPY` from a file needs matching column names/order. For a persistent,
# MAGIC > parquet-backed layout use `CREATE NODE TABLE … WITH (storage='<dir>',
# MAGIC > format='icebug-disk')`; that form opens an **existing** `nodes_<table>.parquet`
# MAGIC > store (how the published `icebug-disk` dataset is packaged), so it is for prebuilt
# MAGIC > data rather than new writes — and the dataset's `user`/`city` tables collide with the
# MAGIC > demo graph, so run the engine with `--no-demo` for that variant.

# COMMAND ----------

engine("INSTALL httpfs")
engine("LOAD httpfs")

HF = "hf://datasets/ladybugdb/demo-db/main/demo-db/parquet"

for rel in ("FastFollows", "FastLivesIn"):
    engine(f"DROP TABLE IF EXISTS {rel}")
for node in ("FastUser", "FastCity"):
    engine(f"DROP TABLE IF EXISTS {node}")

engine("CREATE NODE TABLE FastUser (name STRING, age INT64, PRIMARY KEY(name))")
engine(f"COPY FastUser FROM '{HF}/user.parquet'")

engine("CREATE NODE TABLE FastCity (name STRING, population INT64, PRIMARY KEY(name))")
engine(f"COPY FastCity FROM '{HF}/city.parquet'")

engine("CREATE REL TABLE FastFollows (FROM FastUser TO FastUser, since INT64)")
engine(f"COPY FastFollows FROM '{HF}/follows.parquet'")

engine("CREATE REL TABLE FastLivesIn (FROM FastUser TO FastCity)")
engine(f"COPY FastLivesIn FROM '{HF}/lives-in.parquet'")

display(engine(
    """MATCH (a:FastUser)-[f:FastFollows]->(b:FastUser)
       RETURN a.name AS follower, b.name AS followed, f.since ORDER BY f.since"""
))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3a. Attached vs columnar: same traversal, different cost
# MAGIC Both queries count the same 6 edges. The attached variant round-trips to the warehouse;
# MAGIC the native variant reads local columnar pages. Timings are wall-clock from the notebook
# MAGIC (gateway + engine included), so treat them as a shape, not a benchmark.

# COMMAND ----------

attached = (
    f"""MATCH (a:{ALIAS}.demo_user), (f:{ALIAS}.demo_follows), (b:{ALIAS}.demo_user)
        WHERE a.id = f.src AND f.dst = b.id
        RETURN count(*) AS edges"""
)
native = "MATCH (a:FastUser)-[:FastFollows]->(b:FastUser) RETURN count(*) AS edges"

print("attached edges:", engine(attached, source="databricks")["edges"].iloc[0])
print("native   edges:", engine(native)["edges"].iloc[0])

attached_ms = timed(attached, source="databricks")
native_ms = timed(native, source="local")
print(f"attached (warehouse pushdown): {attached_ms:8.1f} ms")
print(f"native   (columnar in-engine): {native_ms:8.1f} ms")
print(f"speedup: {attached_ms / native_ms:.1f}x  (small dataset — flat latency dominates)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Teardown
# MAGIC Drops the native tables created above. The lakehouse Delta tables are left in place
# MAGIC (they are the source of truth); drop them by hand if you want a clean slate.

# COMMAND ----------

if CLEANUP:
    for rel in ("GraphFollows", "GraphLivesIn", "FastFollows", "FastLivesIn"):
        engine(f"DROP TABLE IF EXISTS {rel}")
    for node in ("GraphUser", "GraphCity", "FastUser", "FastCity"):
        engine(f"DROP TABLE IF EXISTS {node}")
    print("native graph tables dropped")
else:
    print("cleanup skipped")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Notes & troubleshooting
# MAGIC
# MAGIC * **Double execution:** the FlightSQL engine runs each statement once for schema and
# MAGIC   once for effect. `COPY`/CTAS/DDL are fine; `UNWIND … CREATE`, `MERGE`, `SET`, `DELETE`
# MAGIC   are not (they apply twice). Use `COPY` for bulk writes.
# MAGIC * **Empty-table schema bug:** querying a native table that has 0 rows can surface
# MAGIC   `endpoint 0 returned inconsistent schema`. Load something first, or ignore the query.
# MAGIC * **Name collisions:** Ladybug names are case-insensitive and one engine hosts one
# MAGIC   database. The engine preloads `User`/`City`/`Follows`/`LivesIn` for the local demo, so
# MAGIC   mapped tables here use `Graph*`/`Fast*` names. Run the engine with `--no-demo` to free
# MAGIC   those names.
# MAGIC * **Egress:** `INSTALL adbc` (gateway ATTACH) and `INSTALL httpfs` (`hf://`) pull from
# MAGIC   `extension.ladybugdb.com`; `hf://` then reads `huggingface.co`.
# MAGIC * **Wrong catalog/schema:** `ATTACH` uses the App's `DB_CATALOG`/`DB_SCHEMA`/`DB_TABLES`
# MAGIC   env. Keep the widgets in sync, or update the App env and restart it.
