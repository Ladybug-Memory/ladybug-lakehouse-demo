# Lakehouse → Ladybug graph demo

A Databricks notebook that takes Delta tables in Unity Catalog and queries them
as a graph through the Ladybug ADBC gateway, then shows two advanced patterns:

1. **Basic** — `ATTACH` the lakehouse and run Cypher with pushdown SQL to the warehouse.
2. **Mapping** — when table/column names don't match your graph model, declare node and
   relationship tables explicitly and load them with `COPY`.
3. **Columnar copy** — bulk-load into Ladybug's own columnar tables (`COPY … FROM
   'hf://…parquet'`) and compare traversal latency against the attached warehouse path.

```
notebook --HTTPS--> gateway (Databricks App) --> engine (ladybug-adbc-rs) --> warehouse
                                                      |
                                                      +--> native columnar tables (COPY)
```

## Files

| File | Purpose |
|---|---|
| `lakehouse_graph_demo.py` | Databricks notebook source (import as-is) |
| `README.md` | This file |

## Prerequisites

* The `ladybug-databricks` app (gateway + engine) deployed and reachable, with
  `DB_CATALOG` / `DB_SCHEMA` / `DB_TABLES` set to
  `demo_user,demo_city,demo_follows,demo_lives_in` (the defaults).
* A SQL warehouse the app can use (`GET /v1/databricks/status` → `configured: true`),
  or run the notebook in a workspace so the OBO token is forwarded.
* Engine `0.22.1+` (the official `adbc` extension already carries the warehouse patch).
* Egress from the engine to `extension.ladybugdb.com` (`INSTALL adbc`, `INSTALL httpfs`) and
  to `huggingface.co` (the `hf://` columnar-load section).

## Run it

1. **Import**: Workspace → *Import* → upload `lakehouse_graph_demo.py`. Databricks
   recognizes the `# Databricks notebook source` header and opens it as a notebook.
2. **Attach a cluster** that can create the catalog/schema (or point the `catalog` widget
   at an existing catalog you can write to).
3. Set the `app_url` widget to the Databricks App URL, e.g.
   `https://ladybug-gateway-<workspace-id>.<region>.databricksapps.com`.
4. *Run all*. The notebook is idempotent: `INSERT OVERWRITE` for Delta and
   `DROP TABLE IF EXISTS` before each native graph table.

### Local mode

Against a local stack (`docker compose up -d --build` in `ladybug-databricks`), keep
`app_url = http://localhost:8000` and no auth headers are sent. The Spark cells still need a
Databricks cluster; the engine cells (section 3 / `hf://` COPY) run fine on their own.

## Troubleshooting

* `401/403` from the App: the caller needs *Can Use* on the app, and the identity must be
  able to mint an OAuth token (a bare PAT may be rejected by App ingress — run from a
  workspace with OAuth enabled, or use a service principal).
* `configured: false` on `/v1/databricks/status`: the app has no warehouse credentials and
  no OBO header arrived; set `DATABRICKS_*` on the App or run from a workspace.
* `Table X does not exist in catalog` on the mapped section: the `ATTACH` list is the App's
  `DB_TABLES`; apply the DDL to tables that are actually attached.
* `endpoint 0 returned inconsistent schema`: querying a native table that has zero rows;
  load data first.

## Things this notebook deliberately avoids

* **No `UNWIND … CREATE` / `MERGE` writes.** The FlightSQL engine executes each statement
  twice — once to infer the result schema, once for effect — so DML double-applies (the
  second insert hits the primary-key constraint). `COPY` and `CREATE NODE TABLE … AS <query>`
  are the supported write paths.
* **No hard-coded PAT.** Inside a workspace the notebook's ambient credentials are sent as
  `Authorization: Bearer …` **and** `x-forwarded-access-token`, so the gateway queries the
  warehouse under the calling user's identity. The token never appears in Cypher or logs.
* **No reliance on the engine's preloaded demo graph names.** Mapped tables use
  `Graph*` / `Fast*` because Ladybug table names are case-insensitive and the demo graph
  already owns `User` / `City` / `Follows` / `LivesIn`.
