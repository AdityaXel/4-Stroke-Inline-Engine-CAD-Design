# FMCG Medallion — Atlon × SportsBar

Post-merger data platform. SportsBar's raw CSV dumps land in S3, get cleansed
through Bronze → Silver → Gold, and are merged into Atlon's existing monthly-grain
gold model behind a denormalized BI view.

## Layout

```
notebooks/
  00_setup/       Module 1 — config, catalog, date dim, S3 wiring
  01_dimensions/  Module 2 — customers, products, gross_price
  02_facts/       Module 3 — full backfill + daily incremental
  03_serving/     Module 4 — gold reporting view
infra/aws/        IAM policy + trust policy templates
```

## Storage modes

`STORAGE_MODE` in `notebooks/00_setup/00_config.py`:

| Mode       | Root path                     | Works on                     |
|------------|-------------------------------|------------------------------|
| `volume`   | `/Volumes/fmcg/bronze/raw`    | Free Edition, any workspace  |
| `s3`       | `s3://fmcg-sportsbar-datalake`| Workspaces with metastore admin |

Both expose the same `landing/ processed/ archive/ quarantine/` zone layout, so the
`dbutils.fs.mv` file-promotion logic in Module 3 is unchanged between them.

## Run order (Module 1)

1. `00_setup/01_catalog_setup`
2. `00_setup/03_external_location`  *(s3 mode only)*
3. `00_setup/02_dim_date`

## Key modelling decision

Atlon's gold fact is aggregated to **month**. SportsBar arrives as **daily** order
events. `dim_date.month_start_date` is the conformed join key; Module 3 rolls daily
quantities up to it before the `MERGE INTO`.
