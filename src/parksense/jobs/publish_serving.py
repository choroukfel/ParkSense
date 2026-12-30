"""Gold (Delta) -> base PostgreSQL de service, lue par Superset et Grafana.

    python -m parksense.jobs.publish_serving [table ...]

Chaque table est chargée à côté puis basculée dans une seule transaction : le tableau de bord ne voit jamais une table
vide ou à moitié remplie, même si le job tombe.
"""
import os
import sys
from pathlib import Path

import psycopg2
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import SERVING_DSN, table
from parksense.indicators import boundary, reconcile_cube
from parksense.jobs.gold_indicators import history_step

DDL = Path(os.getenv("SERVING_SQL", "/app/infra/postgres/serving/gold.sql"))
FINES_DAYS = 30


def gold(spark, name):
    return sp.read(spark, table("gold", name))


def silver(spark, name):
    return sp.read(spark, table("silver", name))


def occupancy_hour(spark) -> DataFrame:
    # Mêmes lignes que `reconcile` : la source en direct se choisit sur Silver, pas sur le cube
    return reconcile_cube(gold(spark, "occupation"), boundary(silver(spark, "sensors"))[1], history_step())


SOURCES = {
    "gold.zone": lambda s: silver(s, "dim_zone").select("zone_id", "street", "area", "lat", "lon", "bay_count"),
    "gold.calendar": lambda s: silver(s, "dim_calendar").select("date", "is_holiday", "holiday_name"),
    "gold.occupancy_hour": occupancy_hour,
    "gold.occupancy_restriction": lambda s: gold(s, "occupancy_restriction"),
    "gold.saturation_day": lambda s: gold(s, "saturation_day"),
    "gold.street_day": lambda s: gold(s, "street_day"),
    "gold.fines_zone_hour": lambda s: gold(s, "fines_zone_hour"),
    "gold.quality_run": lambda s: silver(s, "quality_runs").select("dataset", "batch", "run_at", "total", "valid", "rejected", "gate_passed"),
    "restricted.fines": lambda s: silver(s, "fines").filter(F.col("issued_at") >= F.date_sub(F.current_date(), FINES_DAYS)).select(
        "fine_id", "plate_hash", "officer_hash", "kerbside_id", "zone_id", "street", "issued_at", "offence", "amount_aud"),
    "gold.forecast": lambda s: gold(s, "forecast"),
    "gold.model_run": lambda s: gold(s, "model_run"),
}
GROUPS = {"indicateurs": [n for n in SOURCES if n not in ("gold.forecast", "gold.model_run")],
          "previsions": ["gold.forecast", "gold.model_run"]}


def publish(conn, df: DataFrame, target: str) -> int:
    staging, columns = f"{target}__chargement", ", ".join(df.columns)
    d = SERVING_DSN
    (df.write.format("jdbc").mode("overwrite")
     .options(url=f"jdbc:postgresql://{d['host']}/{d['dbname']}", dbtable=staging, user=d["user"], password=d["password"],
              driver="org.postgresql.Driver", batchsize=10_000, numPartitions=4).save())
    with conn, conn.cursor() as c:               # une transaction : tout ou rien
        c.execute(f"DELETE FROM {target}")
        c.execute(f"INSERT INTO {target} ({columns}) SELECT {columns} FROM {staging}")
        n = c.rowcount
        c.execute(f"DROP TABLE {staging}")
        c.execute("INSERT INTO gold.publication VALUES (%s, now(), %s) ON CONFLICT (name) DO UPDATE "
                  "SET published_at = excluded.published_at, row_count = excluded.row_count", (target, n))
    return n


def main(spark: SparkSession, names: list[str]) -> None:
    conn = psycopg2.connect(**SERVING_DSN)
    with conn, conn.cursor() as c:
        c.execute(DDL.read_text(encoding="utf-8"))
    for name in names:
        print(f"  {name:28s} {publish(conn, SOURCES[name](spark), name):>9,} lignes", flush=True)
    conn.autocommit = True
    with conn.cursor() as c:                     # espace des anciennes lignes et statistiques du planificateur
        for name in names:
            c.execute(f"VACUUM ANALYZE {name}")
    conn.close()


if __name__ == "__main__":
    wanted = [n for a in (sys.argv[1:] or list(GROUPS)) for n in GROUPS.get(a, [a])]
    session = sp.get_spark("publish-serving")
    try:
        main(session, wanted)
    finally:
        session.stop()
