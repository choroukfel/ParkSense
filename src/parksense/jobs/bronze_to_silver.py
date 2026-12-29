"""Bronze -> contrôles Great Expectations -> Silver, avec quarantaine des lignes rejetées.

Incrémental et idempotent : chaque table Bronze est lue comme un flux Delta avec checkpoint, et chaque lot est écrit
avec un numéro de transaction. Relancer le job après une panne ne perd ni ne duplique rien.

    python -m parksense.jobs.bronze_to_silver [references|sensors|fines ...]

Un lot refusé bloque les suivants : on ne laisse pas une source cassée alimenter Silver. Après avoir lu le rapport,
QUALITY_GATE=warn accepte le lot : ses lignes valides passent, les autres vont en quarantaine.
"""
import os
import sys
import time
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from parksense import quality as q
from parksense import silver as s
from parksense import spark as sp
from parksense.config import pii_salt, table
from parksense.restrictions import hourly_grid

# Clé naturelle et types de chaque fichier de référence
REFERENCE_SCHEMAS = {
    "bays": ("dim_bay", ["kerbside_id"], "kerbside_id INT, lat DOUBLE, lon DOUBLE, zone_id INT, street STRING"),
    "zones": ("dim_zone", ["zone_id"], "zone_id INT, street STRING, street_from STRING, street_to STRING, area STRING, "
                                       "lat DOUBLE, lon DOUBLE, bay_count INT, km_to_cbd DOUBLE"),
    "restrictions": ("dim_restriction", ["zone_id", "days", "start", "finish", "code"],
                     "zone_id INT, days STRING, start STRING, finish STRING, code STRING, restriction_type STRING, "
                     "max_stay_minutes INT, tariff_aud_h DOUBLE"),
    "calendar": ("dim_calendar", ["date"], "date DATE, is_holiday INT, holiday_name STRING, event STRING"),
    "weather": ("dim_weather", ["hour_utc"], "hour_utc TIMESTAMP, temperature_c DOUBLE, rain_mm DOUBLE"),
}


def references(spark: SparkSession) -> None:
    bronze = sp.read(spark, table("bronze", "reference"))
    for name, (target, keys, ddl) in REFERENCE_SCHEMAS.items():
        first = ddl.split()[0]
        lines = bronze.filter((F.col("topic") == f"parking.reference.{name}") & ~F.col("value").startswith(first + ","))
        parsed = lines.select(F.from_csv("value", ddl).alias("r"), "offset", "_source", "_ingested_at")
        # Un fichier relu ajoute des lignes en Bronze : la version la plus récente de chaque clé l'emporte
        latest = (parsed.groupBy(*[F.col(f"r.{k}").alias(k) for k in keys])
                  .agg(F.max_by("r", "offset").alias("r"), F.max("_source").alias("_source"),
                       F.max("_ingested_at").alias("_ingested_at"))
                  .select("r.*", "_source", "_ingested_at").na.drop(subset=keys))
        sp.overwrite(latest.coalesce(1), table("silver", target))
        print(f"  {target:16s} {sp.read(spark, table('silver', target)).count():>6} lignes")
    rules = [r.asDict() for r in sp.read(spark, table("silver", "dim_restriction")).collect()]
    grid = spark.createDataFrame(hourly_grid(rules), "zone_id INT, dow INT, hour INT, restriction_code STRING, "
                                                     "restriction_type STRING, max_stay_minutes INT, tariff_aud_h DOUBLE")
    sp.overwrite(grid.coalesce(1), table("silver", "dim_zone_restriction_hour"))


def record_run(spark, dataset: str, batch: str, total: int, reasons: dict, rejected: int, report: dict) -> None:
    row = [(dataset, batch, datetime.now(timezone.utc), total, total - rejected, rejected, reasons, report["success"])]
    df = spark.createDataFrame(row, "dataset STRING, batch STRING, run_at TIMESTAMP, total LONG, valid LONG, "
                                    "rejected LONG, reasons MAP<STRING, LONG>, gate_passed BOOLEAN")
    sp.append(df, table("silver", "quality_runs"))


def gate(spark, tagged: DataFrame, rules, suite: str, batch: str) -> tuple[DataFrame, DataFrame]:
    """Juge le lot, journalise le résultat, puis sépare valides et rejetées. Lève si le lot est refusé."""
    t0 = time.time()
    total = tagged.count()                       # matérialise le lot préparé
    t1 = time.time()
    rejected = tagged.filter(F.size("reject_reasons") > 0)
    reasons = {r["reason"]: r["count"] for r in rejected.select(F.explode("reject_reasons").alias("reason"))
               .groupBy("reason").count().collect()}
    n_rejected = rejected.count()
    t2 = time.time()
    report = q.validate(tagged, rules, suite, batch)
    record_run(spark, suite, batch, total, reasons, n_rejected, report)
    print(f"  {batch} : {total:,} lignes, {n_rejected:,} rejetées {reasons}, "
          f"{'accepté' if report['success'] else 'REFUSÉ'} "
          f"(préparation {t1 - t0:.0f} s, tri {t2 - t1:.0f} s, Great Expectations {time.time() - t2:.0f} s)", flush=True)
    if not report["success"]:
        if os.getenv("QUALITY_GATE", "block") != "warn":
            raise q.QualityGateError(f"{batch} refusé par Great Expectations : {report['failed']}. Lire le rapport "
                                     "(http://localhost:18081), puis relancer avec QUALITY_GATE=warn pour l'accepter.")
        print(f"  {batch} : accepté malgré tout (QUALITY_GATE=warn)", flush=True)
    return tagged.filter(F.size("reject_reasons") == 0), rejected


def write_once(df: DataFrame, path: str, app: str, batch_id: int, partition: str | None = None) -> None:
    """Ajout idempotent : Delta ignore un lot déjà validé avec le même (application, numéro)."""
    w = (df.write.format("delta").mode("append").option("mergeSchema", "true")
         .option("txnAppId", app).option("txnVersion", batch_id))
    (w.partitionBy(partition) if partition else w).save(path)


def quarantine(rejected: DataFrame, name: str, app: str, batch_id: int, batch: str) -> None:
    drop = [c for c in ("_rank", "is_known_bay") if c in rejected.columns]
    write_once(rejected.drop(*drop).withColumn("batch", F.lit(batch)).withColumn("quarantined_at", F.current_timestamp())
               .coalesce(1), table("silver", name), app, batch_id)


def drain(spark, source: str, checkpoint: str, handler, **options) -> None:
    """Traite tout ce qui est nouveau en Bronze par micro-lots, puis s'arrête."""
    path = table("bronze", source)
    if not sp.exists(spark, path):
        print(f"  {source} : absent de Bronze, ignoré")
        return
    # La purge et le droit à l'effacement réécrivent des fichiers Bronze déjà traités. Sans cette option, le flux
    # s'arrêterait sur ces commits. Ils ne contiennent jamais de donnée nouvelle : les ignorer ne perd rien.
    reader = spark.readStream.format("delta").option("skipChangeCommits", "true")
    for k, v in options.items():
        reader = reader.option(k, v)
    query = (reader.load(path).writeStream.foreachBatch(handler).trigger(availableNow=True)
             .option("checkpointLocation", table("_checkpoints", checkpoint)).start())
    query.awaitTermination()


def sensors(spark: SparkSession) -> None:
    bays = sp.read(spark, table("silver", "dim_bay"))
    grid = sp.read(spark, table("silver", "dim_zone_restriction_hour")).drop("restriction_code", "tariff_aud_h")
    target = table("silver", "sensors")

    def handler(source: str, parse, merge: bool):
        def process(df: DataFrame, batch_id: int) -> None:
            if df.isEmpty():
                return
            batch = f"{source}-{batch_id:05d}"
            tagged = q.tag(s.prepare_sensors(parse(df), bays), q.SENSOR_RULES, ["kerbside_id", "observed_at"])
            tagged = tagged.persist(StorageLevel.DISK_ONLY)
            try:
                valid, rejected = gate(spark, tagged, q.SENSOR_RULES, "capteurs", batch)
                quarantine(rejected, "quarantine_sensors", f"quarantaine-{source}", batch_id, batch)
                clean = s.conform_sensors(valid, grid)
                if merge and sp.exists(spark, target):
                    # Le même relevé peut revenir (renvoi NiFi, rejeu relancé) : inséré une seule fois, et la copie
                    # est gardée en quarantaine. Écrite AVANT le MERGE : après une panne, le lot relancé trouverait
                    # sinon ses propres lignes déjà en Silver. Ne compte pas dans le contrôle : relancer un rejeu est normal.
                    dates = [r[0] for r in clean.select("event_date").distinct().collect()]
                    known = (sp.read(spark, target).filter(F.col("event_date").isin(dates))
                             .select("kerbside_id", "observed_at"))
                    again = (valid.join(known, ["kerbside_id", "observed_at"], "left_semi")
                             .withColumn("reject_reasons", F.array(F.lit("deja_en_silver"))))
                    quarantine(again, "quarantine_sensors", f"deja-en-silver-{source}", batch_id, batch)
                    if dates:
                        prune = "t.event_date IN (" + ", ".join(f"DATE'{d}'" for d in dates) + ")"
                        (DeltaTable.forPath(spark, target).alias("t")
                         .merge(clean.alias("s"), f"{prune} AND t.event_date = s.event_date AND "
                                                  "t.kerbside_id = s.kerbside_id AND t.observed_at = s.observed_at")
                         .whenNotMatchedInsertAll().execute())
                else:
                    # Trier par place rend les colonnes très compressibles ; découper par plage garde l'écriture parallèle
                    ordered = (clean.repartitionByRange(8, "event_date", "kerbside_id")
                               .sortWithinPartitions("event_date", "kerbside_id", "observed_at"))
                    write_once(ordered, target, f"silver-{source}", batch_id, "event_date")
            finally:
                tagged.unpersist()
        return process

    drain(spark, "sensors_history", "silver_sensors_history", handler("historique", s.from_history, False), maxFilesPerTrigger=4)
    drain(spark, "sensors_stream", "silver_sensors_stream", handler("flux", s.from_stream, True), maxBytesPerTrigger="256m")
    if sp.exists(spark, target):
        print(f"  sensors : {sp.read(spark, target).count():,} lignes en Silver")


def fines(spark: SparkSession) -> None:
    bays, salt = sp.read(spark, table("silver", "dim_bay")), pii_salt()
    target = table("silver", "fines")

    def process(df: DataFrame, batch_id: int) -> None:
        changes = s.latest_changes(df, salt).persist(StorageLevel.DISK_ONLY)
        if changes.isEmpty():
            return
        batch = f"amendes-{batch_id:05d}"
        deletes = changes.filter("op = 'd'").select("fine_id", "lsn")
        tagged = q.tag(s.prepare_fines(changes.filter("op <> 'd'"), bays), q.FINE_RULES).persist(StorageLevel.DISK_ONLY)
        try:
            if not tagged.isEmpty():
                valid, rejected = gate(spark, tagged, q.FINE_RULES, "amendes", batch)
                quarantine(rejected, "quarantine_fines", "q-fines", batch_id, batch)
                rows = valid.select("fine_id", "plate_hash", "officer_hash", "kerbside_id", "zone_id", "street", "issued_at",
                                    "offence", "amount_aud", "lsn", "_source", "_ingested_at")
                if sp.exists(spark, target):
                    (DeltaTable.forPath(spark, target).alias("t").merge(rows.alias("s"), "t.fine_id = s.fine_id")
                     .whenMatchedUpdateAll(condition="s.lsn >= t.lsn").whenNotMatchedInsertAll().execute())
                else:
                    sp.append(rows, target)
            if sp.exists(spark, target) and not deletes.isEmpty():
                (DeltaTable.forPath(spark, target).alias("t").merge(deletes.alias("s"), "t.fine_id = s.fine_id")
                 .whenMatchedDelete(condition="s.lsn >= t.lsn").execute())
        finally:
            tagged.unpersist()
            changes.unpersist()

    drain(spark, "fines_cdc", "silver_fines", process, maxBytesPerTrigger="256m")
    if sp.exists(spark, target):
        print(f"  fines : {sp.read(spark, target).count():,} lignes en Silver")


STEPS = {"references": references, "sensors": sensors, "fines": fines}

if __name__ == "__main__":
    session = sp.get_spark("bronze-to-silver")
    for step in sys.argv[1:] or STEPS:
        print(step, flush=True)
        STEPS[step](session)
