"""Droit à l'effacement (RGPD art. 17, loi 09-08) : supprime une plaque de toutes les couches, puis le prouve.

    docker compose run --rm effacement            la plaque est demandée au clavier

La plaque est lue sur l'entrée standard, jamais en argument : une ligne de commande reste dans l'historique du terminal
et dans `docker inspect`. Pour la même raison ce job n'est pas un DAG, Airflow garderait la plaque dans sa base.

L'ordre des étapes compte :
  1. PostgreSQL (source), sinon Debezium renverrait la plaque ; Kafka reçoit la suppression et compactera le topic ;
  2. attendre que Bronze ait reçu ces suppressions, puis vider Bronze -> Silver : un fichier Bronze pas encore lu par
     Silver ne doit pas disparaître, le flux s'arrêterait ;
  3. Bronze, Silver, quarantaine et base de service ;
  4. VACUUM : sans lui, l'ancienne version des fichiers Delta contient toujours la plaque.
Relancer le job après une panne est sans danger.
"""
import argparse
import getpass
import json
import re
import sys
import time

import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from parksense import silver as s
from parksense import spark as sp
from parksense.config import OPS_DSN, SERVING_DSN, pii_salt, table
from parksense.jobs.bronze_to_silver import fines as bronze_to_silver_fines

# Un micro-lot peut être en train d'écrire un fichier pas encore validé : le VACUUM épargne les fichiers plus récents
GRACE_S = 120
PROPAGATION_S = 600
SILVER_TABLES = ("fines", "quarantine_fines")
NORMALIZED = "upper(regexp_replace(license_plate, '[^A-Za-z0-9]', '', 'g'))"


def normalize(plate: str) -> str:
    return re.sub("[^A-Z0-9]", "", plate.upper())


def bronze_events(spark: SparkSession) -> DataFrame:
    j = F.from_json("value", s.FINE_JSON)
    return (sp.read(spark, table("bronze", "fines_cdc")).withColumn("j", j)
            .withColumn("fine_id", F.coalesce("j.after.fine_id", "j.before.fine_id")))


def bronze_matches(spark: SparkSession, plate_hash: str) -> DataFrame:
    salt = pii_salt()
    hit = [F.coalesce(s.pseudonymize(f"j.{side}.license_plate", salt) == plate_hash, F.lit(False)) for side in ("after", "before")]
    return bronze_events(spark).filter(hit[0] | hit[1])


def silver_matches(spark: SparkSession, name: str, plate_hash: str) -> DataFrame:
    return sp.read(spark, table("silver", name)).filter(F.col("plate_hash") == plate_hash)


def erase_source(plate: str) -> list[int]:
    conn = psycopg2.connect(**OPS_DSN)
    with conn, conn.cursor() as c:
        c.execute(f"DELETE FROM public.fines WHERE {NORMALIZED} = %s RETURNING fine_id", (plate,))
        ids = [r[0] for r in c.fetchall()]
    conn.close()
    return ids


def deleted_at_source(ids: set[int]) -> set[int]:
    """Parmi ces amendes, celles qui n'existent plus dans PostgreSQL (une plaque corrigée laisse l'amende en vie)."""
    conn = psycopg2.connect(**OPS_DSN)
    with conn, conn.cursor() as c:
        c.execute("SELECT fine_id FROM public.fines WHERE fine_id = ANY(%s)", (list(ids),))
        alive = {r[0] for r in c.fetchall()}
    conn.close()
    return ids - alive


def wait_for_cdc(spark: SparkSession, ids: set[int], timeout: int = PROPAGATION_S) -> None:
    deadline, missing = time.time() + timeout, set(ids)
    while missing:
        seen = bronze_events(spark).filter((F.col("j.op") == "d") & F.col("fine_id").isin([int(i) for i in missing]))
        missing -= {r[0] for r in seen.select("fine_id").distinct().collect()}
        if missing and time.time() > deadline:
            raise SystemExit(f"{len(missing)} suppression(s) pas encore arrivée(s) en Bronze. Vérifier que `connect` et "
                             "`bronze-stream` tournent, puis relancer : rien n'a été effacé du lakehouse.")
        if missing:
            time.sleep(5)


def delete_matching(spark: SparkSession, path: str, rows: DataFrame, keys: list[str]) -> int:
    """Supprime par MERGE. Un DELETE avec la valeur en clair l'inscrirait dans le journal Delta, que VACUUM ne vide pas."""
    if not sp.exists(spark, path):
        return 0
    rows = rows.select(*keys).distinct().localCheckpoint()
    n = rows.count()
    if n:
        cond = " AND ".join(f"t.{k} = d.{k}" for k in keys)
        DeltaTable.forPath(spark, path).alias("t").merge(rows.alias("d"), cond).whenMatchedDelete().execute()
    return n


def erase_serving(plate_hash: str) -> int:
    conn = psycopg2.connect(**SERVING_DSN)
    conn.autocommit = True
    with conn.cursor() as c:
        c.execute("SELECT to_regclass('restricted.fines')")
        if c.fetchone()[0] is None:
            return 0
        c.execute("DELETE FROM restricted.fines WHERE plate_hash = %s", (plate_hash,))
        n = c.rowcount
        c.execute("VACUUM restricted.fines")
    conn.close()
    return n


def log_erasure(reference: str, counts: dict) -> None:
    conn = psycopg2.connect(**SERVING_DSN)
    with conn, conn.cursor() as c:
        c.execute("CREATE TABLE IF NOT EXISTS restricted.erasure_log "
                  "(erased_at TIMESTAMPTZ DEFAULT now(), reference TEXT, rows_by_store JSONB)")
        c.execute("INSERT INTO restricted.erasure_log (reference, rows_by_store) VALUES (%s, %s)", (reference, json.dumps(counts)))
    conn.close()


def remaining(spark: SparkSession, plate: str, plate_hash: str) -> dict:
    """Contrôle final : la plaque ne doit plus être lisible nulle part, versions Delta antérieures comprises."""
    conn = psycopg2.connect(**OPS_DSN)
    with conn, conn.cursor() as c:
        c.execute(f"SELECT count(*) FROM public.fines WHERE {NORMALIZED} = %s", (plate,))
        left = {"postgres/fines": c.fetchone()[0], "bronze/fines_cdc": bronze_matches(spark, plate_hash).count()}
    conn.close()
    for name in SILVER_TABLES:
        if sp.exists(spark, table("silver", name)):
            left[f"silver/{name}"] = silver_matches(spark, name, plate_hash).count()
    # Lecture directe des fichiers Parquet encore sur le disque, sans passer par le journal Delta
    raw = spark.read.option("recursiveFileLookup", "true").parquet(table("bronze", "fines_cdc"))
    hashes = [s.pseudonymize(F.get_json_object("value", f"$.{side}.license_plate"), pii_salt()) == plate_hash for side in ("after", "before")]
    left["fichiers Bronze sur disque"] = raw.filter(F.coalesce(hashes[0], F.lit(False)) | F.coalesce(hashes[1], F.lit(False))).count()
    raw = spark.read.option("recursiveFileLookup", "true").parquet(table("silver", "fines"))
    left["fichiers Silver sur disque"] = raw.filter(F.col("plate_hash") == plate_hash).count()
    return left


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reference", default="", help="numéro de la demande, pour le registre (jamais la plaque)")
    reference = ap.parse_args().reference
    plate = normalize(getpass.getpass("Plaque à effacer : ") if sys.stdin.isatty() else sys.stdin.readline())
    if len(plate) < 2:
        raise SystemExit("Plaque vide ou trop courte.")
    if reference and plate in normalize(reference):
        raise SystemExit("La référence ne doit pas contenir la plaque.")
    spark = sp.get_spark("erase-plate", shuffle=8)
    spark.sparkContext.setLogLevel("ERROR")
    plate_hash = spark.range(1).select(s.pseudonymize(F.lit(plate), pii_salt())).first()[0]

    # Compté avant tout : l'étape 2 retire déjà les amendes de Silver en y appliquant les suppressions du CDC
    counts = {f"silver/{n}": silver_matches(spark, n, plate_hash).count() for n in SILVER_TABLES if sp.exists(spark, table("silver", n))}
    ids = erase_source(plate)
    counts["postgres/fines"] = len(ids)
    print(f"1. Source : {len(ids)} amende(s) supprimée(s). Kafka compactera le topic, au plus tard en 7 jours.", flush=True)

    known = set(ids) | {r[0] for r in bronze_matches(spark, plate_hash).select("fine_id").distinct().collect()}
    wait_for_cdc(spark, deleted_at_source(known))
    bronze_to_silver_fines(spark)
    print("2. Suppressions reçues en Bronze et appliquées à Silver.", flush=True)

    counts["bronze/fines_cdc"] = delete_matching(spark, table("bronze", "fines_cdc"), bronze_matches(spark, plate_hash),
                                                 ["topic", "partition", "offset"])
    for name in SILVER_TABLES:
        if sp.exists(spark, table("silver", name)):
            delete_matching(spark, table("silver", name), silver_matches(spark, name, plate_hash), ["fine_id", "plate_hash"])
    counts["service/restricted.fines"] = erase_serving(plate_hash)
    print(f"3. Lignes effacées : {counts}", flush=True)

    print(f"4. VACUUM dans {GRACE_S} s, le temps que les écritures en cours se terminent...", flush=True)
    time.sleep(GRACE_S + 5)
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    # VACUUM découpe la liste des fichiers en autant de tâches : 10 000 par défaut, bien trop pour quelques dossiers
    spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", 16)
    for path in (table("bronze", "fines_cdc"), table("silver", "fines"), table("silver", "quarantine_fines")):
        if sp.exists(spark, path):
            DeltaTable.forPath(spark, path).vacuum(GRACE_S / 3600)

    left = remaining(spark, plate, plate_hash)
    print(f"5. Contrôle, occurrences restantes : {left}", flush=True)
    if any(left.values()):
        raise SystemExit("ÉCHEC : la plaque est encore lisible. Relancer l'effacement.")
    log_erasure(reference, counts)
    print("Effacement terminé et inscrit au registre (sans la plaque).")
    spark.stop()


if __name__ == "__main__":
    main()
