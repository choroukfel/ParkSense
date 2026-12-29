"""Prépare les décomptes par segment à cinq minutes sans stocker les relevés individuels."""
import argparse
import calendar
from datetime import date, timedelta

import duckdb

from prepare_archives import ROOT


def month_counts(db, month, year=2019):
    # On traite un seul mois à la fois pour limiter l'espace temporaire.
    day = date(year, month, 1)
    # Mai 2020 s'arrête le 26. Garder les jours 1 à 25 pour les cinq mois comparés.
    days = 25 if year == 2020 else calendar.monthrange(day.year, month)[1]
    stop = day + timedelta(days=days)
    # Une place se trouve entre deux rues. Trier leurs identifiants donne le même segment dans les deux sens.
    # Le mois retient aussi un stationnement commencé en fin de mois précédent.
    # Un créneau (tick) dure 300 secondes. De 10 h 02 à 10 h 10, seul 10 h 05 est inclus.
    db.execute("""
        CREATE OR REPLACE TEMP TABLE intervals AS
        SELECT DISTINCT bay_id, street,
               concat_ws(':','archive',street_id,least(cross_a,cross_b),greatest(cross_a,cross_b)) AS zone_id,
               start_local, occupied, ceil(epoch(start_local)/300)::BIGINT AS first_tick,
               ceil(epoch(end_local)/300)::BIGINT AS stop_tick
        FROM events
        WHERE start_local < ? AND end_local > ? AND end_local > start_local
          AND occupied IS NOT NULL AND bay_id IS NOT NULL AND street_id IS NOT NULL
          AND cross_a IS NOT NULL AND cross_b IS NOT NULL AND street IS NOT NULL
    """, [stop, day])
    db.execute("DROP TABLE IF EXISTS counts")
    for offset in range(days):
        # 24 × 12 = 288 créneaux locaux par jour avant correction des changements d'heure dans Spark.
        lo = (day + timedelta(days=offset) - date(1970, 1, 1)).days * 288
        action = "INSERT INTO counts" if offset else "CREATE TEMP TABLE counts AS"
        # unnest développe chaque intervalle en créneaux. HAVING retire les états contradictoires.
        # Une fois la place unique, la somme des 0 et 1 donne le nombre de places occupées.
        # Comme dans le rejeu, on écarte les états inchangés depuis plus de sept jours.
        db.execute(action + """
            WITH ticks AS (
              SELECT bay_id, street, zone_id, start_local, occupied,
                     unnest(range(greatest(first_tick, $lo), least(stop_tick, $hi))) AS tick
              FROM intervals WHERE first_tick < $hi AND stop_tick > $lo
            ), unique_ticks AS (
              SELECT bay_id, tick, min(street) AS street, min(zone_id) AS zone_id,
                     min(occupied::int) AS occupied, min(start_local) AS since
              FROM ticks GROUP BY bay_id, tick HAVING count(*) = 1
            )
            SELECT zone_id, street, epoch_ms(tick * 300000) AS observed_local,
                   count(*) AS active_bays, sum(occupied)::BIGINT AS occupied_bays
            FROM unique_ticks WHERE epoch_ms(tick * 300000) <= since + INTERVAL 7 DAY
            GROUP BY zone_id, street, tick
        """, {"lo": lo, "hi": lo + 288})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, choices=(2019, 2020), default=2019)
    year = parser.parse_args().year
    folder = ROOT / f"counts_{year}"
    folder.mkdir(exist_ok=True)
    with duckdb.connect(config={"threads": 4, "memory_limit": "3GB",
                                "temp_directory": str(ROOT / "counts_work")}) as db:
        db.execute(f"CREATE VIEW events AS FROM '{ROOT.as_posix()}/events_{year}.parquet'")
        for month in range(1, 6 if year == 2020 else 13):
            path = folder / f"{month:02d}.parquet"
            temp = path.with_suffix(".tmp")
            month_counts(db, month, year)
            db.execute(f"COPY (FROM counts ORDER BY observed_local,zone_id) TO '{temp.as_posix()}' "
                       "(FORMAT PARQUET, COMPRESSION ZSTD)")
            temp.replace(path)
            print(month, db.execute("SELECT count(*),sum(active_bays) FROM counts").fetchone(), flush=True)
