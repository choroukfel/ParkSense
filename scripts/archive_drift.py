"""Comparer les durées d'occupation observées aux mêmes emplacements en 2019 et 2020."""
import csv
from pathlib import Path

import duckdb

from prepare_archives import ROOT


def summarize(db, year):
    # Mesurer la qualité avant tout filtre permet de voir combien de lignes posent problème.
    path = (ROOT / f"events_{year}.parquet").as_posix()
    db.execute(f"CREATE OR REPLACE VIEW events AS SELECT * FROM read_parquet('{path}')")
    print(year, "total, places, début, fin, dates absentes, durées invalides, états absents, segments renseignés",
          db.execute("""
          SELECT count(*), count(distinct bay_id), min(start_local), max(end_local),
                 countif(start_local IS NULL OR end_local IS NULL), countif(end_local <= start_local),
                 countif(occupied IS NULL),
                 countif(street_id IS NOT NULL AND cross_a IS NOT NULL AND cross_b IS NOT NULL)
          FROM events""").fetchone(), flush=True)
    print(year, "places avec segment, places multi-segments, segments, rues, quartiers",
          db.execute("""
          WITH locations AS (
            SELECT DISTINCT bay_id, street, area, street_id,
                   least(cross_a,cross_b) AS x, greatest(cross_a,cross_b) AS y
            FROM events WHERE bay_id IS NOT NULL AND street IS NOT NULL
              AND street_id IS NOT NULL AND cross_a IS NOT NULL AND cross_b IS NOT NULL
          )
          SELECT count(distinct bay_id),
                 (SELECT count(*) FROM (SELECT bay_id FROM locations GROUP BY bay_id
                    HAVING count(distinct (street_id,x,y)) > 1)),
                 count(distinct (street_id,x,y)), count(distinct street), count(distinct area)
          FROM locations""").fetchone(), flush=True)
    # Ne pondérer ni les places ni les périodes par leur nombre de changements.
    # Les bornes sont locales, identiques pour les cinq mois des deux années.
    # clipped limite les intervalles aux 25 premiers jours de chaque mois (mai 2020 est incomplet).
    # ordered compare chaque intervalle aux précédents et au suivant pour supprimer les chevauchements.
    # Une place observée moins de 80 % du temps serait difficile à comparer entre les années.
    db.execute(f"""
        CREATE OR REPLACE TEMP TABLE monthly_{year} AS
        WITH clipped AS (
          SELECT DISTINCT m, bay_id, marker, street, occupied,
                 greatest(start_local, lo) AS a, least(end_local, lo + INTERVAL 25 DAY) AS b
          FROM events JOIN (
              SELECT m, make_date({year}, m::int, 1)::timestamp AS lo FROM range(1,6) t(m)
          ) months ON start_local < lo + INTERVAL 25 DAY AND end_local > lo
          WHERE end_local > start_local AND occupied IS NOT NULL
            AND marker IS NOT NULL AND street IS NOT NULL AND bay_id IS NOT NULL
        ), ordered AS (
          SELECT *, max(b) OVER (w ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev,
                 lead(a) OVER w AS following_start
          FROM clipped
          WINDOW w AS (PARTITION BY m, bay_id ORDER BY a,b,marker,street,occupied)
        )
        SELECT m, bay_id, min(marker) AS marker, min(street) AS street,
               sum(if(occupied, epoch(b-a), 0)) / sum(epoch(b-a)) AS rate
        FROM ordered
        WHERE (prev IS NULL OR prev <= a) AND (following_start IS NULL OR b <= following_start)
        GROUP BY m, bay_id
        HAVING min(marker) = max(marker) AND min(street) = max(street)
           AND sum(epoch(b-a)) >= 0.8 * 25 * 86400
    """)
    print(year, "mois, places retenues", db.execute(
        f"SELECT m,count(*) FROM monthly_{year} GROUP BY m ORDER BY m").fetchall(), flush=True)


if __name__ == "__main__":
    with duckdb.connect(config={"threads": 4, "memory_limit": "3GB",
                                "temp_directory": str(ROOT / "work")}) as db:
        for year in (2019, 2020):
            summarize(db, year)
        # Garder uniquement les places appariées sur les cinq mois. Sinon un changement de quartier
        # dans l'échantillon pourrait ressembler à une évolution de la demande.
        results = db.execute("""
            WITH pairs AS (
              SELECT m, a.rate AS r19, b.rate AS r20,
                     count(*) OVER (PARTITION BY bay_id,marker,street) AS months
              FROM monthly_2019 a JOIN monthly_2020 b USING(m,bay_id,marker,street)
            )
            SELECT m, count(*) AS matched, round(avg(r19)*100,2), round(avg(r20)*100,2),
                   round(avg(r20-r19)*100,2)
            FROM pairs WHERE months=5
            GROUP BY m ORDER BY m
        """).fetchall()
        if len(results) != 5:
            raise ValueError("Au moins un mois sans emplacement commun")
        print("mois, places communes, % 2019, % 2020, écart en points")
        for row in results:
            print(*row)
        # Seuls les agrégats mensuels sont nécessaires au tableau de bord hors ligne.
        with Path("docs/occupation_mensuelle.csv").open("w", encoding="utf-8", newline="") as output:
            writer = csv.writer(output, lineterminator="\n")
            writer.writerow(["month", "matched", "y2019", "y2020", "delta"])
            writer.writerows(results)
