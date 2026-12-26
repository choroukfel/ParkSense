"""Convertit les ZIP de la Ville de Melbourne en Parquet local pour Spark."""
import shutil
from pathlib import Path
from urllib.request import urlopen
from zipfile import ZipFile

import duckdb

ROOT = Path("data/tmp/melbourne")
ARCHIVES = {2019: "7pgd-bdf2", 2020: "4n3a-s6rn"}


def prepare(db, year, code):
    # Chaque code désigne un ZIP officiel. Garder le fichier local permet de refaire la conversion hors ligne.
    archive = ROOT / f"{code}.zip"
    target = ROOT / f"events_{year}.parquet"
    if target.exists():
        return
    if not archive.exists():
        url = f"https://opendatasoft-s3.s3.amazonaws.com/downloads/archive/{code}.zip"
        # Un téléchargement interrompu reste en .part pour éviter de lire une archive incomplète.
        part = archive.with_suffix(".part")
        with urlopen(url, timeout=120) as source, part.open("wb") as dest:
            shutil.copyfileobj(source, dest, 1024**2)
        part.replace(archive)
    csv = ROOT / f"events_{year}.csv"
    with ZipFile(archive) as z:
        # Les ZIP contiennent aussi une copie de métadonnées macOS. Un seul vrai CSV est attendu.
        member, = [m for m in z.namelist() if m.lower().endswith(".csv") and not m.startswith("__MACOSX/")]
        if not csv.exists() or csv.stat().st_size != z.getinfo(member).file_size:
            with z.open(member) as source, csv.open("wb") as dest:
                shutil.copyfileobj(source, dest, 1024**2)
    print(year, member, csv.stat().st_size, flush=True)
    part = target.with_suffix(".parquet.tmp")
    # Une ligne représente l'état d'une place entre deux heures locales. Les dates sont au format américain.
    # Les conversions try_* rendent les valeurs illisibles nulles afin de pouvoir les compter dans l'audit.
    db.execute(f"""
        COPY (
          SELECT BayId AS bay_id, StreetMarker AS marker, StreetId AS street_id,
                 upper(trim(StreetName)) AS street, AreaName AS area,
                 BetweenStreet1ID AS cross_a, BetweenStreet2ID AS cross_b,
                 try_strptime(ArrivalTime, '%m/%d/%Y %I:%M:%S %p') AS start_local,
                 try_strptime(DepartureTime, '%m/%d/%Y %I:%M:%S %p') AS end_local,
                 try_cast(VehiclePresent AS BOOLEAN) AS occupied
          FROM read_csv('{csv.as_posix()}', header=true, all_varchar=true, delim=',', quote='"', escape='"')
        ) TO '{part.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    print(year, db.fetchall(), flush=True)
    # Publier le Parquet seulement après la conversion complète. Le ZIP reste disponible.
    part.replace(target)
    csv.unlink()


if __name__ == "__main__":
    ROOT.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(config={"threads": 4, "memory_limit": "3GB"}) as db:
        for year, code in ARCHIVES.items():
            prepare(db, year, code)
