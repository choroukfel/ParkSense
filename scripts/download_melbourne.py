"""Télécharger les archives City of Melbourne (CC BY) utilisées par ParkSense avec Python seul."""
import argparse
import hashlib
import os
import tempfile
from pathlib import Path
from urllib.request import urlopen

# Dans le dépôt, utiliser le dossier ignoré par Git. Si le script est partagé seul,
# créer le même chemin sous le dossier courant.
HERE = Path(__file__).resolve().parent
BASE = HERE.parent if HERE.name == "scripts" else Path.cwd()
ROOT = BASE / "data/tmp/melbourne"
ARCHIVES = {2019: "7pgd-bdf2", 2020: "4n3a-s6rn"}
# Empreintes des ZIP réellement utilisés pour la campagne riyadh-01 et la dérive.
SHA256 = {
    2019: "f8e6bef57dd6228d426ff368c8f632b0f6a4cdbf9dc698e9a94a74450fa43387",
    2020: "3807c2fd16bf4981d93e03db923daec2fc919c4e46da63bd5a05b347ed4eb36f",
}


def verify(path, year):
    # Lire par blocs pour éviter de charger plusieurs centaines de Mo en mémoire.
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 ** 2), b""):
            digest.update(block)
    if digest.hexdigest() != SHA256[year]:
        raise ValueError(f"{year} : empreinte SHA-256 incorrecte pour {path}. "
                         "Vérifier la source ou déplacer le ZIP existant avant de relancer.")


def download(year, folder=ROOT):
    folder.mkdir(parents=True, exist_ok=True)
    archive = folder / f"{ARCHIVES[year]}.zip"
    if archive.exists():
        verify(archive, year)
    else:
        url = f"https://opendatasoft-s3.s3.amazonaws.com/downloads/archive/{archive.name}"
        print(f"{year} : téléchargement de {url}", flush=True)
        # Un échec réseau ne doit jamais laisser un ZIP incomplet sous son nom définitif.
        with tempfile.TemporaryDirectory(dir=folder) as work:
            part = Path(work) / archive.name
            with urlopen(url, timeout=120) as source, part.open("wb") as dest:
                for i, block in enumerate(iter(lambda: source.read(1024 ** 2), b""), 1):
                    dest.write(block)
                    if i % 50 == 0:
                        print(f"{year} : {dest.tell() // 1024 ** 2} Mio reçus", flush=True)
            verify(part, year)
            os.replace(part, archive)
    print(f"{year} : SHA-256 vérifié · {archive}", flush=True)
    return archive


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, choices=ARCHIVES, help="Par défaut, les deux années")
    parser.add_argument("--output", type=Path, default=ROOT, help="Dossier de destination")
    args = parser.parse_args()
    try:
        for year in ([args.year] if args.year else ARCHIVES):
            download(year, args.output)
    except (OSError, ValueError) as error:
        parser.exit(1, f"Échec du téléchargement : {error}\n")
