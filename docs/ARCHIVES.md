# Archives historiques de Melbourne

Source sous licence CC BY, City of Melbourne Open Data, [2019](https://data.melbourne.vic.gov.au/explore/dataset/on-street-car-parking-sensor-data-2019/)
et [janvier–mai 2020](https://data.melbourne.vic.gov.au/explore/dataset/on-street-car-parking-sensor-data-2020-jan-may/).

Depuis la racine, dans un environnement Python local, installer DuckDB pour la préparation hors ligne.
Cette étape évite de charger les CSV complets en mémoire. Les traitements Spark utilisent les Parquet obtenus.

```bash
python -m pip install duckdb==2.0.1
python scripts/prepare_archives.py
```

Prévoir environ 12 Go libres pendant l'extraction. Les ZIP et Parquet restent dans `data/tmp/melbourne`,
ignoré par Git. Le script réutilise les Parquet existants et supprime uniquement ses CSV intermédiaires.
Les heures locales et les deux formats de présence sont normalisés sans joindre les identifiants actuels.
