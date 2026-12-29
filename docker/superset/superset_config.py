"""Configuration Superset : métadonnées dans PostgreSQL, secrets lus dans l'environnement."""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = f"postgresql+psycopg2://ps_serving:{os.environ['SERVING_PASSWORD']}@postgres/superset"
WTF_CSRF_ENABLED = True

# Couleurs distinctes pour les daltoniens (ordre validé) et dégradé à une seule teinte pour les cartes de chaleur
EXTRA_CATEGORICAL_COLOR_SCHEMES = [{
    "id": "parksense", "label": "ParkSense", "description": "", "isDefault": True,
    "colors": ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]}]
EXTRA_SEQUENTIAL_COLOR_SCHEMES = [{
    "id": "parksense_blue", "label": "ParkSense bleu", "description": "", "isDiverging": False,
    "colors": ["#eaf2fc", "#a9cbf3", "#257de0", "#0d3a70"]}]
