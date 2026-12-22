"""Configuration Superset : métadonnées dans PostgreSQL, secrets lus dans l'environnement."""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = f"postgresql+psycopg2://ps_serving:{os.environ['SERVING_PASSWORD']}@postgres/superset"
WTF_CSRF_ENABLED = True
