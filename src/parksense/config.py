"""Configuration centrale : chemins, seuils métier et secrets lus dans l'environnement."""
import os

LAKE = os.getenv("LAKE_ROOT", "/lake")


def table(layer: str, name: str) -> str:
    return f"{LAKE}/{layer}/{name}"


# --- Règles métier -----------------------------------------------------------
TZ = "Australia/Melbourne"
SATURATION_THRESHOLD = 0.90      # saturée si taux d'occupation > 90 %
HORIZON_MINUTES = 30             # horizon de prévision
MIN_BAYS_PER_ZONE = 5            # sous 5 capteurs actifs, « 90 % » n'a pas de sens statistique
SENSOR_ACTIVE_DAYS = 7           # capteur sans changement d'état depuis 7 j = dormant, exclu des taux
BBOX = {"lat": (-37.86, -37.77), "lon": (144.90, 145.01)}   # périmètre de Melbourne
DEFAULT_MAX_STAY = 480           # aucune restriction en vigueur

# --- Conservation ------------------------------------------------------------
RETENTION_DAYS = {"bronze": 30, "silver": 365}

# --- Kafka -------------------------------------------------------------------
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_SENSORS = "parking.sensors.raw"
REFERENCES = ["bays", "zones", "restrictions", "calendar", "weather"]

# --- Bases et MLflow ---------------------------------------------------------
PG_HOST = os.getenv("PG_HOST", "postgres")
SERVING_DSN = dict(host=PG_HOST, dbname="serving", user=os.getenv("SERVING_USER", "ps_serving"),
                   password=os.getenv("SERVING_PASSWORD", ""))
MODEL_NAME = "parksense-saturation"
MODEL_ALIAS = "production"
EXPERIMENT = "parksense-saturation-30min"
# Modèle réentraîné chaque nuit par Airflow. Nom distinct de celui du Membre 2 : promouvoir l'un ne doit pas changer le
# scoring de l'autre.
DAILY_MODEL_NAME = "parksense-saturation-quotidien"
DAILY_EXPERIMENT = "parksense-saturation-quotidien"
# Exemples réels de 2019 (City of Melbourne, CC BY), regroupés : assez petits pour être versionnés
TRAINING_EXAMPLES = os.getenv("TRAINING_EXAMPLES", "/app/data/archive_2019/examples.parquet")
