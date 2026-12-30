"""Orchestration ParkSense : chaîne quotidienne et purge RGPD.

Chaque tâche lance un job Spark dans son propre processus. Le pool `lakehouse` n'a qu'une place : deux sessions Spark de
2 Go en même temps feraient dépasser la mémoire du conteneur.
"""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

TZ = pendulum.timezone("Africa/Casablanca")
DEFAULTS = {"owner": "membre3", "pool": "lakehouse", "retries": 1, "retry_delay": timedelta(minutes=2),
            "execution_timeout": timedelta(hours=2)}
RUN = "{{ dag_run.logical_date.strftime('%Y%m%dT%H%M%S') }}"          # une relance manuelle a sa propre campagne


def job(task_id: str, module: str, doc: str, **kw) -> BashOperator:
    return BashOperator(task_id=task_id, bash_command=f"python -m parksense.jobs.{module}", doc_md=doc, **kw)


with DAG("parksense_quotidien", schedule="0 2 * * *", start_date=pendulum.datetime(2026, 12, 1, tz=TZ), catchup=False,
         max_active_runs=1, default_args=DEFAULTS, tags=["parksense"], doc_md=__doc__,
         description="Bronze -> qualité -> Silver -> Gold -> entraînement -> évaluation -> promotion -> tableau de bord") as daily:
    # Seule tâche qui dépend d'Internet. Son échec ne bloque pas la nuit : les référentiels de la veille restent valables
    references = BashOperator(
        task_id="rafraichir_referentiels", retries=0, execution_timeout=timedelta(minutes=10),
        bash_command="python -m parksense.jobs.prepare_reference /app/data/reference && "
                     "python -m parksense.jobs.deploy_connectors --reload && sleep 60",
        doc_md="Météo, jours fériés, places et panneaux, renvoyés dans Kafka. La pause laisse Bronze les recevoir.")
    history = job("charger_historique", "load_history", "Fichiers d'historique vers Bronze, jours nouveaux seulement.",
                  trigger_rule="all_done")
    silver_ref = job("silver_referentiels", "bronze_to_silver references", "Dimensions et grille des restrictions.")
    # Great Expectations juge chaque lot DANS ces jobs, avant l'écriture : un lot refusé fait échouer la tâche, et rien
    # n'arrive en Silver ni après. Relancer n'y changerait rien, il faut lire le rapport.
    sensors = job("qualite_et_silver_capteurs", "bronze_to_silver sensors", "Contrôles qualité, quarantaine, Silver.", retries=0)
    fines = job("qualite_et_silver_amendes", "bronze_to_silver fines", "Contrôles qualité, pseudonymisation, Silver.", retries=0)
    cube = job("gold_cube", "gold_occupation --team", "Cube d'occupation du Membre 2.")
    indicators = job("gold_indicateurs", "gold_indicators", "Durées, dépassements, saturation, restrictions, amendes agrégées.")
    publish = job("rafraichir_dashboard", "publish_serving indicateurs", "Bascule des indicateurs dans la base de service.")
    train = job("entrainement", f"daily_model train {RUN}", "Six variantes MLlib sur les données réelles de 2019, seuil choisi sur octobre.")
    evaluate = job("evaluation", f"daily_model evaluate {RUN}", "Candidat et production sur novembre 2019, dans MLflow.")
    promote = job("promotion", f"daily_model promote {RUN}", "Alias `production` si le F1 dépasse celui en place.")
    forecast = job("previsions", "daily_model forecast", "Prévisions à 30 minutes avec le modèle en production.")
    publish_ml = job("rafraichir_previsions", "publish_serving previsions", "Bascule des prévisions dans la base de service.")

    references >> history >> silver_ref >> [sensors, fines] >> cube >> indicators
    indicators >> publish                                            # un échec du ML ne fige pas les indicateurs
    indicators >> train >> evaluate >> promote >> forecast >> publish_ml

with DAG("parksense_purge_rgpd", schedule="0 6 * * *", start_date=pendulum.datetime(2026, 12, 1, tz=TZ), catchup=False,
         max_active_runs=1, default_args=DEFAULTS, tags=["parksense", "rgpd"],
         description="Bronze 30 jours, Silver 12 mois, Gold sans limite") as retention:
    # Bronze est vidé vers Silver avant d'être purgé : une ligne jamais traitée ne doit pas disparaître
    drain = job("vider_bronze", "bronze_to_silver sensors fines", "Traite ce qui attend encore en Bronze.", retries=0)
    drain >> job("purger", "purge", "Supprime les lignes expirées, puis VACUUM.")
