# Airflow au-dessus de l'image commune, pour lancer les jobs Spark avec exactement les mêmes bibliothèques.
# Il vit dans son propre venv : ses versions épinglées entrent en conflit avec Great Expectations et MLflow.
FROM platform
USER root
RUN python -m venv /opt/airflow-venv \
 && /opt/airflow-venv/bin/pip install "apache-airflow==2.11.0" psycopg2-binary \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.11.txt" \
 && ln -s /opt/airflow-venv/bin/airflow /usr/local/bin/airflow \
 && mkdir -p /airflow/dags && chown -R ps_admin:ps_admin /airflow
USER ps_admin
