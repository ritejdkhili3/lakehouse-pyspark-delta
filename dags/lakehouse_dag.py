"""Orchestration quotidienne avec Apache Airflow (exemple de déploiement).

Chaque tâche appelle une étape du pipeline ; Bronze et Silver étant incrémentales et idempotentes,
une tâche relancée après un échec ne crée aucun doublon.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

ETAPE = "cd /opt/lakehouse && python -c 'from pathlib import Path; from lakehouse import {mod}; " \
        "from lakehouse.spark import session; {mod}.{fn}(session(), Path(\"lake\"))'"

with DAG(
    dag_id="lakehouse_ecommerce",
    start_date=datetime(2026, 11, 1),
    schedule="0 3 * * *",  # chaque nuit à 3 h, après le dépôt des fichiers
    catchup=False,
    default_args={"retries": 2},
    tags=["lakehouse", "delta", "spark"],
) as dag:
    bronze = BashOperator(task_id="bronze_ingestion", bash_command=ETAPE.format(mod="bronze", fn="ingerer_evenements"))
    silver_ev = BashOperator(task_id="silver_evenements", bash_command=ETAPE.format(mod="silver", fn="evenements"))
    silver_cli = BashOperator(task_id="silver_clients_scd2", bash_command=ETAPE.format(mod="silver", fn="clients_scd2"))
    gold = BashOperator(task_id="gold", bash_command=ETAPE.format(mod="gold", fn="construire"))

    bronze >> silver_ev >> gold
    silver_cli >> gold
