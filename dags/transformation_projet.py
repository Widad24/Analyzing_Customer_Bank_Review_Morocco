from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime
import os

# Définition du chemin absolu
BASE_PATH = "/home/sarataibi/projet_datawarehouse/projet_datawarehouse"
PYTHON_SCRIPT_PATH = f"{BASE_PATH}/script/extract_topics.py"

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 21),
    'retries': 1,
}

# Fonction pour exécuter le script Python
def run_python_script():
    os.system(f'python {PYTHON_SCRIPT_PATH}')

with DAG(
    dag_id='transformation_',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
) as dag:

    # Tâche DBT : Staging des reviews
    dbt_stg_reviews = BashOperator(
        task_id='dbt_stg_reviews',
        bash_command=f'cd {BASE_PATH}/models/staging && dbt run --select stg_reviews',
    )

    # Tâche DBT : Détection de langue
    dbt_detect_language = BashOperator(
        task_id='dbt_detect_language',
        bash_command=f'cd {BASE_PATH}/models/staging && dbt run --select detect_language',
    )

    # Tâche DBT : Analyse de sentiment
    dbt_sentiment_analysis = BashOperator(
        task_id='dbt_sentiment_analysis',
        bash_command=f'cd {BASE_PATH}/models/staging && dbt run --select sentiment_analysis',
    )

    # Tâche Python : Exécuter le script NLP
    execute_python_script = PythonOperator(
        task_id='execute_python_script',
        python_callable=run_python_script,
    )

    # Dépendances entre les tâches
    dbt_stg_reviews >> dbt_detect_language >> dbt_sentiment_analysis >> execute_python_script
