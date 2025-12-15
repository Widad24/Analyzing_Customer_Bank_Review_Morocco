from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

# Définition du chemin absolu
BASE_PATH = "/home/sarataibi/projet_datawarehouse/projet_datawarehouse"

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 21),
    'retries': 1,
}

with DAG(
    dag_id='data_mart_transfromation',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
) as dag:

    # Tâche DBT : Staging de la banque
    dbt_dim_bank = BashOperator(
        task_id='dbt_dim_bank',
        bash_command=f'cd {BASE_PATH} && dbt run --select dim_bank',
    )

    # Tâche DBT : Staging de l'agence
    dbt_dim_branch = BashOperator(
        task_id='dbt_dim_branch',
        bash_command=f'cd {BASE_PATH} && dbt run --select dim_branch',
    )

    # Tâche DBT : Staging de la localisation
    dbt_dim_location = BashOperator(
        task_id='dbt_dim_location',
        bash_command=f'cd {BASE_PATH} && dbt run --select dim_location',
    )

    # Tâche DBT : Staging du sentiment
    dbt_dim_sentiment = BashOperator(
        task_id='dbt_dim_sentiment',
        bash_command=f'cd {BASE_PATH} && dbt run --select dim_sentiment',
    )

    # Tâche DBT : Remplissage de la table de faits
    dbt_fact_table = BashOperator(
        task_id='dbt_fact_table',
        bash_command=f'cd {BASE_PATH} && dbt run --select fact_reviews',
    )

    # Dépendances entre les tâches
    [dbt_dim_bank, dbt_dim_branch, dbt_dim_location, dbt_dim_sentiment] >> dbt_fact_table

