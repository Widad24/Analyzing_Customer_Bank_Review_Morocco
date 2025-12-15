from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os
import csv
import psycopg2
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from webdriver_manager.chrome import ChromeDriverManager
import time

# Chemins et configurations
BASE_PATH = "/home/sarataibi/projet_datawarehouse/projet_datawarehouse"
PYTHON_SCRIPT_PATH = f"{BASE_PATH}/script/extract_topics.py"
CSV_FILENAME = f"{BASE_PATH}/Datawarehouse/Banques.csv"
DBT_PATH = BASE_PATH

# Paramètres par défaut du DAG
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 21),
    'email': ['sarataibi211@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Fonction de scraping
def run_scraper():
    print("Démarrage du scraping...")
    service = Service(ChromeDriverManager().install())
    driver = webdriver.Chrome(service=service)
    search_queries = ["Banque Agadir"]
    reviews_data = []

    for query in search_queries:
        print(f"Scraping pour : {query}")
        url = f"https://www.google.com/maps/search/{query.replace(' ', '+')}/"
        driver.get(url)
        try:
            WebDriverWait(driver, 10).until(
                EC.presence_of_element_located((By.CLASS_NAME, "Nv2PK"))
            )
        except:
            print(f"Erreur de chargement de la page pour {query}")
            continue
        try:
            scrollable_div = driver.find_element(By.CLASS_NAME, "m6QErb")
            for _ in range(5):
                driver.execute_script(
                    "arguments[0].scrollTop = arguments[0].scrollHeight", scrollable_div
                )
                time.sleep(3)
        except:
            print(f"Problème de défilement des résultats pour {query}")
            continue
        banks = driver.find_elements(By.CLASS_NAME, "Nv2PK")
        print(f"Nombre de banques trouvées : {len(banks)}")

        for i in range(len(banks)):
            banks = driver.find_elements(By.CLASS_NAME, "Nv2PK")
            if i >= len(banks):
                break
            bank = banks[i]
            try:
                branch_name = bank.find_element(By.CLASS_NAME, "qBF1Pd").text
            except:
                branch_name = "Nom inconnu"
            try:
                address = bank.find_element(By.CSS_SELECTOR, ".W4Efsd > span:nth-child(2)").text.strip()
            except:
                address = "Adresse inconnue"
            print(f"Extraction des avis pour {branch_name} - {address}")
            try:
                bank.click()
                WebDriverWait(driver, 10).until(
                    EC.presence_of_element_located((By.CLASS_NAME, "m6QErb"))
                )
                time.sleep(2)
            except:
                print(f"Erreur en cliquant sur {branch_name}")
                continue
            try:
                scrollable_div = driver.find_element(By.CLASS_NAME, "m6QErb")
                for _ in range(10):
                    driver.execute_script("arguments[0].scrollTop = arguments[0].scrollHeight",scrollable_div)
                    time.sleep(2)
            except:
                print(f"Impossible de scroller les avis pour {branch_name}")
            try:
                review_elements = driver.find_elements(By.CLASS_NAME, "jftiEf")
                print(f"Nombre d'avis trouvés pour {branch_name}: {len(review_elements)}")
            except:
                review_elements = []
            for review in review_elements:
                try:
                    username = review.find_element(By.CLASS_NAME, "d4r55").text
                except:
                    username = "Utilisateur inconnu"
                try:
                    rating = (
                        review.find_element(By.CLASS_NAME, "kvMYJc")
                        .get_attribute("aria-label")
                        .split(" ")[0]
                    )
                except:
                    rating = "Non noté"
                try:
                    review_text = review.find_element(
                        By.CLASS_NAME, "wiI7pd"
                    ).text.strip()
                except:
                    review_text = ""
                try:
                    review_date = review.find_element(By.CLASS_NAME, "rsqaWe").text
                except:
                    review_date = "Date inconnue"
                if review_text:
                    reviews_data.append(
                        [
                            query,
                            branch_name,
                            address,
                            username,
                            rating,
                            review_date,
                            review_text,
                        ]
                    )
            driver.back()
            time.sleep(3)
    with open(CSV_FILENAME, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(
            ["City", "Branch Name", "Location", "User", "Rating", "Review Date", "Review Text"]
        )
        writer.writerows(reviews_data)
    print(f"Les avis ont été enregistrés dans {CSV_FILENAME}")
    driver.quit()

# Fonction d'insertion dans PostgreSQL
def insert_reviews():
    try:
        conn = psycopg2.connect(
            dbname="reviews_bank",
            user="bank_user",
            password="bank_user",
            host="localhost",
            port="5432",
        )
        cur = conn.cursor()
        create_table_query = """ CREATE TABLE IF NOT EXISTS Reviews (
            id SERIAL PRIMARY KEY,
            city VARCHAR(255),
            branch_name VARCHAR(255),
            location TEXT,
            user_b VARCHAR(255),
            rating VARCHAR(50),
            reviews_date VARCHAR(50),
            reviews_text TEXT
        );
        """
        cur.execute(create_table_query)
        conn.commit()
        with open(CSV_FILENAME, "r", encoding="utf_8") as file:
            reader = csv.reader(file)
            next(reader)
            query = """INSERT INTO Reviews (city, branch_name, location, user_b, rating, reviews_date, reviews_text) VALUES (%s, %s, %s, %s, %s, %s, %s)"""
            for row in reader:
                print(f"Insertion de la ligne : {row}")
                cur.execute(query, row)
            conn.commit()
            print("Les données ont été enregistrées")
    except Exception as e:
        print(f"Erreur dans l'insertion : {e}")
    finally:
        cur.close()
        conn.close()

# Fonction pour exécuter le script NLP
def run_python_script():
    os.system(f'python {PYTHON_SCRIPT_PATH}')

# Définition du DAG
with DAG(
    dag_id='pipline_reviews',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
) as dag:

    # Extraction
    scrape_task = PythonOperator(
        task_id="run_scraper",
        python_callable=run_scraper,
    )

    insert_task = PythonOperator(
        task_id="insert_reviews",
        python_callable=insert_reviews,
    )

    # Transformation avec DBT
    dbt_stg_reviews = BashOperator(
        task_id='dbt_stg_reviews',
        bash_command=f'cd {DBT_PATH}/models/staging && dbt run --select stg_reviews',
    )

    dbt_detect_language = BashOperator(
        task_id='dbt_detect_language',
        bash_command=f'cd {DBT_PATH}/models/staging && dbt run --select detect_language',
    )

    dbt_sentiment_analysis = BashOperator(
        task_id='dbt_sentiment_analysis',
        bash_command=f'cd {DBT_PATH}/models/staging && dbt run --select sentiment_analysis',
    )

    execute_nlp = PythonOperator(
        task_id='run_nlp',
        python_callable=run_python_script,
    )

    # Data Mart
    dbt_dim_bank = BashOperator(
        task_id='dbt_dim_bank',
        bash_command=f'cd {DBT_PATH} && dbt run --select dim_bank',
    )

    dbt_dim_branch = BashOperator(
        task_id='dbt_dim_branch',
        bash_command=f'cd {DBT_PATH} && dbt run --select dim_branch',
    )

    dbt_dim_location = BashOperator(
        task_id='dbt_dim_location',
        bash_command=f'cd {DBT_PATH} && dbt run --select dim_location',
    )

    dbt_dim_sentiment = BashOperator(
        task_id='dbt_dim_sentiment',
        bash_command=f'cd {DBT_PATH} && dbt run --select dim_sentiment',
    )

    dbt_fact_reviews = BashOperator(
        task_id='dbt_fact_reviews',
        bash_command=f'cd {DBT_PATH} && dbt run --select fact_reviews',
    )

    # Définition des dépendances
    scrape_task >> insert_task >> dbt_stg_reviews
    dbt_stg_reviews >> dbt_detect_language >> dbt_sentiment_analysis >> execute_nlp
    [dbt_dim_bank, dbt_dim_branch, dbt_dim_location, dbt_dim_sentiment] >> dbt_fact_reviews
