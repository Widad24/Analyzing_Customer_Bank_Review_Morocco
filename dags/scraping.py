
import requests
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import timedelta, datetime
import psycopg2
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from webdriver_manager.chrome import ChromeDriverManager
import time
import csv

# Arguments par défaut pour le DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email": ["test@insea.ac.ma"],
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}


# Fonction de scraping
def run_scraper():
    print("Démarrage du scraping...")

    # Configuration du WebDriver
    service = Service(ChromeDriverManager().install())
    driver = webdriver.Chrome(service=service)

    # Liste des recherches
    search_queries = ["Banque Agadir"]

    reviews_data = []  # Stockage des avis

    for query in search_queries:
        print(f"Scraping pour : {query}")
        url = f"https://www.google.com/maps/search/{query.replace(' ', '+')}/"
        driver.get(url)

        # Attendre que la liste des résultats se charge
        try:
            WebDriverWait(driver, 10).until(
                EC.presence_of_element_located((By.CLASS_NAME, "Nv2PK"))
            )
        except:
            print(f"Erreur de chargement de la page pour {query}")
            continue

        # Scroller pour charger plus de résultats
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

        # Récupération des banques affichées
        banks = driver.find_elements(By.CLASS_NAME, "Nv2PK")
        print(f"Nombre de banques trouvées : {len(banks)}")

        for i in range(len(banks)):
            banks = driver.find_elements(By.CLASS_NAME, "Nv2PK")  # Recharger la liste
            if i >= len(banks):
                break  # Éviter une erreur d'index si la liste change

            bank = banks[i]  # Sélection de l'élément actuel

            try:
                branch_name = bank.find_element(By.CLASS_NAME, "qBF1Pd").text
            except:
                branch_name = "Nom inconnu"

            try:
                address = bank.find_element(By.CSS_SELECTOR, ".W4Efsd > span:nth-child(2)").text.strip()
            except:
                address = "Adresse inconnue"

            print(f"Extraction des avis pour {branch_name} - {address}")

            # Cliquer sur la banque pour voir les avis
            try:
                bank.click()
                WebDriverWait(driver, 10).until(
                    EC.presence_of_element_located((By.CLASS_NAME, "m6QErb"))
                )
                time.sleep(2)
            except:
                print(f"Erreur en cliquant sur {branch_name}")
                continue

            # Défilement pour charger les avis
            try:
                scrollable_div = driver.find_element(By.CLASS_NAME, "m6QErb")
                for _ in range(10):
                    driver.execute_script("arguments[0].scrollTop = arguments[0].scrollHeight",scrollable_div)
                    time.sleep(2)
            except:
                print(f"Impossible de scroller les avis pour {branch_name}")

            # Récupération des avis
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

            # Revenir à la liste des banques
            driver.back()
            time.sleep(3)

    # Sauvegarde des résultats dans un CSV
    csv_filename = "Datawarehouse/Banques.csv"
    with open(csv_filename, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(
            ["City", "Branch Name", "Location", "User", "Rating", "Review Date", "Review Text"]
        )
        writer.writerows(reviews_data)

    print(f"Les avis ont été enregistrés dans {csv_filename}")
    driver.quit()


def insert_task():

    try:
        conn = psycopg2.connect(
            dbname="reviews_bank",
            user="bank_user",
            password="bank_user",
            host="localhost",
            port="5432",
        )
        cur = conn.cursor()
        # Création de la table si elle n'existe pas
        create_table_query = """ CREATE TABLE IF NOT EXISTS Reviews (
            id SERIAL PRIMARY KEY,
            city VARCHAR(255),
            branch_name VARCHAR(255),
            location TEXT,
            user_b VARCHAR(255),
            rating VARCHAR(50),
            reviews_date VARCHAR(50),
            bank_name varchar(255),
            reviews_text TEXT
        );
        """
        cur.execute(create_table_query)
        conn.commit()
        filename = "Datawarehouse/banque_reviews.csv"
        with open(filename, "r", encoding="utf_8") as file:
            reader = csv.reader(file)
            next(reader)
            query = """insert into Reviews (city, branch_name, location, user_b,rating, reviews_date, reviews_text,bank_name) values(%s,%s,%s,%s,%s,%s,%s,%s)"""
            for row in reader:
                print(f"Insertion de la ligne : {row}")
                cur.execute(query, row)
            conn.commit()
            print("les données sont enregistrés")

    except Exception as e:
        print(f"erreur dans insertion : {e}")
    finally:
        cur.close()
        conn.close()


# Définir le DAG
with DAG(
    "scraping",
    start_date=datetime(2024, 2, 16),
    schedule_interval=None,  # Exécution manuelle
    catchup=False,
    default_args=default_args,
) as dag:

    scrape_task = PythonOperator(
        task_id="run_scraper",
        python_callable=run_scraper,
        dag=dag,
    )
    insert_task = PythonOperator(
        task_id="insert_task",
        python_callable=insert_task,
        dag=dag,
    )

scrape_task >> insert_task
