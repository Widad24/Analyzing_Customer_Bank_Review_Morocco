# Analyzing Customer Reviews of Bank Agencies in Morocco using a Modern Data Stack</h1>

## Overview
This project implements a comprehensive data pipeline to collect, process, and analyze customer reviews of bank agencies in Morocco from Google Maps. Using a modern data stack, we build an end-to-end solution that performs sentiment analysis, topic modeling, and branch performance evaluation to extract actionable business insights.
## Use Case Description
Banks in Morocco receive substantial customer feedback through Google Maps reviews. This unstructured, decentralized data contains valuable insights about customer sentiment, service quality, and improvement opportunities. Our solution automates the collection and analysis process to deliver data-driven insights for strategic decision-making.
## Architecture
The project follows a layered ELT architecture designed for scalability and maintainability:
- **Data Sources**: Google Maps reviews via web scraping or API
**Staging Layer**: Raw data ingestion into PostgreSQL
Transformation Layer: DBT models for data cleaning and enrichment
**Data Warehouse**: Star schema optimized for analytics
Visualization Layer: Interactive dashboards in Apache Superset
```mermaid
graph LR
    A[Google Maps Reviews] --> B[Web Scraping]
    B --> C[PostgreSQL Staging]
    C --> D[DBT Transformations]
    D --> E[Star Schema DW]
    E --> F[Superset Dashboards]
```
## Technology Stack
| Component       | Technology              | Purpose                        |
|----------------|--------------------------|---------------------------------|
| Database        | PostgreSQL 14+           | Data warehouse and staging     |
| Orchestration   | Apache Airflow 2.6+      | Pipeline automation            |
| Transformation  | DBT                      | Data modeling and cleaning     |
| Scraping        | Selenium + ChromeDriver  | Web data extraction            |
| Visualization   | Looker Studio         | Interactive dashboards         |
| Management      | pgAdmin4                 | Database administration        |
## Data Model
The data warehouse implements a Star Schema for optimal analytical performance:
**Fact Table: fact_reviews**
- review_id (PK): Unique review identifier
- bank_id (FK): Links to dim_bank
- branch_id (FK): Links to dim_branch
- location_id (FK): Links to dim_location
- sentiment_id (FK): Links to dim_sentiment
- review_date: Review publication date
- rating: Numerical rating (1-5 stars)
- review_text: Original review content
- topic_label: Extracted topic classification

**Dimension Tables**
***dim_bank***
bank_id (PK), bank_name

***dim_branch***
branch_id (PK), branch_name, bank_id (FK)

***dim_location***
location_id (PK), city, location

***dim_sentiment***
sentiment_id (PK), sentiment_category, sentiment_score
## Installation & Setup
### Prerequisites
- Python 3.8+
- PostgreSQL 14+
- Chrome browser + ChromeDriver
### 1. Clone Repository
```bash
git clone https://github.com/<your-repo>/bank-reviews-analysis.git
cd bank-reviews-analysis
```
### 2. Python Environment
```bash
source venv/bin/activate  
pip install -r requirements.txt
```
### 3. Apache Airflow
- Initialize Airflow : 
```bash
airflow db init
```
- Start Airflow :
```bash
airflow webserver 
airflow scheduler
```
### 4. Database Setup
```bash
# Connect to postgresql
sudo -u postgres psql 
# Create PostgreSQL database
CREATE DATABASE reviews_bank;
#Create user and grant all privilliges
CREATE USER bank_user WITH PASSWORD 'bank_user';
ALTER DATABASE reviews_bank OWNER TO bank_user;
GRANT ALL PRIVILEGES ON DATABASE reviews_bank TO bank_user;
```
Then update airflow.cfg with PostgreSQL connection
### 5. ChromeDriver
Download ChromeDriver matching your Chrome version and ensure it's in your PATH.
## Usage
### Data Pipeline Execution
**Complete Pipeline:**
```bash
airflow dags trigger pipeline_dag
```
**Individual Components:**
1. Run Data Collection
```bash
airflow dags trigger scraping_bank_reviews
```
2. Transform Data

You can run each DBT model individually using:
```bash
dbt run --select < nom_modele >
#par exemple 
dbt run --select sentiment_analysis
```
Or you can execute all transformation models automatically through an Airflow DAG that orchestrates the entire pipeline:

```bash
airflow dags trigger transformation_dag
```
3. Data Modeling 
```bash
airflow dags trigger dataMart_dag
```
## ETL Pipeline Details
### Extract
**Source:** Google Maps reviews for Moroccan bank branches
**Method:** Selenium web scraping with ChromeDriver
**Frequency:** Daily/Weekly via Airflow scheduling
**Format:** Raw data stored in CSV format
### Transform (DBT Models)
**Data Cleaning:** Remove duplicates, handle missing values
**Text Normalization:** Lowercase conversion, punctuation removal, stop word filtering
**Sentiment Analysis:** NLP-based classification (Positive/Negative/Neutral)
**Topic Modeling:** Latent Dirichlet Allocation (LDA) for topic extraction
### Load
**Staging Tables:** Raw data ingestion into PostgreSQL
**Data Warehouse:** Transformed data in Star Schema format
**Quality Checks:** Data validation and integrity constraints
### Key Features
**Automated Data Collection:** Scheduled scraping of Google Maps reviews
**Advanced Analytics:** Sentiment analysis and topic modeling using NLP
**Scalable Architecture:** Modular design supporting growing data volumes
**Interactive Dashboards:** Real-time insights through Superset visualizations
**Data Quality:** Comprehensive cleaning and validation processes
## Dashboard Insights
The Superset dashboards provide:
- **Sentiment Trends:** Time-series analysis of customer satisfaction
- **Topic Analysis:** Most discussed themes in customer feedback
- **Branch Rankings:** Performance comparison across locations
Geographic Insights: Regional patterns in customer experience
## Project Structure
## Troubleshooting
### Common Issues:
- **ChromeDriver Version Mismatch:** Ensure ChromeDriver matches your Chrome browser version
- **Database Connection:** Verify PostgreSQL credentials in Airflow connections


























