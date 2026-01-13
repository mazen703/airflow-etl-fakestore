🚀 End-to-End ETL Pipeline with Apache Airflow & Docker

This project demonstrates a production-ready Data Engineering pipeline that extracts product data from an external API, transforms it using Python (Pandas), and loads it into a PostgreSQL Data Warehouse. The entire environment is containerized using Docker for seamless deployment and scalability.
🏗 Architecture Overview

The project follows a Two-Tier Database Architecture:

    Airflow Metadata DB: Stores DAG states, task logs, and configurations.

    PostgreSQL Data Warehouse (DW): A separate instance used as the target destination for the processed data.

Workflow:

    Extract: Fetching JSON data from the FakeStore API.

    Transform: Data cleaning, column mapping, and null-handling using Pandas.

    Load: Bulk inserting processed records into the target PostgreSQL table using PostgresHook.

🛠 Tech Stack

    Orchestration: Apache Airflow 2.10+

    Containerization: Docker & Docker Compose

    Language: Python 3.12

    Data Processing: Pandas

    Database: PostgreSQL 15/16

    Database Management: pgAdmin 4

📂 Project Structure
Plaintext

.
├── dags/
│   └── etl_fakestore_pipeline.py  # Main ETL Logic
├── logs/                          # Airflow execution logs
├── plugins/                       # Custom Airflow plugins
├── Dockerfile                     # Custom image for Python dependencies
├── docker-compose.yaml            # Multi-container orchestration
├── requirements.txt               # Python libraries (Pandas, Requests, etc.)
└── .env                           # Environment variables & secrets

🚀 Getting Started
1. Prerequisites

    Docker & Docker Compose installed.

    Python 3.x (for local testing).

2. Setup Environment

Clone the repository and create a .env file in the root directory:
Bash

AIRFLOW_UID=50000
DEST_DB_USER=myuser
DEST_DB_PASSWORD=mypassword
DEST_DB_NAME=destination_db

3. Build & Launch

Build the custom Airflow image (with Pandas/Requests) and start the services:
Bash

docker compose build
docker compose up airflow-init
docker compose up -d

4. Accessing the Services

    Airflow UI: http://localhost:8080 (User: airflow / Pass: airflow)
    Target DB (External Access): localhost:5433

📊  Pipeline Logic

    Idempotency: The pipeline uses a TRUNCATE strategy in the create_table task to ensure that re-running the DAG doesn't result in duplicate primary key violations.

    Error Handling: Implemented response.raise_for_status() for API calls and PostgresHook for secure database transactions.