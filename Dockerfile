FROM apache/airflow:2.10.4

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir --default-timeout=1000 -r /requirements.txt