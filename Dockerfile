FROM apache/airflow:2.10.5-python3.10

ENV PYTHONPATH="/opt/airflow:${PYTHONPATH}"

USER root
COPY requirements.txt /requirements.txt
RUN chown airflow:root /requirements.txt

USER airflow
RUN pip install --no-cache-dir -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.10.txt"
