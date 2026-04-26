FROM apache/airflow:2.10.5-python3.11

# librdkafka must be installed as root before switching to the airflow user.
USER airflow

COPY docker/airflow/requirements.txt /airflow-extra-requirements.txt
RUN pip install --no-cache-dir -r /airflow-extra-requirements.txt

# Copy pipeline source code into the Airflow home directory.
# The DAG file imports from these packages:
#   from ingestion.firms_batch import run_firms_batch
#   from transformations.t1_clustering import run_clustering
# They must be importable from inside the Airflow container.
COPY --chown=airflow:root ingestion/       /opt/airflow/ingestion/
COPY --chown=airflow:root transformations/ /opt/airflow/transformations/
COPY --chown=airflow:root utils/           /opt/airflow/utils/
