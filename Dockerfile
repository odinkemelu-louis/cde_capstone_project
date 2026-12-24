ARG AIRFLOW_IMAGE=apache/airflow:3.4.1-python3.13

FROM ${AIRFLOW_IMAGE}

USER airflow

COPY --chown=airflow:root dags/ /opt/airflow/dags/
COPY --chown=airflow:root script/ /opt/airflow/scripts/
#COPY --chown=airflow:root dbt_project/ /opt/airflow/dbt_project/

WORKDIR /opt/airflow