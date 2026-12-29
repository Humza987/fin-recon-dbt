FROM apache/airflow:2.10.2-python3.11

USER airflow

# Install dbt-databricks (includes databricks-sql-connector) once at image build time
RUN pip install --no-cache-dir dbt-databricks
