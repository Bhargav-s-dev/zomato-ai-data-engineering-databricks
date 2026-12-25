FROM apache/airflow:3.0.3

# Install Databricks and Gemini dependencies
RUN pip install --no-cache-dir \
    "apache-airflow==3.0.3" \
    "apache-airflow-providers-databricks==7.7.5" \
    "apache-airflow-providers-fab==2.4.4" \
    "google-genai==3.12.0" \
    databricks-sql-connector

# Install dbt in a separate virtual environment
RUN python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install \
    --no-cache-dir dbt-databricks