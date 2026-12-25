"""Zomato Databricks batch data pipeline."""

from datetime import datetime

from airflow.providers.databricks.operators.databricks_sql import (
    DatabricksSqlOperator,
)
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


# =====================================================
# Configuration
# =====================================================

DBT = "/opt/airflow/dbt_venv/bin/dbt"
DBT_PROJECT = "/opt/airflow/dbt/zomato_ai_pipeline_dtbks"
S3_BASE = "s3://zomato-pipeline-bhargavdev/raw"


# =====================================================
# Reusable COPY INTO query generator
# =====================================================

def copy_query(table, folder, columns, header="true", mode="FAILFAST"):
    skip_rows = "'skipRows' = '1'," if header == "false" else ""

    return f'''
        COPY INTO zomato.raw.{table}
        FROM (
            SELECT {columns}
            FROM '{S3_BASE}/{folder}/'
        )
        FILEFORMAT = CSV
        PATTERN = '*.csv'
        FORMAT_OPTIONS (
            'header' = '{header}',
            {skip_rows}
            'inferSchema' = 'false',
            'delimiter' = ',',
            'quote' = '"',
            'escape' = '"',
            'nullValue' = '',
            'mode' = '{mode}'
        )
    '''.strip()


# =====================================================
# Databricks SQL Queries
# =====================================================

COPY_RAW = [
    "USE CATALOG zomato",
    "USE SCHEMA raw",

    # 1. RESTAURANTS
    copy_query(
        "restaurants",
        "restaurant",
        """
        _c0  AS _idx,
        _c1  AS id,
        _c2  AS name,
        _c3  AS city,
        _c4  AS rating,
        _c5  AS rating_count,
        _c6  AS cost,
        _c7  AS cuisine,
        _c8  AS lic_no,
        _c9  AS link,
        _c10 AS address,
        _c11 AS menu
        """,
        header="false",
        mode="DROPMALFORMED",
    ),

    # 2. USERS
    copy_query(
        "users",
        "users",
        """
        _c0  AS _idx,
        _c1  AS user_id,
        _c2  AS name,
        _c3  AS email,
        _c4  AS password,
        _c5  AS age,
        _c6  AS gender,
        _c7  AS marital_status,
        _c8  AS occupation,
        _c9  AS monthly_income,
        _c10 AS education,
        _c11 AS family_size
        """,
        header="false",
        mode="DROPMALFORMED",
    ),

    # 3. FOOD
    copy_query(
        "food",
        "food",
        """
        _c0 AS _idx,
        _c1 AS f_id,
        _c2 AS item,
        _c3 AS veg_or_non_veg
        """,
        header="false",
        mode="PERMISSIVE",
    ),

    # 4. MENU
    copy_query(
        "menu",
        "menu",
        """
        _c0 AS _idx,
        _c1 AS menu_id,
        _c2 AS r_id,
        _c3 AS f_id,
        _c4 AS cuisine,
        _c5 AS price
        """,
        header="false",
        mode="DROPMALFORMED",
    ),

    # 5. ORDERS
    copy_query(
        "orders",
        "orders",
        """
        CAST(order_id AS BIGINT) AS order_id,
        CAST(order_timestamp AS TIMESTAMP_NTZ) AS order_timestamp,
        CAST(order_date AS DATE) AS order_date,
        CAST(user_id AS BIGINT) AS user_id,
        CAST(r_id AS BIGINT) AS r_id,
        restaurant_city,
        cuisine,
        CAST(items_count AS INT) AS items_count,
        CAST(sales_qty AS INT) AS sales_qty,
        CAST(subtotal AS DECIMAL(18,2)) AS subtotal,
        CAST(discount AS DECIMAL(18,2)) AS discount,
        CAST(delivery_fee AS DECIMAL(18,2)) AS delivery_fee,
        CAST(gst AS DECIMAL(18,2)) AS gst,
        CAST(sales_amount AS DECIMAL(18,2)) AS sales_amount,
        currency,
        payment_method,
        order_status,
        CAST(customer_rating AS DECIMAL(3,2)) AS customer_rating,
        CAST(CAST(delivery_time_min AS DOUBLE) AS INT) AS delivery_time_min
        """,
    ),

    # 6. ORDER ITEMS
    copy_query(
        "order_items",
        "order_items",
        """
        CAST(order_item_id AS BIGINT) AS order_item_id,
        CAST(order_id AS BIGINT) AS order_id,
        CAST(r_id AS BIGINT) AS r_id,
        CAST(f_id AS STRING) AS f_id,
        CAST(price AS DECIMAL(18,2)) AS price,
        CAST(quantity AS INT) AS quantity,
        CAST(line_amount AS DECIMAL(18,2)) AS line_amount
        """,
    ),

    # 7. REVIEWS
    copy_query(
        "reviews",
        "reviews",
        """
        CAST(review_id AS BIGINT) AS review_id,
        CAST(order_id AS BIGINT) AS order_id,
        CAST(user_id AS BIGINT) AS user_id,
        CAST(restaurant_id AS BIGINT) AS restaurant_id,
        CAST(rating AS DECIMAL(3,2)) AS rating,
        comment,
        CAST(review_date AS DATE) AS review_date
        """,
    ),
]


# =====================================================
# Airflow DAG
# =====================================================

with DAG(
    dag_id="zomato_batch",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["zomato", "dbt", "databricks"],
    doc_md=__doc__,
) as dag:

    # =================================================
    # TASK 1: Load S3 files into Databricks RAW tables
    # =================================================

    reload_raw = DatabricksSqlOperator(
        task_id="reload_raw",
        databricks_conn_id="databricks_default",
        sql=COPY_RAW,
        split_statements=False,
        do_xcom_push=False,
    )

    # =================================================
    # TASK 2: Execute core dbt models and tests
    # =================================================

    dbt_build_core = BashOperator(
        task_id="dbt_build_core",
        bash_command=(
            f"{DBT} build "
            f"--exclude tag:ai "
            f"--project-dir {DBT_PROJECT} "
            f"--profiles-dir {DBT_PROJECT}"
        ),
    )

    # =================================================
    # TASK 3: Enrich reviews using AI script
    # =================================================

    enrich_reviews = BashOperator(
        task_id="enrich_reviews",
        bash_command="python /opt/airflow/ai/enrich_reviews.py",
    )

    # =================================================
    # TASK 4: Execute AI dbt models and tests
    # =================================================

    dbt_build_ai = BashOperator(
        task_id="dbt_build_ai",
        bash_command=(
            f"{DBT} build "
            f"--select tag:ai "
            f"--project-dir {DBT_PROJECT} "
            f"--profiles-dir {DBT_PROJECT}"
        ),
    )

    # =================================================
    # TASK DEPENDENCIES
    # =================================================

    reload_raw >> dbt_build_core >> enrich_reviews >> dbt_build_ai
