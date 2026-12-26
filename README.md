# Zomato data pipeline with Databricks and Google Gemini

This project loads seven food delivery datasets from Amazon S3 into Delta Lake on Databricks. Apache Airflow schedules a daily batch in Docker, dbt builds and tests the analytics models, and Google Gemini classifies customer reviews.

Two Streamlit apps answer different kinds of questions.

- **“Which cities generate the most revenue?”** The [SQL app](ai/text_to_sql.py) turns the question into a query for you to review and run on Databricks.
- **“What went wrong with deliveries?”** The [review app](ai/rag_chat.py) retrieves relevant comments and cites the reviews behind its answer.

[Architecture](#architecture) · [Data models](#data-models) · [Repository](#repository) · [Local setup](#local-setup) · [Run the apps](#run-the-apps) · [Verification](#verification)

## Architecture

```mermaid
flowchart TD
    S3["Amazon S3 · 7 CSV datasets"] -->|COPY INTO| RAW["Databricks Delta · zomato.raw"]
    RAW -->|dbt| STG["zomato.staging · 7 staging models"]
    STG -->|dbt| MARTS["zomato.marts · core analytics"]
    RAW -->|Review comments| AI["Gemini · review classification"]
    AI -->|Structured labels| LABELS["zomato.ai · enriched reviews"]
    LABELS -->|dbt| INSIGHTS["mart_review_insights"]
    STG -->|reviews_for_rag| CACHE["Parquet index · up to 60 reviews"]
    CACHE -->|Similarity search| RAG["Streamlit · review search"]
    MARTS -->|Approved tables| SQL["Streamlit · text-to-SQL"]
    classDef lake fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
    classDef model fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef app fill:#dcfce7,stroke:#15803d,color:#14532d
    class RAW,STG,MARTS,LABELS,INSIGHTS lake
    class AI,CACHE model
    class RAG,SQL app
```

### Daily workflow

The [`zomato_batch` DAG](airflow/dags/zomato_batch.py) runs on Airflow 3 with `LocalExecutor`. PostgreSQL stores Airflow metadata. Databricks executes the analytical SQL. The Streamlit apps run independently of the schedule.

| Airflow task | What it does |
| --- | --- |
| `reload_raw` | Runs Databricks SQL to load CSV files from S3 into `zomato.raw`. |
| `dbt_build_core` | Runs `dbt build --exclude tag:ai` to build and test the core models. |
| `enrich_reviews` | Sends a small batch of pending reviews to Gemini and saves successful classifications in `zomato.ai`. |
| `dbt_build_ai` | Runs `dbt build --select tag:ai` to update review analytics. |

The two dbt builds let the core analytics finish before the Gemini task starts. If classification fails, the core marts are still available. Check the enrichment task log before retrying because successful reviews may already have been saved.

## Data models

The project follows a medallion architecture. Bronze holds the raw Delta tables. Silver prepares each source in its own [staging model](zomato_ai_pipeline_dtbks/models/staging/). Gold contains [four dimensions, two facts, and four business marts](zomato_ai_pipeline_dtbks/models/marts/).

| Business question | dbt model |
| --- | --- |
| How do delivered revenue and order volume vary by city and day? | [`mart_daily_city_revenune`](zomato_ai_pipeline_dtbks/models/marts/mart_daily_city_revenune.sql) |
| Which restaurants generate the most revenue? | [`mart_restaurant_performance`](zomato_ai_pipeline_dtbks/models/marts/mart_restaurant_performance.sql) |
| Where and when do deliveries run late? | [`mart_delivery_sla`](zomato_ai_pipeline_dtbks/models/marts/mart_delivery_sla.sql) |
| Which topics and sentiments appear in classified reviews? | [`mart_review_insights`](zomato_ai_pipeline_dtbks/models/marts/mart_review_insights.sql) |

**Order grain matters.** Use [`fct_orders`](zomato_ai_pipeline_dtbks/models/marts/fct_orders.sql) for order-level metrics and [`fact_order_items`](zomato_ai_pipeline_dtbks/models/marts/fact_order_items.sql) for item quantities and line amounts. An order with three items produces three rows after a direct join. Summing the order total across those rows would triple its revenue.

The four dimensions are `dim_customer`, `dim_restaurant`, `dim_food`, and `dim_date`. The project defines gross merchandise value (GMV) as revenue from delivered orders.

## How the AI features use data

| Feature | Input and scope | Output |
| --- | --- | --- |
| [Review enrichment](ai/enrich_reviews.py) | Up to 5 pending reviews per run | Sentiment label, sentiment score, topic, and key issue |
| [Review search](ai/rag_chat.py) | A repeatable sample of up to 60 nonblank comments from `zomato.staging.reviews_for_rag` | A Gemini answer with source reviews, cities, ratings, and similarity scores |
| [Text-to-SQL](ai/text_to_sql.py) | A question and the column names and types of approved marts | A SQL preview, a result table, and a bar chart for suitable results |

The review app implements retrieval-augmented generation (RAG). It embeds batches of 32 comments with `gemini-embedding-001` and saves the 768-dimensional vectors to Parquet after each batch. Refreshes reuse vectors when both the review ID and comment are unchanged. NumPy ranks the indexed comments by cosine similarity. By default, Gemini receives the five closest matches to answer a question.

The 60-review search sample is independent of the enrichment batch. A handful of retrieved comments can illustrate a complaint. To measure how often it occurs, aggregate the classified reviews and report how many reviews have been classified.

## Repository

```text
├── airflow/
│   ├── dags/zomato_batch.py           # Daily workflow and ingestion SQL
│   ├── docker-compose.yml             # Airflow services and PostgreSQL
│   └── Dockerfile                     # Airflow dependencies and a separate dbt environment
├── zomato_ai_pipeline_dtbks/
│   ├── dbt_project.yml
│   ├── macros/generate_schema_name.sql
│   └── models/
│       ├── source/                    # Raw source declarations
│       ├── staging/                   # Seven staging models and AI source declaration
│       └── marts/                     # Dimensions, facts and business marts
├── ai/
│   ├── app_connection.py              # Dedicated reader authentication
│   ├── enrich_reviews.py
│   ├── rag_chat.py
│   └── text_to_sql.py
├── databricks/                        # Reader access setup and SQL grants
├── tests/                             # Offline authentication tests
├── pyproject.toml
├── uv.lock
└── requirements.txt
```

## Local setup

The commands below use PowerShell from the repository root. You need Python 3.12, [uv](https://docs.astral.sh/uv/), Docker with Compose, an S3 bucket, a Unity Catalog workspace with a Databricks SQL warehouse, and a Google Gemini API key.

### 1. Prepare S3 and Databricks

1. Upload the [source CSVs](#dataset-and-credits) under `s3://<bucket>/raw/`. Use one folder per dataset. The DAG maps `restaurant/` to the `restaurants` table. The remaining folders are `users/`, `food/`, `menu/`, `orders/`, `order_items/`, and `reviews/`.
2. Configure a [Unity Catalog storage credential and external location](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3) for your S3 prefix. Update the S3 base path in the DAG to match your bucket.
3. Prepare the `zomato` catalog and the `raw`, `staging`, `marts`, and `ai` schemas. Create the seven raw Delta tables with columns and types matching the DAG's load queries. Cloud infrastructure and raw table creation are manual prerequisites.
4. Give the pipeline identity warehouse access, permission to read the S3 location, and the required permissions on the target schemas. The dbt identity can inherit its grants from a Databricks group.

[Databricks COPY INTO](https://docs.databricks.com/aws/en/sql/language-manual/delta-copy-into) skips files it has already loaded by default. Give new batches unique filenames. The same business records in a second file can still produce duplicate rows.

### 2. Configure the local environment

From a fresh clone, install the locked Python dependencies and check the app imports.

```powershell
uv sync --locked
uv run python -c "from databricks import sql; from google import genai; import streamlit, sqlglot, pandas, numpy, pyarrow, dotenv"
```

If a dependency is missing from the lockfile, install it in the project environment before launching the apps. The package names for the connectors are `databricks-sql-connector` and `google-genai`.

Create `ai/.env` for local review enrichment only; the Streamlit apps use a separate read-only identity and `ai/.env.apps`. Use the warehouse's server hostname without the `https://` prefix.

```dotenv
DATABRICKS_HOST=<workspace-hostname>
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<warehouse-id>
DATABRICKS_TOKEN=<databricks-token>
GOOGLE_API_KEY=<gemini-api-key>
GEMINI_MODEL=gemini-3.5-flash-lite
SAMPLE_N=5
```

For the scheduled pipeline, create `airflow/.env` with the Databricks and Gemini settings used by [Docker Compose](airflow/docker-compose.yml). Set `AIRFLOW_JWT_SECRET` to a shared, random value for the Airflow services. Generate it locally and keep it private.

```powershell
uv run python -c "import secrets; print(secrets.token_urlsafe(48))"
```

Check that `databricks_default` points to the intended SQL warehouse. The [Dockerfile](airflow/Dockerfile) installs dbt in a separate virtual environment. Updating the local Python environment does not change the packages in the scheduler image.

### 3. Configure dbt

Create `zomato_ai_pipeline_dtbks/profiles.yml` locally. Replace `YOUR_PROFILE_NAME` with the exact `profile` value in [dbt_project.yml](zomato_ai_pipeline_dtbks/dbt_project.yml). The DAG uses the mounted project directory for both `--project-dir` and `--profiles-dir`.

```yaml
YOUR_PROFILE_NAME:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: zomato
      schema: staging
      host: "{{ env_var('DATABRICKS_HOST') }}"
      http_path: "{{ env_var('DATABRICKS_HTTP_PATH') }}"
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      threads: 2
```

Review the project's [schema naming macro](zomato_ai_pipeline_dtbks/macros/generate_schema_name.sql) if dbt builds models outside the expected schemas.

### 4. Start Airflow

```powershell
Set-Location airflow
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

Once the API server and scheduler are running, open [Airflow](http://localhost:8080), enable `zomato_batch`, and trigger a run. Inspect the logs for each task. To check the dbt connection inside the scheduler, run the following from `airflow/`.

```powershell
$dbtProject = "/opt/airflow/dbt/zomato_ai_pipeline_dtbks"
docker compose exec scheduler /opt/airflow/dbt_venv/bin/dbt debug --project-dir $dbtProject --profiles-dir $dbtProject
```

## Run the apps

**Required first:** follow the [read-only Databricks setup](databricks/README.md) to create your reader identity, warehouse permission, restricted views, grants and `ai/.env.apps`. Verify access before launching. The following commands use the preferred OAuth mode; omit `--with databricks-sdk` only when using a separate restricted reader PAT.

Open two new terminals at the repository root. Run one app in each terminal. Indexing the first 60 reviews sends the sampled text to the Gemini embedding API and can incur charges.

**Review search** · [localhost:8501](http://localhost:8501)

```powershell
uv run --with databricks-sdk streamlit run ai/rag_chat.py --server.port 8501
```

Select **Build / refresh index** after the staging models are ready. Try *What do customers say about late deliveries?* Inspect the cited reviews and use the optional city filter to narrow the search.

**Text-to-SQL** · [localhost:8503](http://localhost:8503)

```powershell
uv run --with databricks-sdk streamlit run ai/text_to_sql.py --server.port 8503
```

Select **Load / refresh table schema**, ask *Which cuisine has the most orders?*, then select **Generate SQL**. Review the query before choosing **Run validated query**. SQLGlot checks the query structure and allowed tables. The app caps the result at 100 rows. An aggregate can still scan all matching records.

> **Credentials and data privacy**
>
> Use read-only Databricks access for interactive queries. The apps authenticate separately with a reader service principal (or a separate restricted reader PAT) and query only approved relations. The original customer dimension is not exposed to the SQL application. Keep all credential files, `profiles.yml`, raw data, and cached review text out of Git. Use review text approved for processing by Gemini. The SQL app sends the question and schema metadata to Gemini and displays query results locally.

## Verification

After the first batch, run these checks in the Databricks SQL editor.

```sql
-- Confirm the expected business marts exist.
SHOW TABLES IN zomato.marts;

-- An order-level fact should return no rows here.
SELECT order_id, COUNT(*) AS rows_per_order
FROM zomato.marts.fct_orders
GROUP BY order_id
HAVING order_id IS NULL OR COUNT(*) > 1
LIMIT 10;

-- Check the fields the review search app reads.
SELECT review_id, city, rating, comment
FROM zomato.staging.stg_reviews
WHERE comment IS NOT NULL AND TRIM(comment) <> ''
LIMIT 5;
```

Review the dbt checks defined in [staging](zomato_ai_pipeline_dtbks/models/staging/properties.yml) and [marts](zomato_ai_pipeline_dtbks/models/marts/properties.yml) alongside the Airflow task logs.

Run the SQL validator's local examples from the repository root with `uv run python ai/text_to_sql.py --self-test`. They require no warehouse or Gemini calls.

| Symptom | What to check |
| --- | --- |
| Airflow API server is unhealthy | From `airflow/`, run `docker compose ps -a` and `docker compose logs --tail=100 apiserver`. Check PostgreSQL and the initialization task first. |
| `HttpRetryOptions` is missing | Check the `google-genai` version inside the scheduler with `docker compose exec scheduler python -m pip show google-genai`. Rebuild the image after changing dependencies. |
| A mart is missing from the SQL app | Compare the physical Databricks name with `APPROVED_TABLES`, check permissions, and refresh the schema. |
| Review search still shows older data | Refresh the index after the staging build. The app reuses the local Parquet cache between runs. |

## Dataset and credits

This implementation adapts the [original Zomato project walkthrough](https://youtu.be/kYwaNMQ3XT8) for Databricks and Google Gemini. The [original dataset and project slides](https://drive.google.com/drive/folders/1FEnGWMHhHzzTUCZOw1-YnH2v3DMuM-rs?usp=sharing) are hosted separately.
