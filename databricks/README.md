# Read-only Streamlit access

Airflow, dbt and review enrichment keep their existing writer credentials.
Both Streamlit apps use a separate reader identity and do not load `ai/.env`.
The code does not enforce identity privileges on its own: Unity Catalog does.

## 1. Prepare Databricks

1. As a workspace admin, open Settings → Identity and access. Create the group
   `zomato_app_readers` and a separate service principal (for example,
   `zomato_streamlit`). Add that principal to the reader group, not the dbt
   group, and do not give it admin rights or ownership.
2. Give the group or service principal CAN USE on the existing SQL warehouse
   and the workspace/SQL access entitlements needed for that warehouse.
3. If your Free Edition workspace does not allow service principals, a
   separate non-admin user with a personal access token can be used **only**
   if you can configure and verify equivalent restricted privileges. A second
   PAT created by your existing writer user is not a substitute for a reader
   identity. If neither is possible, don't claim the app is read-only.
4. Ensure core dbt models exist, then run [app_read_access.sql](app_read_access.sql)
   as a catalog owner in Databricks SQL. These are manually managed serving
   views, not daily dbt models. Recheck access after dbt replaces its tables;
   rerun the script if grants have been lost. View owners must retain access
   to their underlying relations.

Do not grant SELECT on entire schemas or catalogs, MODIFY, CREATE TABLE,
MANAGE, ownership or wider rights to the reader. Check grants on the
catalog, schemas, tables, views and all other groups inherited by the reader.
Grants are additive. The script does not revoke pre-existing broader grants.

The customer view exposes customer_id and age_segment only (IDs are still
pseudonymous, not anonymous). The RAG view exposes review_id, city, rating and
comment. Review text may contain personal data: use approved/synthetic or
appropriately redacted reviews before sending text to Gemini.

## 2. Configure the app locally

From the repository root:

```powershell
Copy-Item ai/.env.apps.example ai/.env.apps
```

Fill in the actual workspace hostname, SQL warehouse HTTP path and Gemini API
key in the new file. Never commit or share it. For OAuth (preferred), generate
the service principal's OAuth secret in its Secrets tab, enter its application
ID and secret, and retain `APP_DATABRICKS_AUTH_MODE=oauth`. The Python SDK is
needed for OAuth. The existing lockfile is unchanged: use uv's additional
dependency option to run with the SDK, or run `uv add databricks-sdk` locally
if you want to record this optional dependency permanently.

```powershell
uv run --with databricks-sdk python ai/verify_app_access.py
uv run --with databricks-sdk streamlit run ai/rag_chat.py --server.port 8501
uv run --with databricks-sdk streamlit run ai/text_to_sql.py --server.port 8503
```

For the separate reader user's PAT alternative only, set
`APP_DATABRICKS_AUTH_MODE=pat` and `APP_DATABRICKS_TOKEN`, and omit
`--with databricks-sdk` from the three commands. Never use the writer's token.
These steps require a real reader identity and cannot be performed from GitHub.

## 3. Verify before use

The verification script runs only zero-row SELECTs: permitted relations should
succeed, and original customer details and raw/staging tables should return an
explicit permission failure. A missing object or unrecognized failure is
inconclusive. Check that the reported current_user() is the intended reader,
and inspect its effective grants (including inherited ones) in Catalog Explorer
or with SHOW GRANTS. Confirm there are no write or ownership privileges. Never
test with destructive commands on real data.

Run the offline regression tests:

```powershell
uv run python -m unittest discover -s tests -v
uv run python ai/text_to_sql.py --self-test
```

The local RAG index stores review text and embeddings. Keep it private; remove
old caches when the data source, permissions or identity changes. These local
apps are not a multi-tenant security boundary; run them under a separate OS
identity/secret store if deploying them alongside a privileged pipeline.

References:
- [Unity Catalog privileges](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference)
- [Databricks SQL Connector authentication](https://docs.databricks.com/aws/en/dev-tools/python-sql-connector)
- [Service principal OAuth](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m)
- [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
