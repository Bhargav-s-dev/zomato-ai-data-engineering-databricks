-- Run manually with an authorized catalog owner after core dbt models exist.
-- First create zomato_app_readers and a separate read-only app identity.
-- This script is intentionally NOT part of the daily Airflow DAG.
-- Check that the reader has no wider inherited privileges or ownership;
-- these grants are additive and do not remove privileges granted elsewhere.

CREATE OR REPLACE VIEW zomato.marts.dim_customer_public AS
SELECT customer_id, age_segment
FROM zomato.marts.dim_customer;

CREATE OR REPLACE VIEW zomato.staging.reviews_for_rag AS
SELECT review_id, city, rating, comment
FROM zomato.staging.stg_reviews;

GRANT USE CATALOG ON CATALOG zomato TO `zomato_app_readers`;
GRANT USE SCHEMA ON SCHEMA zomato.marts TO `zomato_app_readers`;
GRANT USE SCHEMA ON SCHEMA zomato.staging TO `zomato_app_readers`;

GRANT SELECT ON TABLE zomato.marts.fct_orders TO `zomato_app_readers`;
GRANT SELECT ON TABLE zomato.marts.dim_restaurant TO `zomato_app_readers`;
GRANT SELECT ON TABLE zomato.marts.mart_daily_city_revenune TO `zomato_app_readers`;
GRANT SELECT ON TABLE zomato.marts.mart_restaurant_performance TO `zomato_app_readers`;
GRANT SELECT ON TABLE zomato.marts.mart_delivery_sla TO `zomato_app_readers`;
GRANT SELECT ON VIEW zomato.marts.dim_customer_public TO `zomato_app_readers`;
GRANT SELECT ON VIEW zomato.staging.reviews_for_rag TO `zomato_app_readers`;

-- Do not grant SELECT on the entire catalog or schema.
-- Do not grant access to raw tables or the original customer dimension.
-- A SQL warehouse administrator must separately grant CAN USE on the warehouse.
