"""Non-destructive live check using only the Streamlit app identity."""
from app_connection import get_connection, load_app_env, safe_error

ALLOWED = (
    "zomato.marts.fct_orders",
    "zomato.marts.dim_restaurant",
    "zomato.marts.mart_daily_city_revenune",
    "zomato.marts.mart_restaurant_performance",
    "zomato.marts.mart_delivery_sla",
    "zomato.marts.dim_customer_public",
    "zomato.staging.reviews_for_rag",
)
RESTRICTED = (
    ("zomato.marts.dim_customer", "email"),
    ("zomato.raw.users", "*"),
    ("zomato.raw.reviews", "*"),
    ("zomato.staging.stg_reviews", "*"),
)
PERMISSION_ERRORS = ("INSUFFICIENT_PERMISSIONS", "PERMISSION_DENIED", "42501")


def main():
    load_app_env()
    failures = []
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT current_user()")
            print("Connected identity:", cursor.fetchone()[0])
            for relation in ALLOWED:
                try:
                    cursor.execute(f"SELECT * FROM {relation} LIMIT 0")
                    print("PASS allowed:", relation)
                except Exception as exc:
                    failures.append(relation)
                    print("FAIL expected read access:", relation, safe_error(exc))
            for relation, column in RESTRICTED:
                try:
                    cursor.execute(f"SELECT {column} FROM {relation} LIMIT 0")
                except Exception as exc:
                    if any(marker in str(exc).upper() for marker in PERMISSION_ERRORS):
                        print("PASS denied:", relation)
                    else:
                        failures.append(relation)
                        print("INCONCLUSIVE; confirm object exists and inspect grants:", relation, safe_error(exc))
                else:
                    failures.append(relation)
                    print("FAIL unexpected read access:", relation)
    if failures:
        raise SystemExit("Access checks failed or were inconclusive; review identity and grants.")
    print("Read-access checks passed. Review effective write/ownership permissions separately.")


if __name__ == "__main__":
    main()
