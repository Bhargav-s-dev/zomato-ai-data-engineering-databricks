"""Databricks authentication for the read-only Streamlit applications.

Never use the pipeline's DATABRICKS_TOKEN here. Unity Catalog grants, not
this module or SQL parsing, are the actual authorization boundary.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

APP_ENV = Path(__file__).resolve().parent / ".env.apps"
SECRET_NAMES = (
    "GOOGLE_API_KEY", "DATABRICKS_TOKEN",
    "APP_DATABRICKS_TOKEN", "APP_DATABRICKS_CLIENT_SECRET",
)


def load_app_env():
    # Deliberately do not load ai/.env (the local enrichment configuration).
    load_dotenv(APP_ENV, override=False)


def require_env(name):
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"Set {name} in ai/.env.apps or the app environment.")
    return value


def app_auth_config():
    host = require_env("DATABRICKS_HOST")
    host = host.removeprefix("https://").removeprefix("http://").rstrip("/")
    if not host or "/" in host:
        raise ValueError("DATABRICKS_HOST must be a workspace hostname.")
    http_path = require_env("DATABRICKS_HTTP_PATH")
    mode = os.getenv("APP_DATABRICKS_AUTH_MODE", "oauth").strip().lower()
    config = {"server_hostname": host, "http_path": http_path}
    if mode == "oauth":
        config["client_id"] = require_env("APP_DATABRICKS_CLIENT_ID")
        config["client_secret"] = require_env("APP_DATABRICKS_CLIENT_SECRET")
    elif mode == "pat":
        token = require_env("APP_DATABRICKS_TOKEN")
        if token == os.getenv("DATABRICKS_TOKEN", "").strip():
            raise ValueError("Use a separate, restricted reader identity; not the pipeline token.")
        config["access_token"] = token
    else:
        raise ValueError("APP_DATABRICKS_AUTH_MODE must be oauth or pat.")
    return mode, config


def get_connection(catalog="zomato", schema="marts"):
    mode, config = app_auth_config()
    from databricks import sql

    if mode == "oauth":
        try:
            from databricks.sdk.core import Config, oauth_service_principal
        except ImportError as exc:
            raise RuntimeError(
                "OAuth needs databricks-sdk. Use uv run --with databricks-sdk to launch the app."
            ) from exc

        client_id = config.pop("client_id")
        client_secret = config.pop("client_secret")

        def credential_provider():
            return oauth_service_principal(Config(
                host=f"https://{config['server_hostname']}",
                client_id=client_id,
                client_secret=client_secret,
                auth_type="oauth-m2m",
            ))

        config["credentials_provider"] = credential_provider

    return sql.connect(catalog=catalog, schema=schema, **config)


def safe_error(exc, limit=800):
    message = str(exc)
    for name in SECRET_NAMES:
        secret = os.getenv(name)
        if secret:
            message = message.replace(secret, "[redacted]")
    return f"{type(exc).__name__}: {message[:limit]}"
