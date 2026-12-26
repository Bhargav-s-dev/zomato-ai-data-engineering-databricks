"""Offline authentication regression tests: no warehouse or Gemini calls."""
import os
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ai"))
from app_connection import app_auth_config, get_connection, safe_error


class AppConnectionTests(unittest.TestCase):
    base = {"DATABRICKS_HOST": "https://workspace.example/", "DATABRICKS_HTTP_PATH": "/sql/example"}

    def test_pipeline_token_is_not_a_fallback(self):
        with patch.dict(os.environ, dict(self.base, DATABRICKS_TOKEN="writer"), clear=True):
            with self.assertRaisesRegex(ValueError, "APP_DATABRICKS_CLIENT_ID"):
                app_auth_config()
            os.environ["APP_DATABRICKS_AUTH_MODE"] = "pat"
            with self.assertRaisesRegex(ValueError, "APP_DATABRICKS_TOKEN"):
                app_auth_config()

    def test_rejects_same_writer_token(self):
        values = dict(self.base, APP_DATABRICKS_AUTH_MODE="pat", APP_DATABRICKS_TOKEN="writer", DATABRICKS_TOKEN="writer")
        with patch.dict(os.environ, values, clear=True):
            with self.assertRaisesRegex(ValueError, "separate"):
                app_auth_config()

    def test_pat_connection_uses_reader_token(self):
        values = dict(self.base, APP_DATABRICKS_AUTH_MODE="pat", APP_DATABRICKS_TOKEN="reader")
        sql = types.SimpleNamespace(connect=lambda **kwargs: kwargs)
        databricks = types.ModuleType("databricks")
        databricks.sql = sql
        with patch.dict(os.environ, values, clear=True), patch.dict(sys.modules, {"databricks": databricks}):
            result = get_connection(schema="staging")
            self.assertEqual(result["access_token"], "reader")
            self.assertEqual(result["server_hostname"], "workspace.example")
            self.assertEqual(result["schema"], "staging")
            self.assertNotIn("credentials_provider", result)

    def test_oauth_uses_sdk_and_no_writer_token(self):
        values = dict(self.base, APP_DATABRICKS_CLIENT_ID="app-id", APP_DATABRICKS_CLIENT_SECRET="app-secret", DATABRICKS_TOKEN="writer")
        databricks = types.ModuleType("databricks")
        databricks.sql = types.SimpleNamespace(connect=lambda **kwargs: kwargs)
        core = types.ModuleType("databricks.sdk.core")
        core.Config = lambda **kwargs: kwargs
        core.oauth_service_principal = lambda config: config
        modules = {"databricks": databricks, "databricks.sdk": types.ModuleType("databricks.sdk"), "databricks.sdk.core": core}
        with patch.dict(os.environ, values, clear=True), patch.dict(sys.modules, modules):
            result = get_connection()
            self.assertNotIn("access_token", result)
            self.assertNotIn("client_secret", result)
            config = result["credentials_provider"]()
            self.assertEqual(config["client_id"], "app-id")
            self.assertEqual(config["auth_type"], "oauth-m2m")

    def test_redacts_reader_credentials(self):
        values = {"APP_DATABRICKS_CLIENT_SECRET": "client-secret", "APP_DATABRICKS_TOKEN": "reader-token", "GOOGLE_API_KEY": "gemini-secret"}
        with patch.dict(os.environ, values, clear=True):
            message = safe_error(RuntimeError("client-secret reader-token gemini-secret"))
            self.assertEqual(message.count("[redacted]"), 3)

    def test_invalid_auth_mode_fails(self):
        with patch.dict(os.environ, dict(self.base, APP_DATABRICKS_AUTH_MODE="writer"), clear=True):
            with self.assertRaisesRegex(ValueError, "oauth or pat"):
                app_auth_config()


if __name__ == "__main__":
    unittest.main()
