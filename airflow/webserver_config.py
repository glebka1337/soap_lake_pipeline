"""
Custom Airflow webserver config.
Uses filesystem-based sessions to avoid the flask-session 0.5.0
SQLAlchemy datetime bug (naive vs offset-aware comparison).
"""
import os

SECRET_KEY = os.environ.get("AIRFLOW__WEBSERVER__SECRET_KEY", "project_mayhem_super_secret_key_1999")

SESSION_TYPE = "filesystem"
SESSION_FILE_DIR = "/tmp/airflow_sessions"
SESSION_PERMANENT = True
SESSION_USE_SIGNER = True

os.makedirs(SESSION_FILE_DIR, exist_ok=True)
