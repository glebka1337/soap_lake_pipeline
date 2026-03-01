"""
Zero-Touch Metabase Provisioning.
Waits for Metabase to be healthy, then runs /api/setup to create admin + ClickHouse DB.
Idempotent: skips if setup was already completed.
"""

import os
import time
import requests

METABASE_URL = os.environ.get("METABASE_URL", "http://metabase:3000")

# Admin credentials
ADMIN_EMAIL = os.environ.get("MB_ADMIN_EMAIL", "admin@paperstreet.com")
ADMIN_PASSWORD = os.environ.get("MB_ADMIN_PASSWORD", "project_mayhem_1999")
ADMIN_FIRST_NAME = "Tyler"
ADMIN_LAST_NAME = "Durden"

# ClickHouse connection
CH_HOST = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = int(os.environ.get("CLICKHOUSE_PORT", 8123))
CH_DB = os.environ.get("CLICKHOUSE_DB", "soap_lake")
CH_USER = os.environ.get("CLICKHOUSE_USER", "admin")
CH_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "soap_lake_admin")


def wait_for_metabase(timeout=180):
    """Poll Metabase health endpoint until it's ready."""
    print(f"Waiting for Metabase at {METABASE_URL}...")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = requests.get(f"{METABASE_URL}/api/health", timeout=5)
            if r.status_code == 200 and r.json().get("status") == "ok":
                print("Metabase is healthy!")
                return True
        except (requests.ConnectionError, requests.Timeout):
            pass
        print("  not ready yet, retrying in 5s...")
        time.sleep(5)
    raise TimeoutError("Metabase did not become healthy in time")


def check_setup_done():
    """Check if Metabase setup was already completed."""
    try:
        r = requests.get(f"{METABASE_URL}/api/session/properties", timeout=5)
        if r.status_code == 200:
            props = r.json()
            return props.get("has-user-setup", False)
    except Exception:
        pass
    return False


def run_setup():
    """Send the /api/setup payload to provision admin + ClickHouse DB."""
    # Get the setup token
    r = requests.get(f"{METABASE_URL}/api/session/properties", timeout=10)
    r.raise_for_status()
    setup_token = r.json().get("setup-token")

    if not setup_token:
        print("No setup token available — setup was likely already done.")
        return False

    payload = {
        "token": setup_token,
        "user": {
            "email": ADMIN_EMAIL,
            "password": ADMIN_PASSWORD,
            "first_name": ADMIN_FIRST_NAME,
            "last_name": ADMIN_LAST_NAME,
            "site_name": "Soap Lake Analytics",
        },
        "database": {
            "engine": "clickhouse",
            "name": "Soap Lake ClickHouse",
            "details": {
                "host": CH_HOST,
                "port": CH_PORT,
                "dbname": CH_DB,
                "user": CH_USER,
                "password": CH_PASSWORD,
                "ssl": False,
            },
        },
        "prefs": {
            "site_name": "Soap Lake Analytics",
            "site_locale": "en",
            "allow_tracking": False,
        },
    }

    print("Sending setup request to Metabase...")
    r = requests.post(f"{METABASE_URL}/api/setup", json=payload, timeout=30)

    if r.status_code == 200:
        print("Setup completed successfully!")
        print(f"  Admin: {ADMIN_EMAIL}")
        print(f"  Database: ClickHouse @ {CH_HOST}:{CH_PORT}/{CH_DB}")
        return True
    else:
        print(f"Setup failed: {r.status_code} — {r.text}")
        return False


if __name__ == "__main__":
    wait_for_metabase()

    if check_setup_done():
        print("Metabase setup already completed. Skipping.")
    else:
        run_setup()

    print("Done.")
