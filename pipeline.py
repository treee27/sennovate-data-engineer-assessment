
import json
import sqlite3
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests

API_BASE_URL = "http://127.0.0.1:8000/api/v1/assets"
DB_PATH = "assets.db"
REQUEST_TIMEOUT = 10
MAX_RETRIES = 5

SENSITIVE_FIELDS = {
    "api_key",
    "contact_email",
    "secret_token",
}


def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS asset_owners (
            owner_id TEXT PRIMARY KEY,
            owner_name TEXT NOT NULL,
            department TEXT NOT NULL
        )
    """)

    cur.executemany("""
        INSERT OR IGNORE INTO asset_owners
        (owner_id, owner_name, department)
        VALUES (?, ?, ?)
    """, [
        ("own-1", "Alice Sharma", "Security"),
        ("own-2", "Bob Verma", "Data Platform"),
        ("own-3", "Charlie Rao", "AI Engineering"),
    ])

    cur.execute("""
        CREATE TABLE IF NOT EXISTS cloud_assets (
            asset_id TEXT PRIMARY KEY,
            name TEXT,
            tenant_id TEXT,
            owner_id TEXT,
            provider TEXT,
            risk_score INTEGER,
            region TEXT,
            raw_metadata TEXT
        )
    """)

    conn.commit()
    return conn


def retry_delay(response) -> float:
    """Read Retry-After as seconds or an HTTP date."""
    value = response.headers.get("Retry-After", "1")

    try:
        return max(0, float(value))
    except (ValueError, TypeError):
        try:
            retry_at = parsedate_to_datetime(value)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)

            return max(
                0,
                (retry_at - datetime.now(timezone.utc)).total_seconds()
            )
        except (ValueError, TypeError, OverflowError):
            return 1.0


def fetch_page(url: str, page: int) -> dict:
    """Fetch one API page with retries for rate limits and server errors."""
    for attempt in range(MAX_RETRIES):
        response = requests.get(
            url,
            params={"page": page},
            timeout=REQUEST_TIMEOUT,
        )

        if response.status_code == 429:
            time.sleep(retry_delay(response))
            continue

        if response.status_code in {500, 502, 503, 504}:
            if attempt == MAX_RETRIES - 1:
                response.raise_for_status()

            time.sleep(2 ** attempt)
            continue

        response.raise_for_status()
        return response.json()

    raise requests.exceptions.RetryError(
        f"Could not fetch page {page} after {MAX_RETRIES} attempts"
    )


def fetch_all_assets(base_url: str = API_BASE_URL) -> list[dict]:
    """Dynamically fetch every page returned by the API."""
    all_records = []
    page = 1
    visited_pages = set()

    while page is not None:
        if page in visited_pages:
            raise ValueError(f"Pagination loop detected at page {page}")

        visited_pages.add(page)
        payload = fetch_page(base_url, page)

        all_records.extend(payload.get("data", []))
        page = payload.get("next_page")

    return all_records


def scrub_sensitive_data(value):
    """Recursively redact sensitive keys, including JSON strings."""
    if isinstance(value, dict):
        cleaned = {}

        for key, item in value.items():
            if key.lower() in SENSITIVE_FIELDS:
                cleaned[key] = "[REDACTED]"
            else:
                cleaned[key] = scrub_sensitive_data(item)

        return cleaned

    if isinstance(value, list):
        return [scrub_sensitive_data(item) for item in value]

    # The mock API contains JSON encoded inside raw_config.
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (ValueError, TypeError):
            return value

        if isinstance(parsed, (dict, list)):
            return json.dumps(scrub_sensitive_data(parsed))

    return value


def clean_record(raw: dict) -> dict:
    """Normalize asset fields and remove sensitive metadata."""
    metadata = raw.get("metadata")

    if not isinstance(metadata, dict):
        metadata = {}

    safe_metadata = scrub_sensitive_data(metadata)

    raw_risk_score = raw.get("risk_score")

    try:
        risk_score = (
            int(raw_risk_score)
            if raw_risk_score is not None and str(raw_risk_score).strip()
            else None
        )
    except (ValueError, TypeError):
        risk_score = None

    return {
        "asset_id": raw["asset_id"],
        "name": raw["name"],
        "tenant_id": str(raw["tenant_id"]).strip().lower(),
        "owner_id": raw["owner_id"],
        "provider": raw["provider"],
        "risk_score": risk_score,
        "region": safe_metadata.get("region"),
        "raw_metadata": json.dumps(safe_metadata),
    }


def save_assets(conn: sqlite3.Connection, records: list[dict]) -> None:
    """Insert assets or update existing records using their asset ID."""
    query = """
        INSERT INTO cloud_assets (
            asset_id, name, tenant_id, owner_id,
            provider, risk_score, region, raw_metadata
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(asset_id) DO UPDATE SET
            name = excluded.name,
            tenant_id = excluded.tenant_id,
            owner_id = excluded.owner_id,
            provider = excluded.provider,
            risk_score = excluded.risk_score,
            region = excluded.region,
            raw_metadata = excluded.raw_metadata
    """

    values = [
        (
            record["asset_id"],
            record["name"],
            record["tenant_id"],
            record["owner_id"],
            record["provider"],
            record["risk_score"],
            record["region"],
            record["raw_metadata"],
        )
        for record in records
    ]

    with conn:
        conn.executemany(query, values)


def get_tenant_risk_summary(conn: sqlite3.Connection) -> list[tuple]:
    """Summarize asset risk by tenant and owner department."""
    cur = conn.cursor()

    cur.execute("""
        SELECT
            a.tenant_id,
            o.department,
            COUNT(a.asset_id),
            ROUND(AVG(a.risk_score), 2)
        FROM cloud_assets a
        JOIN asset_owners o ON a.owner_id = o.owner_id
        GROUP BY a.tenant_id, o.department
        ORDER BY a.tenant_id, o.department
    """)

    return cur.fetchall()


def run_pipeline(
    db_path: str = DB_PATH,
    base_url: str = API_BASE_URL
) -> None:
    conn = init_db(db_path)

    try:
        records = fetch_all_assets(base_url)
        cleaned_records = [clean_record(record) for record in records]
        save_assets(conn, cleaned_records)
    finally:
        conn.close()


if __name__ == "__main__":
    run_pipeline()
    print("Pipeline finished.")
