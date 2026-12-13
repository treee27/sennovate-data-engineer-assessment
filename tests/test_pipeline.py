
import json
import sqlite3
from unittest.mock import Mock
import pipeline

from pipeline import (
    clean_record,
    init_db,
    save_assets,
    get_tenant_risk_summary,
)


def sample_asset():
    return {
        "asset_id": "ast-101",
        "name": "prod-ml-bucket",
        "tenant_id": "Tenant_A",
        "owner_id": "own-1",
        "provider": "AWS",
        "risk_score": "85",
        "metadata": {
            "region": "us-east-1",
            "api_key": "secret123",
            "contact_email": "alice@example.com",
            "raw_config": '{"secret_token": "hidden123"}',
        },
    }


def test_db_initializes_owners(tmp_path):
    conn = init_db(str(tmp_path / "test.db"))

    assert conn.execute(
        "SELECT COUNT(*) FROM asset_owners"
    ).fetchone()[0] == 3

    conn.close()


def test_clean_record_redacts_sensitive_data():
    cleaned = clean_record(sample_asset())
    metadata = json.loads(cleaned["raw_metadata"])

    assert metadata["api_key"] == "[REDACTED]"
    assert metadata["contact_email"] == "[REDACTED]"

    nested_config = json.loads(metadata["raw_config"])
    assert nested_config["secret_token"] == "[REDACTED]"

    assert cleaned["tenant_id"] == "tenant_a"
    assert cleaned["risk_score"] == 85


def test_clean_record_handles_null_metadata_and_risk():
    asset = sample_asset()
    asset["metadata"] = None
    asset["risk_score"] = None

    cleaned = clean_record(asset)

    assert cleaned["region"] is None
    assert cleaned["risk_score"] is None
    assert json.loads(cleaned["raw_metadata"]) == {}


def test_save_assets_is_idempotent(tmp_path):
    conn = init_db(str(tmp_path / "test.db"))

    first = clean_record(sample_asset())
    save_assets(conn, [first])

    updated_asset = sample_asset()
    updated_asset["risk_score"] = 92
    updated = clean_record(updated_asset)

    save_assets(conn, [updated])
    save_assets(conn, [updated])

    count = conn.execute(
        "SELECT COUNT(*) FROM cloud_assets"
    ).fetchone()[0]

    risk = conn.execute(
        "SELECT risk_score FROM cloud_assets WHERE asset_id = ?",
        ("ast-101",)
    ).fetchone()[0]

    assert count == 1
    assert risk == 92

    conn.close()


def test_risk_summary_joins_owner_correctly(tmp_path):
    conn = init_db(str(tmp_path / "test.db"))

    save_assets(conn, [clean_record(sample_asset())])

    summary = get_tenant_risk_summary(conn)

    assert summary == [("tenant_a", "Security", 1, 85.0)]

    conn.close()


def test_fetch_all_assets_paginates_dynamically(monkeypatch):
    pages = {
        1: {"data": [{"asset_id": "ast-1"}], "next_page": 2},
        2: {"data": [{"asset_id": "ast-2"}], "next_page": 3},
        3: {"data": [{"asset_id": "ast-3"}], "next_page": None},
    }

    requested_pages = []

    def fake_fetch_page(url, page):
        requested_pages.append(page)
        return pages[page]

    monkeypatch.setattr(pipeline, "fetch_page", fake_fetch_page)

    records = pipeline.fetch_all_assets("http://mock/assets")

    assert requested_pages == [1, 2, 3]
    assert [r["asset_id"] for r in records] == [
        "ast-1", "ast-2", "ast-3"
    ]


def test_fetch_page_retries_429(monkeypatch):
    rate_limited = Mock(
        status_code=429,
        headers={"Retry-After": "0"}
    )

    success = Mock(
        status_code=200,
        headers={},
        json=Mock(return_value={"data": []})
    )

    monkeypatch.setattr(
        pipeline.requests,
        "get",
        Mock(side_effect=[rate_limited, success])
    )

    sleep_mock = Mock()
    monkeypatch.setattr(pipeline.time, "sleep", sleep_mock)

    result = pipeline.fetch_page("http://mock/assets", 2)

    assert result == {"data": []}
    assert sleep_mock.call_count == 1
    assert sleep_mock.call_args.args[0] == 0


def test_fetch_page_retries_500(monkeypatch):
    server_error = Mock(status_code=500, headers={})

    success = Mock(
        status_code=200,
        headers={},
        json=Mock(return_value={"data": []})
    )

    monkeypatch.setattr(
        pipeline.requests,
        "get",
        Mock(side_effect=[server_error, success])
    )

    sleep_mock = Mock()
    monkeypatch.setattr(pipeline.time, "sleep", sleep_mock)

    result = pipeline.fetch_page("http://mock/assets", 3)

    assert result == {"data": []}
    assert sleep_mock.call_count == 1
    assert sleep_mock.call_args.args[0] == 1
