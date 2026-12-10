import json
import os
from datetime import date, timedelta
from pathlib import Path
from uuid import uuid4

import httpx
import polars as pl
import respx
from pydantic import SecretStr

from dataops.features.ingestion import DateRange
from dataops.infra.reports_api import make_reports_api
from dataops.main import create_app, run_pipeline
from dataops.shared.config import AppSettings
from dataops.shared.result import Err, Ok

API_URL = "https://fake-api.local/reports"
DSN = os.getenv("TEST_DATABASE_URL", "postgresql://dataops:dataops@localhost:5433/dataops")

SAMPLE_REPORTS = {
    "transactions": {
        "tx-1": {
            "date": "2026-11-03 18:06:48",
            "user_data": {
                "city": "São Paulo",
                "state": "SP",
                "email": "segredo@test.com",
                "name": "Maria",
            },
        }
    },
    "products": [
        {
            "transaction_id": "tx-1",
            "products": [
                {
                    "SKU": "SKU-1",
                    "description": "Tênis",
                    "color": "Preto",
                    "product_price": "296.28",
                    "quantity": 1,
                }
            ],
        }
    ],
    "media_performance": [
        {
            "date": "2026-11-03",
            "platform": "Meta",
            "campaign_name": "Meta_Search_Leads_Aud1_SP",
            "clicks": 80,
            "impressions": 1500,
            "cost": 210.40,
        }
    ],
}


def make_settings(data_dir: Path) -> AppSettings:
    return AppSettings(
        api_url=API_URL,
        api_client_id="cid",
        api_client_secret=SecretStr("secret"),
        api_jwt_key=SecretStr("jwt"),
        database_url=DSN,
        data_dir=data_dir,
        poll_timeout_seconds=10,
    )


async def no_sleep(_: float):
    pass


@respx.mock
async def test_api_401_refresh_and_202_retry(tmp_path: Path):
    tokens = iter(["tok-1", "tok-2"])
    gen_calls = 0
    data_calls = 0

    def fake_api(req: httpx.Request) -> httpx.Response:
        nonlocal gen_calls, data_calls
        body = json.loads(req.content)

        match body["resource"]:
            case "get_access_token":
                return httpx.Response(200, json={"access_token": next(tokens), "expires_in": 3600})
            case "generate_report":
                gen_calls += 1
                if gen_calls == 1:
                    return httpx.Response(401)
                assert body["access_token"] == "tok-2"
                return httpx.Response(200, json={"process_id": "pid-ok"})
            case "get_data":
                data_calls += 1
                if data_calls == 1:
                    return httpx.Response(202, json="report not ready")
                return httpx.Response(200, json=[])
            case _:
                return httpx.Response(400)

    respx.post(API_URL).mock(side_effect=fake_api)

    async with httpx.AsyncClient() as client:
        generate, _, get_data = make_reports_api(client, make_settings(tmp_path), sleep=no_sleep)

        gen = await generate(DateRange(date(2026, 11, 1), date(2026, 11, 10)))
        assert isinstance(gen, Ok) and gen.value == "pid-ok"

        data = await get_data("pid-ok", "products")
        assert isinstance(data, Ok) and data_calls == 2


@respx.mock
async def test_pipeline_end_to_end(tmp_path: Path):
    run_id = f"e2e-{uuid4().hex[:8]}"

    def fake_api(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        match body["resource"]:
            case "get_access_token":
                return httpx.Response(200, json={"access_token": "tok-e2e", "expires_in": 3600})
            case "generate_report":
                return httpx.Response(200, json={"process_id": run_id})
            case "check_report":
                return httpx.Response(200, json={"created_at": "2026-12-09", "ready": True})
            case "get_data":
                return httpx.Response(200, json=SAMPLE_REPORTS[body["report_type"]])
            case _:
                return httpx.Response(400)

    respx.post(API_URL).mock(side_effect=fake_api)

    async with httpx.AsyncClient() as client:
        res = await run_pipeline(
            make_settings(tmp_path),
            start=date(2026, 10, 26),
            end=date(2026, 12, 9),
            http_client=client,
        )

    assert isinstance(res, Ok)

    bronze_tx = (tmp_path / "bronze" / run_id / "transactions.json").read_text(encoding="utf-8")
    assert "segredo@test.com" not in bronze_tx

    tx_csv = pl.read_csv(tmp_path / "gold" / run_id / "transactions_products.csv")
    assert tx_csv.height == 1
    assert tx_csv["date"].to_list() == ["03/11/2026"]

    plan_csv = pl.read_csv(tmp_path / "gold" / run_id / "planejado_vs_realizado.csv")
    assert plan_csv.height == 450


async def test_api_missing_credentials_returns_auth_failed(tmp_path: Path):
    empty_settings = AppSettings(
        api_url="",
        api_client_id="",
        api_client_secret=SecretStr(""),
        api_jwt_key=SecretStr(""),
        credentials_file=None,
        database_url=DSN,
        data_dir=tmp_path,
    )
    async with httpx.AsyncClient() as client:
        generate, _, _ = make_reports_api(client, empty_settings, sleep=no_sleep)
        res = await generate(DateRange(date(2026, 11, 1), date(2026, 11, 10)))
    assert isinstance(res, Err) and res.error.code == "AUTH_FAILED"


@respx.mock
async def test_fastapi_http_routes(tmp_path: Path):
    run_id = f"http-{uuid4().hex[:8]}"

    def fake_api(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        match body["resource"]:
            case "get_access_token":
                return httpx.Response(200, json={"access_token": "tok-http", "expires_in": 3600})
            case "generate_report":
                return httpx.Response(200, json={"process_id": run_id})
            case "check_report":
                return httpx.Response(200, json={"created_at": "2026-12-10", "ready": True})
            case "get_data":
                return httpx.Response(200, json=SAMPLE_REPORTS[body["report_type"]])
            case _:
                return httpx.Response(400)

    respx.route(host="test").pass_through()
    respx.post(API_URL).mock(side_effect=fake_api)

    app = create_app(make_settings(tmp_path))
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        health = await client.get("/health")
        assert health.status_code == 200 and health.json() == {"status": "ok"}

        missing = await client.get("/v1/artifacts/nao-existe")
        assert missing.status_code == 404

        today = date.today()
        bad_win = await client.post(
            "/v1/pipelines/run",
            json={"start": (today - timedelta(days=90)).isoformat(), "end": today.isoformat()},
        )
        assert bad_win.status_code == 400

        run_resp = await client.post("/v1/pipelines/run", json={})
        assert run_resp.status_code == 200
        assert run_resp.json()["process_id"] == run_id

        artifacts = await client.get(f"/v1/artifacts/{run_id}")
        assert artifacts.status_code == 200
        body = artifacts.json()
        assert body["rows"]["transactions_products"] == 1
        assert "transactions_products" in body["artifacts"]

        traversal = await client.get("/v1/artifacts/foo..bar")
        assert traversal.status_code == 422
