import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any, cast

import httpx

from dataops.features.ingestion import (
    CheckReportFn,
    DateRange,
    GenerateReportFn,
    GetReportDataFn,
    ReportStatus,
    ReportType,
)
from dataops.shared.config import AppSettings
from dataops.shared.result import DomainError, Err, Ok, Result


def make_reports_api(
    client: httpx.AsyncClient,
    settings: AppSettings,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    now: Callable[[], float] = time.monotonic,
) -> tuple[GenerateReportFn, CheckReportFn, GetReportDataFn]:
    lock = asyncio.Lock()
    cached_token: str | None = None
    expires_at: float = 0.0

    async def get_token(force_refresh: bool = False) -> Result[str, DomainError]:
        nonlocal cached_token, expires_at
        async with lock:
            if not force_refresh and cached_token and now() < expires_at:
                return Ok(cached_token)

            client_secret = settings.api_client_secret.get_secret_value()
            jwt_key = settings.api_jwt_key.get_secret_value()
            if not all((settings.api_url, settings.api_client_id, client_secret, jwt_key)):
                return Err(
                    DomainError(
                        "AUTH_FAILED",
                        "credenciais da API ausentes: preencha API_URL, API_CLIENT_ID, "
                        "API_CLIENT_SECRET e API_JWT_KEY no .env ou configure CREDENTIALS_FILE",
                    )
                )

            body = {
                "resource": "get_access_token",
                "credentials": {
                    "grant_type": "client_credentials",
                    "client_id": settings.api_client_id,
                    "client_secret": client_secret,
                    "jwt_key": jwt_key,
                },
            }
            try:
                resp = await client.post(settings.api_url, json=body)
            except httpx.HTTPError as err:
                return Err(DomainError("AUTH_FAILED", f"erro de rede no auth: {err}"))

            if resp.status_code != 200:
                return Err(
                    DomainError(
                        "AUTH_FAILED", f"auth falhou ({resp.status_code})", resp.status_code
                    )
                )

            data: dict[str, Any] = resp.json()
            token = str(data.get("access_token", ""))
            ttl = int(data.get("expires_in", 3600))
            if not token:
                return Err(DomainError("AUTH_FAILED", "access_token vazio na resposta"))

            # margem de 60s para nao usar token perto de expirar no asyncio.gather
            cached_token = token
            expires_at = now() + max(0, ttl - 60)
            return Ok(token)

    async def post_authed(payload: dict[str, Any]) -> Result[Any, DomainError]:
        refreshed = False
        retries = 0
        accepted_retries = 0

        while True:
            match await get_token(force_refresh=refreshed):
                case Err() as err:
                    return err
                case Ok(token):
                    pass

            # a API exige access_token tambem no body JSON (somente header retorna 401)
            body = {**payload, "access_token": token}
            headers = {"Authorization": f"Bearer {token}"}

            try:
                resp = await client.post(settings.api_url, json=body, headers=headers)
            except httpx.HTTPError as err:
                if retries < 3:
                    retries += 1
                    await sleep(1.0 * (2 ** (retries - 1)))
                    continue
                return Err(DomainError("EXTERNAL_API_ERROR", f"erro de rede: {err}"))

            if resp.status_code == 200:
                return Ok(resp.json())

            if resp.status_code == 401 and not refreshed:
                refreshed = True
                continue

            if resp.status_code == 401:
                return Err(DomainError("AUTH_FAILED", "não autorizado após renovar token", 401))

            if resp.status_code == 202:
                if accepted_retries < 5:
                    accepted_retries += 1
                    await sleep(2.0 * accepted_retries)
                    continue
                return Err(
                    DomainError("REPORT_TIMEOUT", "relatório ainda em processamento (202)", 202)
                )

            if resp.status_code == 404:
                return Err(DomainError("NOT_FOUND", "recurso não encontrado na API", 404))

            if resp.status_code in (429, 500, 502, 503, 504) and retries < 3:
                retries += 1
                await sleep(1.0 * (2 ** (retries - 1)))
                continue

            return Err(
                DomainError(
                    "EXTERNAL_API_ERROR",
                    f"API retornou HTTP {resp.status_code}",
                    resp.status_code,
                )
            )

    async def generate_report(window: DateRange) -> Result[str, DomainError]:
        payload = {
            "resource": "generate_report",
            "period": {"start": window.start.isoformat(), "end": window.end.isoformat()},
        }
        match await post_authed(payload):
            case Err() as err:
                return err
            case Ok(raw) if isinstance(raw, dict):
                data = cast(dict[str, Any], raw)
                pid = str(data.get("process_id", "")).strip()
                if not pid:
                    return Err(DomainError("EXTERNAL_API_ERROR", "process_id ausente na resposta"))
                return Ok(pid)
            case Ok():
                return Err(
                    DomainError("EXTERNAL_API_ERROR", "resposta inválida no generate_report")
                )

    async def check_report(process_id: str) -> Result[ReportStatus, DomainError]:
        match await post_authed({"resource": "check_report", "process_id": process_id}):
            case Err() as err:
                return err
            case Ok(raw) if isinstance(raw, dict):
                body = cast(dict[str, Any], raw)
                return Ok(
                    ReportStatus(
                        created_at=str(body.get("created_at", "")),
                        ready=bool(body.get("ready", False)),
                    )
                )
            case Ok():
                return Err(DomainError("EXTERNAL_API_ERROR", "resposta inválida no check_report"))

    async def get_report_data(process_id: str, report_type: ReportType) -> Result[Any, DomainError]:
        payload = {
            "resource": "get_data",
            "process_id": process_id,
            "report_type": report_type,
        }
        return await post_authed(payload)

    return generate_report, check_report, get_report_data
