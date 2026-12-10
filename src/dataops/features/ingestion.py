import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Literal, cast

from dataops.shared.result import DomainError, Err, Ok, Result

MAX_WINDOW_DAYS = 60


@dataclass(frozen=True, slots=True)
class DateRange:
    start: date
    end: date


def report_window(
    today: date,
    start: date | None = None,
    end: date | None = None,
    planned_start: date | None = None,
) -> Result[DateRange, DomainError]:
    end_date = end or today
    if end_date > today:
        return Err(DomainError("INVALID_WINDOW", "a data final não pode estar no futuro"))

    earliest = end_date - timedelta(days=MAX_WINDOW_DAYS - 1)
    if start is not None:
        start_date = start
    elif planned_start is not None:
        # limita ao teto de 60 dias quando o planejado ficar mais antigo que a janela da API
        start_date = max(planned_start, earliest)
    else:
        start_date = earliest

    if start_date > end_date:
        return Err(
            DomainError("INVALID_WINDOW", "a data de inicio não pode estar apos a data final")
        )
    # contagem inclusiva: a API limita a consulta a no maximo 60 dias
    days = (end_date - start_date).days + 1
    if days > MAX_WINDOW_DAYS:
        return Err(
            DomainError("INVALID_WINDOW", f"janela tem {days} dias, maximo é {MAX_WINDOW_DAYS}")
        )
    return Ok(DateRange(start=start_date, end=end_date))


@dataclass(frozen=True, slots=True)
class MediaRow:
    date: date
    platform: str
    campaign_name: str
    clicks: int
    impressions: int
    cost: Decimal


def parse_media_rows(raw_rows: list[dict[str, Any]]) -> Result[tuple[MediaRow, ...], DomainError]:
    rows: list[MediaRow] = []

    for i, item in enumerate(raw_rows):
        try:
            # taxonomia esperada: origem_formato_objetivo_audiencia_regiao
            campaign = str(item["campaign_name"]).strip()
            parts = [p.strip() for p in campaign.split("_")]
            if len(parts) != 5 or any(not p for p in parts):
                return Err(
                    DomainError(
                        "VALIDATION_ERROR",
                        f"linha {i}: campaign_name fora do padrão de 5 partes ({campaign!r})",
                    )
                )

            rows.append(
                MediaRow(
                    date=date.fromisoformat(str(item["date"])),
                    platform=str(item["platform"]).strip(),
                    campaign_name=campaign,
                    clicks=int(item["clicks"]),
                    impressions=int(item["impressions"]),
                    cost=Decimal(str(item["cost"])),
                )
            )
        except (KeyError, TypeError, ValueError, InvalidOperation) as err:
            return Err(DomainError("VALIDATION_ERROR", f"linha {i}: dados invalidos ({err})"))
    return Ok(tuple(rows))


type ReportType = Literal["transactions", "products", "media_performance"]


@dataclass(frozen=True, slots=True)
class ReportStatus:
    created_at: str
    ready: bool


@dataclass(frozen=True, slots=True)
class ReportData:
    process_id: str
    transactions: dict[str, Any]
    products: list[dict[str, Any]]
    media: tuple[MediaRow, ...]


type GenerateReportFn = Callable[[DateRange], Awaitable[Result[str, DomainError]]]
type CheckReportFn = Callable[[str], Awaitable[Result[ReportStatus, DomainError]]]
type GetReportDataFn = Callable[[str, ReportType], Awaitable[Result[Any, DomainError]]]


async def collect_reports(
    check_report: CheckReportFn,
    get_report_data: GetReportDataFn,
    process_id: str,
    timeout: float = 420.0,
    wait_start: float = 5.0,
    wait_max: float = 15.0,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    now: Callable[[], float] = time.monotonic,
) -> Result[ReportData, DomainError]:
    deadline = now() + timeout
    wait = wait_start

    while True:
        status_res = await check_report(process_id)
        match status_res:
            case Err() as err:
                return err
            case Ok(status) if status.ready:
                break
            case Ok():
                remaining = deadline - now()
                if remaining <= 0:
                    return Err(
                        DomainError(
                            "REPORT_TIMEOUT", f"relatório {process_id} expirou após {timeout}s"
                        )
                    )
                await sleep(min(wait, remaining))
                wait = min(wait_max, wait * 1.5)

    tx_res, prod_res, media_res = await asyncio.gather(
        get_report_data(process_id, "transactions"),
        get_report_data(process_id, "products"),
        get_report_data(process_id, "media_performance"),
    )

    match (tx_res, prod_res, media_res):
        case (Err() as err, _, _) | (_, Err() as err, _) | (_, _, Err() as err):
            return err
        case (Ok(tx), Ok(prods), Ok(raw_media)):
            if (
                not isinstance(tx, dict)
                or not isinstance(prods, list)
                or not isinstance(raw_media, list)
            ):
                return Err(DomainError("VALIDATION_ERROR", "formato inesperado no payload da API"))
            tx_data = cast(dict[str, Any], tx)
            prod_data = cast(list[dict[str, Any]], prods)
            media_raw = cast(list[dict[str, Any]], raw_media)

            match parse_media_rows(media_raw):
                case Err() as err:
                    return err
                case Ok(media):
                    return Ok(
                        ReportData(
                            process_id=process_id,
                            transactions=tx_data,
                            products=prod_data,
                            media=media,
                        )
                    )
