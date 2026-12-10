from dataclasses import dataclass
from typing import Literal

type ErrorCode = Literal[
    "INVALID_WINDOW",
    "VALIDATION_ERROR",
    "AUTH_FAILED",
    "REPORT_TIMEOUT",
    "EXTERNAL_API_ERROR",
    "TOTALS_MISMATCH",
    "NOT_FOUND",
    "INFRA_ERROR",
]


@dataclass(frozen=True, slots=True)
class DomainError:
    code: ErrorCode
    message: str
    status_code: int | None = None


@dataclass(frozen=True, slots=True)
class Ok[T]:
    value: T


@dataclass(frozen=True, slots=True)
class Err[E]:
    error: E


type Result[T, E] = Ok[T] | Err[E]
