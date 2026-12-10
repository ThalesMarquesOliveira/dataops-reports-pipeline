from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal, TypeIs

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


def is_ok[T, E](result: Result[T, E]) -> TypeIs[Ok[T]]:
    return isinstance(result, Ok)


def map_result[T, U, E](result: Result[T, E], fn: Callable[[T], U]) -> Result[U, E]:
    match result:
        case Ok(value):
            return Ok(fn(value))
        case Err():
            return result


def bind_result[T, U, E](
    result: Result[T, E],
    fn: Callable[[T], Result[U, E]],
) -> Result[U, E]:
    match result:
        case Ok(value):
            return fn(value)
        case Err():
            return result