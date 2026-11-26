from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Literal, TypeAlias

from typing_extensions import NotRequired, ReadOnly, TypedDict

DEFAULT_API_BASE: Final = "https://api.meteroid.com"
DEFAULT_EVENT_CODE: Final = "llm_tokens"
INGEST_PATH: Final = "/api/v2/events/ingest"
MAX_EVENTS_PER_REQUEST: Final = 500
INGEST_TIMEOUT_SECONDS: Final = 10.0
RETRYABLE_INGEST_STATUS_CODES: Final = frozenset({401, 403, 408, 429})

TokenClass: TypeAlias = Literal["input", "output", "cache_read", "cache_write", "reasoning"]
CustomerSource: TypeAlias = Literal[
    "customer_org_alias",
    "customer_member_id",
    "end_user",
    "team_id",
    "team_alias",
    "user_id",
    "key_alias",
]
DEFAULT_CUSTOMER_SOURCES: Final[tuple[CustomerSource, ...]] = ("customer_org_alias", "end_user", "team_alias")


@dataclass(frozen=True, slots=True)
class MeteroidSettings:
    api_key: str
    api_base: str = DEFAULT_API_BASE
    event_code: str = DEFAULT_EVENT_CODE
    customer_sources: tuple[CustomerSource, ...] = DEFAULT_CUSTOMER_SOURCES
    batch_size: int = 100
    flush_interval: float = 5.0
    credit_gate: bool = False
    gate_currency: str | None = None
    gate_credit_unit: str | None = None
    gate_timeout: float = 1.0
    gate_fail_open: bool = True
    gate_cache_seconds: float = 1.0


class MeteroidEvent(TypedDict):
    event_id: ReadOnly[str]
    code: ReadOnly[str]
    customer: ReadOnly[str]
    properties: ReadOnly[Mapping[str, str]]
    timestamp: ReadOnly[NotRequired[str]]


@dataclass(frozen=True, slots=True)
class MeteroidIngestFailure:
    """Why a batch was not taken, and whether sending it again could succeed."""

    detail: str
    retryable: bool


WalletVerdict: TypeAlias = Literal["allowed", "exhausted", "unknown_customer", "unavailable"]
