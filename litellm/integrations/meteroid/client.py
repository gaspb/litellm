"""Meteroid's REST API, as the callback calls it: event ingestion and the prepaid wallet check."""

import asyncio
import json
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from types import MappingProxyType
from typing import Final
from urllib.parse import quote

import httpx
from pydantic import ConfigDict, ValidationError

from litellm._logging import verbose_logger
from litellm.llms.custom_httpx.http_handler import AsyncHTTPHandler, HTTPHandler, header_value
from litellm.types.integrations.meteroid import (
    INGEST_PATH,
    INGEST_TIMEOUT_SECONDS,
    RETRYABLE_INGEST_STATUS_CODES,
    MeteroidEvent,
    MeteroidIngestFailure,
    MeteroidSettings,
    WalletVerdict,
)
from litellm.types.llms.base_model import LiteLLMBaseModel

# Meteroid takes events up to a day old as they are, older ones only with backfilling allowed.
BACKFILL_AFTER: Final = timedelta(hours=23)


class _Rejection(LiteLLMBaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: str | None = None
    message: str | None = None


class _IngestResponse(LiteLLMBaseModel):
    model_config = ConfigDict(frozen=True)

    rejected: tuple[_Rejection, ...] = ()


class _WalletCheck(LiteLLMBaseModel):
    model_config = ConfigDict(frozen=True)

    has_access: bool = True


class MeteroidIngestError(Exception):
    """A batch Meteroid could not take now. It is sent again later, with the same event ids."""


def _is_old(event: MeteroidEvent, now: datetime) -> bool:
    stamp: Final = event.get("timestamp")
    if stamp is None:
        return False
    sent_at: Final = datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
    return now - sent_at > BACKFILL_AFTER


def ingest_body(events: Sequence[MeteroidEvent], now: datetime) -> str:
    return json.dumps(
        {
            "events": list(events),
            "allow_partial_failures": True,
            "allow_backfilling": any(_is_old(event, now) for event in events),
        },
        default=dict,
    )


def _ingest_outcome(response: httpx.Response) -> MeteroidIngestFailure | None:
    """``None`` when Meteroid took the batch. Events it rejected one by one are logged, not retried."""
    status: Final = response.status_code
    if response.is_error:
        return MeteroidIngestFailure(
            detail=f"ingest returned {status}: {response.text}"[:500],
            retryable=status in RETRYABLE_INGEST_STATUS_CODES or status >= 500,
        )
    try:
        rejected: Final = _IngestResponse.model_validate_json(response.text).rejected
    except ValidationError:
        verbose_logger.warning("Meteroid: ingest answer not understood, the batch counts as taken")
        return None
    for rejection in rejected:
        verbose_logger.warning("Meteroid: rejected event %s, %s", rejection.event_id, rejection.message)
    return None


class MeteroidClient:
    """``settings`` is read on every request, so a key or base url edited in the Admin UI applies without a restart."""

    def __init__(
        self,
        settings: Callable[[], MeteroidSettings],
        http_client: AsyncHTTPHandler,
        sync_http_client: HTTPHandler,
    ) -> None:
        self.settings_source: Final = settings
        self.http_client: Final = http_client
        self.sync_http_client: Final = sync_http_client

    @property
    def settings(self) -> MeteroidSettings:
        return self.settings_source()

    @property
    def headers(self) -> Mapping[str, str]:
        return MappingProxyType(
            {"Authorization": f"Bearer {self.settings.api_key}", "Content-Type": "application/json"}
        )

    @property
    def ingest_url(self) -> str:
        return f"{self.settings.api_base.rstrip('/')}{INGEST_PATH}"

    async def ingest(self, events: Sequence[MeteroidEvent]) -> MeteroidIngestFailure | None:
        try:
            response: Final = await self.http_client.client.post(
                self.ingest_url,
                content=ingest_body(events, datetime.now(timezone.utc)),
                headers=self.headers,
                timeout=INGEST_TIMEOUT_SECONDS,
            )
        except httpx.HTTPError as error:
            return MeteroidIngestFailure(detail=f"ingest failed: {error!r}", retryable=True)
        return _ingest_outcome(response)

    def ingest_sync(self, events: Sequence[MeteroidEvent]) -> MeteroidIngestFailure | None:
        try:
            response: Final = self.sync_http_client.client.post(
                self.ingest_url,
                content=ingest_body(events, datetime.now(timezone.utc)),
                headers=self.headers,
                timeout=INGEST_TIMEOUT_SECONDS,
            )
        except httpx.HTTPError as error:
            return MeteroidIngestFailure(detail=f"ingest failed: {error!r}", retryable=True)
        return _ingest_outcome(response)

    async def wallet_check(self, customer: str) -> WalletVerdict:
        """Whether the customer may spend now. Anything but a clear answer is ``unavailable``."""
        timeout: Final = self.settings.gate_timeout
        try:
            response: Final = await asyncio.wait_for(
                self.http_client.client.get(
                    self._wallet_url(customer), params=self._wallet_params(), headers=self.headers, timeout=timeout
                ),
                timeout=timeout,
            )
        except (asyncio.TimeoutError, httpx.HTTPError) as error:
            verbose_logger.warning("Meteroid: credit check failed, %s", error)
            return "unavailable"
        return _verdict(response)

    def _wallet_url(self, customer: str) -> str:
        alias: Final = quote(f"ext:{customer}", safe=":")
        return f"{self.settings.api_base.rstrip('/')}/api/v2/customers/{alias}/wallets/check"

    def _wallet_params(self) -> Mapping[str, str]:
        if self.settings.gate_credit_unit:
            return MappingProxyType({"credit_unit": self.settings.gate_credit_unit})
        if self.settings.gate_currency:
            return MappingProxyType({"currency": self.settings.gate_currency})
        return MappingProxyType({})


def _verdict(response: httpx.Response) -> WalletVerdict:
    if response.status_code == 404:
        # Meteroid names an unknown customer in problem+json; a bare 404 is an instance without the check.
        content_type: Final = header_value(response.headers, "content-type") or ""
        is_problem: Final = content_type.startswith("application/problem+json")
        return "unknown_customer" if is_problem else "unavailable"
    if response.status_code != 200:
        verbose_logger.warning("Meteroid: credit check returned %s", response.status_code)
        return "unavailable"
    try:
        allowed: Final = _WalletCheck.model_validate_json(response.text).has_access
    except ValidationError:
        return "unavailable"
    return "allowed" if allowed else "exhausted"
