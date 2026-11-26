"""Bills each successful call in Meteroid, and optionally refuses calls of customers out of prepaid credit."""

import asyncio
import atexit
import os
from collections.abc import Mapping, Sequence
from datetime import datetime
from types import MappingProxyType
from typing import TYPE_CHECKING, Final, get_args

from pydantic import TypeAdapter, ValidationError

from litellm._logging import verbose_logger
from litellm.integrations.custom_batch_logger import CustomBatchLogger
from litellm.integrations.meteroid.client import MeteroidClient, MeteroidIngestError
from litellm.integrations.meteroid.events import (
    LoggedCall,
    LoggedMetadata,
    customer_of,
    events_for,
    identities_before_call,
)
from litellm.litellm_core_utils.core_helpers import as_str_mapping
from litellm.litellm_core_utils.env_utils import get_env_float_in_range, get_env_int_in_range
from litellm.litellm_core_utils.internal_call_metadata import logged_event_key
from litellm.llms.custom_httpx.http_handler import (
    get_async_httpx_client,  # pyright: ignore[reportUnknownVariableType]  # factory stub leaves params untyped
    get_httpx_client,  # pyright: ignore[reportUnknownVariableType]  # factory stub leaves params untyped
    httpxSpecialProvider,
)
from litellm.secret_managers.main import get_secret_str, str_to_bool
from litellm.types.integrations.meteroid import (
    DEFAULT_API_BASE,
    DEFAULT_CUSTOMER_SOURCES,
    DEFAULT_EVENT_CODE,
    MAX_EVENTS_PER_REQUEST,
    CustomerSource,
    MeteroidEvent,
    MeteroidSettings,
    WalletVerdict,
)

if TYPE_CHECKING:
    from litellm.caching.dual_cache import DualCache
    from litellm.types.proxy.auth.user_api_key_auth import UserAPIKeyAuth
    from litellm.types.utils import CallTypesLiteral

_CUSTOMER_SOURCES: Final = TypeAdapter(tuple[CustomerSource, ...])


def _customer_sources(configured: str | None) -> tuple[CustomerSource, ...]:
    if not configured:
        return DEFAULT_CUSTOMER_SOURCES
    names: Final = tuple(name.strip() for name in configured.split(",") if name.strip())
    known: Final = tuple(name for name in names if name in get_args(CustomerSource))
    if len(known) < len(names):
        verbose_logger.warning("Meteroid: METEROID_CUSTOMER_ID_FROM=%s names unknown sources, ignored", configured)
    return _CUSTOMER_SOURCES.validate_python(known) or DEFAULT_CUSTOMER_SOURCES


def settings_from_env() -> MeteroidSettings:
    api_key: Final = get_secret_str("METEROID_API_KEY")
    if not api_key:
        raise ValueError("Meteroid logging requires METEROID_API_KEY")
    return MeteroidSettings(
        api_key=api_key,
        api_base=get_secret_str("METEROID_API_BASE") or DEFAULT_API_BASE,
        event_code=os.getenv("METEROID_EVENT_CODE") or DEFAULT_EVENT_CODE,
        customer_sources=_customer_sources(os.getenv("METEROID_CUSTOMER_ID_FROM")),
        batch_size=get_env_int_in_range("METEROID_BATCH_SIZE", 100, 1, MAX_EVENTS_PER_REQUEST),
        flush_interval=get_env_float_in_range("METEROID_FLUSH_INTERVAL", 5.0, 0.1, 3600.0),
        credit_gate=str_to_bool(os.getenv("METEROID_CREDIT_GATE")) is True,
        gate_currency=os.getenv("METEROID_CREDIT_GATE_CURRENCY") or None,
        gate_credit_unit=os.getenv("METEROID_CREDIT_GATE_CREDIT_UNIT") or None,
        gate_timeout=get_env_float_in_range("METEROID_CREDIT_GATE_TIMEOUT", 1.0, 0.01, 30.0),
        gate_fail_open=str_to_bool(os.getenv("METEROID_CREDIT_GATE_FAIL_OPEN")) is not False,
    )


def _is_sync_call(kwargs: Mapping[str, object]) -> bool:
    from litellm.litellm_core_utils.litellm_logging import Logging

    return Logging.is_sync_litellm_request(as_str_mapping(kwargs.get("litellm_params")) or {})


_CACHEABLE_VERDICTS: Final[Mapping[str, WalletVerdict]] = MappingProxyType(
    {"allowed": "allowed", "exhausted": "exhausted", "unknown_customer": "unknown_customer"}
)


def _cached_verdict(value: object) -> WalletVerdict | None:
    return _CACHEABLE_VERDICTS.get(value) if isinstance(value, str) else None


def _admits(verdict: WalletVerdict, fail_open: bool) -> bool:
    match verdict:
        case "allowed":
            return True
        case "exhausted" | "unknown_customer":
            return False
        case "unavailable":
            return fail_open


def _refusal_reason(customer: str, verdict: WalletVerdict) -> str:
    match verdict:
        case "unknown_customer":
            return f"no customer {customer}"
        case "exhausted":
            return f"the prepaid credit of {customer} is used up"
        case "allowed" | "unavailable":
            return f"the prepaid credit of {customer} could not be checked"


def _refusal(customer: str, verdict: WalletVerdict) -> Exception:
    from fastapi import HTTPException

    return HTTPException(status_code=402, detail=f"Meteroid: {_refusal_reason(customer, verdict)}")


def _request_metadata(data: Mapping[str, object]) -> LoggedMetadata:
    try:
        return LoggedMetadata.model_validate(data.get("litellm_metadata") or data.get("metadata") or {})
    except ValidationError:
        verbose_logger.warning("Meteroid: request metadata not understood, the customer comes from the key")
        return LoggedMetadata()


class MeteroidLogger(CustomBatchLogger):
    preserve_events_added_during_flush = True

    def __init__(
        self,
        settings: MeteroidSettings | None = None,
        client: MeteroidClient | None = None,
        start_periodic_flush: bool = True,
    ) -> None:
        resolved: Final = settings if settings is not None else settings_from_env()
        self.settings: Final = resolved
        self.client: Final = client or MeteroidClient(
            resolved,
            http_client=get_async_httpx_client(llm_provider=httpxSpecialProvider.LoggingCallback),
            sync_http_client=get_httpx_client(),
        )
        super().__init__(  # pyright: ignore[reportUnknownMemberType]  # legacy base accepts untyped optional kwargs
            flush_lock=asyncio.Lock(),
            batch_size=resolved.batch_size,
            flush_interval=resolved.flush_interval,
        )
        self.log_queue: list[MeteroidEvent] = []  # mutable-ok: CustomBatchLogger drains it in place
        self._in_flight: int = 0
        self._flushing: bool = False
        self._batch_flush_task: asyncio.Task[None] | None = None
        self._periodic_flush_task: asyncio.Task[None] | None = (
            self._start_periodic_flush_task() if start_periodic_flush else None
        )
        atexit.register(self.flush_at_exit)

    def _start_periodic_flush_task(self) -> asyncio.Task[None] | None:
        try:
            loop: Final = asyncio.get_running_loop()
        except RuntimeError:
            return None
        return loop.create_task(self.periodic_flush())

    def _flush_task_is_alive(self) -> bool:
        task: Final = self._periodic_flush_task
        return task is not None and not task.done() and not task.get_loop().is_closed()

    def _start_batch_flush_task(self) -> None:
        if self._batch_flush_task is not None and not self._batch_flush_task.done():
            return
        self._batch_flush_task = asyncio.get_running_loop().create_task(self.flush_queue(skip_if_flushing=True))

    def _events_of(self, kwargs: Mapping[str, object]) -> tuple[MeteroidEvent, ...]:
        payload: Final = kwargs.get("standard_logging_object")
        if payload is None:
            return ()
        try:
            call: Final = LoggedCall.model_validate(payload)
        except ValidationError:
            verbose_logger.exception("Meteroid: the call's logging payload was not understood, not billed")
            return ()
        kwargs_call_id: Final = kwargs.get("litellm_call_id")
        call_id: Final = call.litellm_call_id or (kwargs_call_id if isinstance(kwargs_call_id, str) else None)
        request_id: Final = call_id or call.id
        if not request_id:
            verbose_logger.warning("Meteroid: a call without an id is not billed")
            return ()
        events: Final = events_for(call, logged_event_key(kwargs, request_id), self.settings)
        if not events:
            verbose_logger.warning(
                "Meteroid: call %s names no customer (looked at %s), not billed",
                request_id,
                ", ".join(self.settings.customer_sources),
            )
        return events

    def _enqueue(self, events: Sequence[MeteroidEvent]) -> None:
        self.log_queue.extend(events)
        overflow: Final = len(self.log_queue) - self.max_queue_size
        if overflow <= 0:
            return
        # The head of the queue is the batch being sent: drop the oldest events behind it.
        del self.log_queue[self._in_flight : self._in_flight + overflow]
        verbose_logger.warning("Meteroid: queue over %s events, dropped the oldest unsent", self.max_queue_size)

    async def async_log_success_event(
        self, kwargs: Mapping[str, object], response_obj: object, start_time: datetime, end_time: datetime
    ) -> None:
        try:
            events: Final = self._events_of(kwargs)
            if not events:
                return
            if not self._flush_task_is_alive():
                self._periodic_flush_task = self._start_periodic_flush_task()
            self._enqueue(events)
            if len(self.log_queue) >= self.batch_size:
                self._start_batch_flush_task()
        except Exception:  # noqa: BLE001  # logging must never break the request path
            verbose_logger.exception("Meteroid: failed to queue a call's events")

    def log_success_event(
        self, kwargs: Mapping[str, object], response_obj: object, start_time: datetime, end_time: datetime
    ) -> None:
        if not _is_sync_call(kwargs):
            return
        events: Final = self._events_of(kwargs)
        if not events:
            return
        failure: Final = self.client.ingest_sync(events)
        if failure is None:
            return
        if failure.retryable:
            verbose_logger.warning("Meteroid: %s, queued for the next flush", failure.detail)
            self._enqueue(events)
            return
        verbose_logger.error("Meteroid: dropping %s events, %s", len(events), failure.detail)

    async def flush_queue(self, skip_if_flushing: bool = False) -> None:
        if skip_if_flushing and self._flushing:
            return
        self._flushing = True
        try:
            await super().flush_queue()
        finally:
            self._flushing = False
            self._in_flight = 0

    async def async_send_batch(self) -> None:
        """Sends the queue in requests of ``batch_size``. Raising keeps what is unsent for the next flush."""
        pending: Final = tuple(self.log_queue)
        self._in_flight = len(pending)
        for start in range(0, len(pending), self.batch_size):
            chunk = pending[start : start + self.batch_size]
            failure = await self.client.ingest(chunk)
            if failure is None:
                continue
            if failure.retryable:
                del self.log_queue[:start]
                self._in_flight = len(pending) - start
                raise MeteroidIngestError(failure.detail)
            verbose_logger.error("Meteroid: dropping %s events, %s", len(chunk), failure.detail)

    def flush_at_exit(self) -> None:
        pending: Final = tuple(self.log_queue)
        for start in range(0, len(pending), self.batch_size):
            failure = self.client.ingest_sync(pending[start : start + self.batch_size])
            if failure is not None:
                verbose_logger.error("Meteroid: %s events lost at exit, %s", len(pending) - start, failure.detail)
                return
        self.log_queue.clear()

    async def async_pre_call_hook(
        self,
        user_api_key_dict: "UserAPIKeyAuth",
        cache: "DualCache",
        data: dict[str, object],  # mutable-ok: CustomLogger's hook hands over the request body as a dict
        call_type: "CallTypesLiteral",
    ) -> dict[str, object] | None:  # mutable-ok: the proxy forwards the returned body as a dict
        if not self.settings.credit_gate:
            return data
        customer: Final = self._customer_before_call(user_api_key_dict, data)
        if customer is None:
            return data
        verdict: Final = await self._wallet_verdict(customer, cache)
        if _admits(verdict, self.settings.gate_fail_open):
            return data
        raise _refusal(customer, verdict)

    def _customer_before_call(self, auth: "UserAPIKeyAuth", data: Mapping[str, object]) -> str | None:
        body_user: Final = data.get("user")
        identities: Final = identities_before_call(
            auth, _request_metadata(data), body_user if isinstance(body_user, str) else None
        )
        return customer_of(identities, self.settings.customer_sources)

    async def _wallet_verdict(self, customer: str, cache: "DualCache") -> WalletVerdict:
        key: Final = f"meteroid:wallet:{customer}"
        cached: Final = _cached_verdict(await cache.async_get_cache(key, local_only=True))  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]  # DualCache leaves its reads untyped
        if cached is not None:
            return cached
        verdict: Final = await self.client.wallet_check(customer)
        if verdict == "unknown_customer":
            verbose_logger.warning("Meteroid: no customer %s, its calls are refused", customer)
        if verdict != "unavailable":
            await cache.async_set_cache(key, verdict, local_only=True, ttl=self.settings.gate_cache_seconds)
        return verdict
