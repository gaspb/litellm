"""Settings from ``litellm_settings.meteroid_params``, falling back to ``METEROID_*`` environment variables."""

import os
from collections.abc import Mapping
from typing import Final, get_args

from pydantic import TypeAdapter

import litellm
from litellm._logging import verbose_logger
from litellm.litellm_core_utils.env_utils import get_env_float_in_range, get_env_int_in_range
from litellm.secret_managers.main import get_secret_str, str_to_bool
from litellm.types.integrations.meteroid import (
    DEFAULT_API_BASE,
    DEFAULT_CUSTOMER_SOURCES,
    DEFAULT_EVENT_CODE,
    MAX_EVENTS_PER_REQUEST,
    CustomerSource,
    MeteroidInitParams,
    MeteroidSettings,
)

_ENV_REFERENCE_PREFIX: Final = "os.environ/"
_CUSTOMER_SOURCES: Final = TypeAdapter(tuple[CustomerSource, ...])


def configured_params() -> MeteroidInitParams:
    configured: Final = litellm.meteroid_params
    if isinstance(configured, MeteroidInitParams):
        return configured
    if isinstance(configured, Mapping):
        return MeteroidInitParams.model_validate(configured)
    return MeteroidInitParams()


def _secret(configured: str | None, env_var: str) -> str | None:
    """A configured value or ``os.environ/NAME`` reference, else the environment variable."""
    if configured is not None:
        resolved: Final = get_secret_str(configured)
        if resolved:
            return resolved
        if not configured.startswith(_ENV_REFERENCE_PREFIX):
            return configured
    return get_secret_str(env_var)


def _customer_sources(configured: tuple[CustomerSource, ...] | None) -> tuple[CustomerSource, ...]:
    if configured:
        return configured
    raw: Final = os.getenv("METEROID_CUSTOMER_ID_FROM")
    if not raw:
        return DEFAULT_CUSTOMER_SOURCES
    names: Final = tuple(name.strip() for name in raw.split(",") if name.strip())
    known: Final = tuple(name for name in names if name in get_args(CustomerSource))
    if len(known) < len(names):
        verbose_logger.warning("Meteroid: METEROID_CUSTOMER_ID_FROM=%s names unknown sources, ignored", raw)
    return _CUSTOMER_SOURCES.validate_python(known) or DEFAULT_CUSTOMER_SOURCES


def _flag(configured: bool | None, env_var: str, default: bool) -> bool:
    if configured is not None:
        return configured
    parsed: Final = str_to_bool(os.getenv(env_var))
    return default if parsed is None else parsed


def resolve_settings(params: MeteroidInitParams) -> MeteroidSettings:
    api_key: Final = _secret(params.api_key, "METEROID_API_KEY")
    if not api_key:
        raise ValueError(
            "Meteroid logging requires an API key. Set METEROID_API_KEY, "
            "or litellm_settings.meteroid_params.api_key in config.yaml"
        )
    return MeteroidSettings(
        api_key=api_key,
        api_base=_secret(params.api_base, "METEROID_API_BASE") or DEFAULT_API_BASE,
        event_code=params.event_code or os.getenv("METEROID_EVENT_CODE") or DEFAULT_EVENT_CODE,
        customer_sources=_customer_sources(params.customer_id_from),
        batch_size=params.batch_size or get_env_int_in_range("METEROID_BATCH_SIZE", 100, 1, MAX_EVENTS_PER_REQUEST),
        flush_interval=params.flush_interval or get_env_float_in_range("METEROID_FLUSH_INTERVAL", 5.0, 0.1, 3600.0),
        credit_gate=_flag(params.credit_gate, "METEROID_CREDIT_GATE", False),
        gate_currency=params.credit_gate_currency or os.getenv("METEROID_CREDIT_GATE_CURRENCY") or None,
        gate_credit_unit=params.credit_gate_credit_unit or os.getenv("METEROID_CREDIT_GATE_CREDIT_UNIT") or None,
        gate_timeout=params.credit_gate_timeout
        or get_env_float_in_range("METEROID_CREDIT_GATE_TIMEOUT", 1.0, 0.01, 30.0),
        gate_fail_open=_flag(params.credit_gate_fail_open, "METEROID_CREDIT_GATE_FAIL_OPEN", True),
    )
