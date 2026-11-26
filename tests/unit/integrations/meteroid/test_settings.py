import pytest
import time_machine

import litellm
from litellm.integrations.meteroid import MeteroidLogger
from litellm.integrations.meteroid.settings import configured_params, resolve_settings
from litellm.types.integrations.meteroid import MeteroidInitParams


def test_config_params_win_over_the_environment(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("METEROID_API_KEY", "mtr_from_env")
    monkeypatch.setenv("METEROID_EVENT_CODE", "from_env")
    monkeypatch.setenv("METEROID_CREDIT_GATE", "false")

    settings = resolve_settings(
        MeteroidInitParams(api_key="mtr_from_config", event_code="from_config", credit_gate=True, batch_size=7)
    )

    assert (settings.api_key, settings.event_code, settings.credit_gate, settings.batch_size) == (
        "mtr_from_config",
        "from_config",
        True,
        7,
    )


def test_unset_params_fall_back_to_the_environment(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("METEROID_API_KEY", "mtr_from_env")
    monkeypatch.setenv("METEROID_API_BASE", "https://meteroid.example")
    monkeypatch.setenv("METEROID_CUSTOMER_ID_FROM", "team_alias, nonsense ,user_id")
    monkeypatch.setenv("METEROID_CREDIT_GATE_FAIL_OPEN", "false")

    settings = resolve_settings(MeteroidInitParams())

    assert settings.api_key == "mtr_from_env"
    assert settings.api_base == "https://meteroid.example"
    assert settings.customer_sources == ("team_alias", "user_id")
    assert settings.gate_fail_open is False


def test_an_os_environ_reference_resolves_and_an_unset_one_is_a_missing_key(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("MY_METEROID_KEY", "mtr_referenced")
    monkeypatch.delenv("METEROID_API_KEY", raising=False)
    monkeypatch.delenv("UNSET_METEROID_KEY", raising=False)

    assert resolve_settings(MeteroidInitParams(api_key="os.environ/MY_METEROID_KEY")).api_key == "mtr_referenced"
    with pytest.raises(ValueError, match="METEROID_API_KEY"):
        resolve_settings(MeteroidInitParams(api_key="os.environ/UNSET_METEROID_KEY"))


def test_litellm_settings_meteroid_params_is_read_as_a_mapping(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(litellm, "meteroid_params", {"api_key": "mtr_yaml", "customer_id_from": ["user_id"]})

    assert configured_params() == MeteroidInitParams(api_key="mtr_yaml", customer_id_from=("user_id",))


def test_an_api_key_edited_in_the_environment_applies_without_a_restart(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("METEROID_API_KEY", "mtr_before")
    with time_machine.travel(1795000000, tick=False) as clock:
        logger = MeteroidLogger(params=MeteroidInitParams(), start_periodic_flush=False)
        monkeypatch.setenv("METEROID_API_KEY", "mtr_after")
        assert logger.settings.api_key == "mtr_before"
        clock.shift(31)

        assert logger.settings.api_key == "mtr_after"
