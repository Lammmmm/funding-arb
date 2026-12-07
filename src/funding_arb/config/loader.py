"""Configuration loader combining YAML task configs and .env credentials."""

from dataclasses import dataclass
import os
from pathlib import Path
from dotenv import find_dotenv, load_dotenv
from pydantic import ValidationError
import yaml

from funding_arb.config.schema import AppConfig
from funding_arb.core.enums import Environment, VenueId
from funding_arb.core.exceptions import ConfigValidationError


_ENV_VAR_BY_VENUE: dict[VenueId, str] = {
    VenueId.OKX: "OKX_SIMULATED",
    VenueId.BINANCE: "BINANCE_TESTNET",
}

_STRICT_TRUE_VALUES = frozenset({"1", "true"})
_STRICT_FALSE_VALUES = frozenset({"0", "false"})


def _load_cwd_dotenv() -> None:
    found = find_dotenv(usecwd=True)
    if found:
        load_dotenv(dotenv_path=found, override=False)


@dataclass(frozen=True, slots=True)
class ResolvedRuntimeEnvironment:
    """Resolved runtime trading environment (demo vs live) from YAML + env vars."""

    env: Environment
    simulated: bool
    env_var_name: str | None = None
    env_var_explicit: bool = False


def _parse_strict_bool_env(var_name: str, raw_value: str) -> bool:
    """Strictly parse a boolean env var; reject empty/ambiguous values to never default to live."""
    normalized = raw_value.strip().lower()
    if normalized in _STRICT_TRUE_VALUES:
        return True
    if normalized in _STRICT_FALSE_VALUES:
        return False
    raise ConfigValidationError(
        f"Invalid boolean value for environment variable {var_name}={raw_value!r}; "
        "expected '1'/'true' (demo/simulated) or '0'/'false' (live)."
    )


def resolve_runtime_environment(
    venue: VenueId,
    configured_env: Environment,
    *,
    env_file: str | Path | None = None,
    load_dotenv_file: bool = True,
) -> ResolvedRuntimeEnvironment:
    """
    Unified environment resolver shared by `preview` and `run`.

    Rules:
    - Distinguishes missing env var vs explicit env var vs invalid value.
    - When env var is missing, honors `configured_env` (`demo` -> simulated=True, `live` -> False).
    - When env var is explicitly set, parses strictly and rejects conflicts with `configured_env`.
    """
    if load_dotenv_file:
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=False)
        else:
            _load_cwd_dotenv()

    expected_simulated = configured_env == Environment.DEMO
    env_var_name = _ENV_VAR_BY_VENUE.get(venue)
    if env_var_name is None:
        return ResolvedRuntimeEnvironment(
            env=configured_env,
            simulated=expected_simulated,
            env_var_name=None,
            env_var_explicit=False,
        )

    raw_val = os.environ.get(env_var_name)
    if raw_val is None:
        return ResolvedRuntimeEnvironment(
            env=configured_env,
            simulated=expected_simulated,
            env_var_name=env_var_name,
            env_var_explicit=False,
        )

    env_simulated = _parse_strict_bool_env(env_var_name, raw_val)
    if env_simulated != expected_simulated:
        env_label = "demo" if env_simulated else "live"
        raise ConfigValidationError(
            f"Environment conflict for venue {venue.value}: config system.env={configured_env.value!r} "
            f"but {env_var_name}={raw_val!r} resolves to {env_label!r}. "
            "Align system.env and the environment variable before previewing or running."
        )

    return ResolvedRuntimeEnvironment(
        env=configured_env,
        simulated=env_simulated,
        env_var_name=env_var_name,
        env_var_explicit=True,
    )


@dataclass(frozen=True, slots=True)
class ExchangeCredentials:
    """API credentials loaded exclusively from environment variables (never stored in YAML)."""

    api_key: str
    api_secret: str
    passphrase: str = ""
    simulated: bool = True


def load_app_config(yaml_path: str | Path) -> AppConfig:
    """Load and validate an `AppConfig` from a YAML file."""
    path = Path(yaml_path)
    if not path.exists():
        raise ConfigValidationError(f"Configuration file not found: {path}")

    try:
        raw_data = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(raw_data, dict):
            raise ConfigValidationError(f"YAML root must be a mapping, got {type(raw_data).__name__}")
        return AppConfig.model_validate(raw_data)
    except ValidationError as exc:
        raise ConfigValidationError(f"Invalid configuration in {path}:\n{exc}") from exc


def _read_secret_value(env_var: str, cred_names: tuple[str, ...]) -> str:
    """Resolve credential value from env var/`.env`, falling back to systemd `CREDENTIALS_DIRECTORY`."""
    env_val = os.getenv(env_var, "").strip()
    if env_val:
        return env_val

    cred_dir = os.environ.get("CREDENTIALS_DIRECTORY", "").strip()
    if cred_dir:
        base = Path(cred_dir)
        for name in cred_names:
            candidate = base / name
            try:
                if candidate.is_file():
                    text = candidate.read_text(encoding="utf-8").strip()
                    if text:
                        return text
            except OSError:
                continue
    return ""


def load_credentials(
    venue: VenueId,
    env_file: str | Path | None = None,
    *,
    expected_env: Environment | None = None,
) -> ExchangeCredentials:
    """Load API credentials for the target venue from `.env`/env vars or systemd `CREDENTIALS_DIRECTORY`."""
    if env_file is not None:
        load_dotenv(dotenv_path=env_file, override=False)
    else:
        _load_cwd_dotenv()

    if expected_env is not None:
        resolved = resolve_runtime_environment(
            venue,
            expected_env,
            env_file=env_file,
            load_dotenv_file=False,
        )
        simulated = resolved.simulated
    else:
        env_var_name = _ENV_VAR_BY_VENUE.get(venue)
        if env_var_name is None:
            simulated = True
        else:
            raw_val = os.environ.get(env_var_name)
            # Safe fallback when caller has no YAML system.env (e.g. scan): never default to live.
            simulated = True if raw_val is None else _parse_strict_bool_env(env_var_name, raw_val)

    if venue == VenueId.OKX:
        return ExchangeCredentials(
            api_key=_read_secret_value("OKX_API_KEY", ("okx-api-key", "okx_api_key")),
            api_secret=_read_secret_value("OKX_API_SECRET", ("okx-api-secret", "okx_api_secret")),
            passphrase=_read_secret_value(
                "OKX_PASSPHRASE", ("okx-api-passphrase", "okx-passphrase", "okx_passphrase")
            ),
            simulated=simulated,
        )
    if venue == VenueId.BINANCE:
        return ExchangeCredentials(
            api_key=_read_secret_value("BINANCE_API_KEY", ("binance-api-key", "binance_api_key")),
            api_secret=_read_secret_value(
                "BINANCE_API_SECRET", ("binance-api-secret", "binance_api_secret")
            ),
            simulated=simulated,
        )
    return ExchangeCredentials(api_key="mock", api_secret="mock", simulated=True)
