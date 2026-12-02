"""Configuration loader combining YAML task configs and .env credentials."""

from dataclasses import dataclass
import os
from pathlib import Path
from dotenv import load_dotenv
from pydantic import ValidationError
import yaml

from funding_arb.config.schema import AppConfig
from funding_arb.core.enums import VenueId
from funding_arb.core.exceptions import ConfigValidationError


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


def load_credentials(venue: VenueId, env_file: str | Path | None = None) -> ExchangeCredentials:
    """Load API credentials for the target venue from environment variables / `.env`."""
    if env_file is not None:
        load_dotenv(dotenv_path=env_file, override=False)
    else:
        load_dotenv(override=False)

    if venue == VenueId.OKX:
        return ExchangeCredentials(
            api_key=os.getenv("OKX_API_KEY", ""),
            api_secret=os.getenv("OKX_API_SECRET", ""),
            passphrase=os.getenv("OKX_PASSPHRASE", ""),
            simulated=os.getenv("OKX_SIMULATED", "1") == "1",
        )
    if venue == VenueId.BINANCE:
        return ExchangeCredentials(
            api_key=os.getenv("BINANCE_API_KEY", ""),
            api_secret=os.getenv("BINANCE_API_SECRET", ""),
            simulated=os.getenv("BINANCE_TESTNET", "true").lower() in {"1", "true", "yes"},
        )
    return ExchangeCredentials(api_key="mock", api_secret="mock", simulated=True)
