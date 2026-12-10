import json
from pathlib import Path
from typing import Any, Self

from pydantic import SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        frozen=True,
    )

    api_url: str = ""
    api_client_id: str = ""
    api_client_secret: SecretStr = SecretStr("")
    api_jwt_key: SecretStr = SecretStr("")
    credentials_file: Path | None = None

    database_url: str = "postgresql://dataops:dataops@localhost:5433/dataops"
    data_dir: Path = Path("./data")
    log_level: str = "INFO"
    cors_origins: tuple[str, ...] = ("http://localhost:3000",)
    enable_docs: bool = True
    poll_timeout_seconds: int = 420

    @model_validator(mode="after")
    def _hydrate_from_credentials_file(self) -> Self:
        if self.credentials_file is None or not self.credentials_file.exists():
            return self

        raw: dict[str, Any] = json.loads(self.credentials_file.read_text(encoding="utf-8"))
        if not self.api_url and raw.get("url"):
            object.__setattr__(self, "api_url", str(raw["url"]))
        if not self.api_client_id and raw.get("client_id"):
            object.__setattr__(self, "api_client_id", str(raw["client_id"]))
        if not self.api_client_secret.get_secret_value() and raw.get("client_secret"):
            object.__setattr__(self, "api_client_secret", SecretStr(str(raw["client_secret"])))
        if not self.api_jwt_key.get_secret_value() and raw.get("jwt_key"):
            object.__setattr__(self, "api_jwt_key", SecretStr(str(raw["jwt_key"])))
        return self


def load_settings() -> AppSettings:
    return AppSettings()
