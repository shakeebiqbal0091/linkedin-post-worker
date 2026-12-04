
from functools import lru_cache
from pathlib import Path

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import true

from app.database.paths import configured_database_path, resolve_database_path


class Settings(BaseSettings):
    # Application
    app_name: str = "LinkedIn Post Worker"
    app_env: str = "development"
    debug: bool = True

    # Groq
    groq_api_key: str
    groq_model: str = "meta-llama/llama-prompt-guard-2-22m"
    groq_generation_model: str = "openai/gpt-oss-20b"
    groq_base_url: str = "https://api.groq.com/openai/v1"

    # Database
    database_url: str = "sqlite:///./linkedin_worker.db"
    database_path: Path | None = None

    # LinkedIn
    linkedin_client_id: str = ""
    linkedin_client_secret: str = ""
    linkedin_redirect_uri: str = (
        "http://localhost:8000/auth/linkedin/callback"
    )
    linkedin_access_token: str = ""
    linkedin_person_urn: str = ""

    # Publishing
    publishing_enabled: bool = true
    publish_timezone: str = "Asia/Karachi"
    publish_hour: int = 10
    publish_minute: int = 0
    publish_days: str = "mon,wed,fri"
    scheduler_enabled: bool = True
    admin_api_key: str = ""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    @model_validator(mode="after")
    def require_absolute_production_database_path(self) -> "Settings":
        if self.app_env.casefold() == "production":
            configured_path = configured_database_path(
                self.database_url,
                self.database_path,
            )
            if not configured_path.is_absolute():
                raise ValueError(
                    "DATABASE_PATH must be absolute in production."
                )
        return self

    @property
    def resolved_database_path(self) -> Path:
        return resolve_database_path(self.database_url, self.database_path)


@lru_cache
def get_settings() -> Settings:
    return Settings()
