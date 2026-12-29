"""Runtime settings, read from environment variables (12-factor)."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DIST_", extra="ignore")

    database_url: str | None = None          # None: in-memory store (tests, local demo)
    model_provider: str = "offline"          # "offline" or "bedrock"
    bedrock_model_id: str = "anthropic.claude-3-5-haiku-20241022-v1:0"
    aws_region: str = "us-east-1"
    concurrency: int = 4                     # worker agents running at once (platform sets this)
    max_retries: int = 5                     # PRD: retry failed tasks up to 5 times, then dead-letter
    backoff_base_s: float = 2.0              # exponential backoff: base * 2^(retry-1), capped
    backoff_cap_s: float = 300.0
    lease_s: float = 60.0                    # a claimed task whose worker vanished is reclaimed after this


@lru_cache
def get_settings() -> Settings:
    return Settings()
