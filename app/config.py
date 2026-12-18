import json
from functools import lru_cache

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql://bulk:bulk@localhost:5433/bulk"
    redis_url: str = "redis://localhost:6380/0"

    db_pool_min: int = 2
    db_pool_max: int = 10

    # Batching
    default_batch_size: int = 500
    max_batch_size: int = 5000
    max_ids_per_request: int = 100_000
    max_batches_per_action: int = 10_000

    # Request limits
    max_json_bytes: int = 5_000_000
    max_upload_bytes: int = 100_000_000
    max_csv_rows: int = 1_000_000

    # Worker
    batch_concurrency: int = 4
    planner_concurrency: int = 2
    batch_attempts: int = 3
    reconcile_interval_s: int = 60
    schedule_poll_s: int = 2
    max_schedule_days: int = 90

    # Rate limiting: entities processed per account per rolling window
    rate_limit_enabled: bool = True
    rate_limit_per_minute: int = 10_000
    rate_limit_window_ms: int = 60_000
    rate_limit_jitter_ms: int = 500
    # JSON object, e.g. RATE_LIMIT_OVERRIDES='{"acc_big": 2000000}'
    rate_limit_overrides: dict[str, int] = {}

    @field_validator("rate_limit_overrides", mode="before")
    @classmethod
    def _parse_overrides(cls, v):
        return json.loads(v) if isinstance(v, str) and v else (v or {})

    def rate_limit_for(self, account_id: str) -> int:
        return self.rate_limit_overrides.get(account_id, self.rate_limit_per_minute)


@lru_cache
def get_settings() -> Settings:
    return Settings()
