from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=(".env", "../.env"), extra="ignore")

    database_url: str = "postgresql+asyncpg://ops:ops@localhost:5432/ops_platform"
    max_batch_size: int = 200
    max_request_bytes: int = 1_048_576
    queue_backpressure_depth: int = 5000
    retry_after_seconds: int = 5

    worker_poll_interval: float = 0.5
    job_lease_seconds: int = 30
    job_max_attempts: int = 5
    silence_check_interval: float = 5.0

    notif_max_attempts: int = 5
    notif_base_backoff_seconds: float = 2.0
    webhook_timeout_seconds: float = 5.0
    webhook_url: str = ""

    device_stale_seconds: int = 30
    device_offline_seconds: int = 120
    max_future_skew_seconds: int = 300
    cors_origins: str = "http://localhost:5173,http://localhost:3000"


settings = Settings()
