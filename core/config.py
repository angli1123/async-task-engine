from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    MYSQL_URL: str
    REDIS_URL: str
    REDIS_STREAM_NAME: str = "task_stream"
    REDIS_GROUP_NAME: str = "worker_group"

    # 读取 .env 文件
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

settings = Settings()