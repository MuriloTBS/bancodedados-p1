from pydantic_settings import BaseSettings
from typing import Optional

class Settings(BaseSettings):
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    redis_password: Optional[str] = None
    
    mongodb_url: str = "mongodb://localhost:27017"
    mongodb_dbname: str = "chat_app"
    
    # Rate limiting
    rate_limit_requests: int = 10  # requests per minute
    rate_limit_window: int = 60    # seconds
    
    # Recent messages cache
    recent_messages_limit: int = 50
    
    class Config:
        env_file = ".env"

settings = Settings()
