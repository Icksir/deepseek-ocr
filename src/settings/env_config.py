import os
from typing import List, Optional
from pydantic_settings import BaseSettings
from enum import Enum

class Environment(str, Enum):
    DEVELOPMENT = "development"
    PRODUCTION = "production"

class Settings(BaseSettings):
    # Ambiente
    environment: Environment = Environment.DEVELOPMENT
        
    # Servidor
    host: str = "0.0.0.0"
    port: int = 8000
    debug: bool = True
    
    # MLflow
    mlflow_tracking_uri: str = "http://0.0.0.0:5000"
    
    # Logging
    log_level: str = "INFO"
    
    # CORS
    cors_origins: list = ["http://0.0.0.0:8001"]

    # Conexión a SEIA API
    password_seia_api: str = "password"
    username_seia_api: str = "username"
    base_url_seia_api: str = "https://seia.devel.newtenberg.com/api"
    password_indice_json_seia_api: str = "password"

    class Config:
        env_file = ".env"
        case_sensitive = False

class DevelopmentSettings(Settings):
    environment: Environment = Environment.DEVELOPMENT
    debug: bool = True
    log_level: str = "DEBUG"
    cors_origins: list = [
        "http://localhost:8001", 
        "http://0.0.0.0:8001"
    ]

class ProductionSettings(Settings):
    environment: Environment = Environment.PRODUCTION
    debug: bool = False
    log_level: str = "WARNING"

    cors_origins: list = ["http://0.0.0.0:8001"]
    host: str = "0.0.0.0"
    port: int = 8001

def get_settings() -> Settings:
    env = os.getenv("ENVIRONMENT", "development").lower()
    
    if env == "production":
        return ProductionSettings()
    else:
        return DevelopmentSettings()

env_settings = get_settings()