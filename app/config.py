from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    app_name: str = "GymOS"
    debug: bool = True
    database_url: str = "postgresql+psycopg2://gym:gym123@localhost:5432/gym_db"
    jwt_secret_key: str = "change-me-in-production"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 480
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic_checkins: str = "gym-checkins"
    kafka_topic_payments: str = "gym-payments"
    kafka_topic_notifications: str = "gym-notifications"
    smtp_host: str = "localhost"
    smtp_port: int = 1025
    smtp_from: str = "noreply@gymOS.local"
    bronze_path: str = "./data/bronze"
    silver_path: str = "./data/silver"
    gold_path: str = "./data/gold"
    archive_path: str = "./data/archive"
    quarantine_path: str = "./data/quarantine"
    logs_path: str = "./data/logs"

    class Config:
        env_file = ".env"
        case_sensitive = False


settings = Settings()
