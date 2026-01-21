import logging
import os

from dotenv import load_dotenv


class Logger:
    """Singleton logger utility for the application."""

    _instance = None
    
    LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s - %(message)s"

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        load_dotenv()
        if not hasattr(self, 'initialized'):
            self.initialized = True
            self.log_level_str = os.getenv("LOG_LEVEL", "INFO").upper()
            self.log_level = getattr(logging, self.log_level_str, logging.INFO)
            logging.basicConfig(level=self.log_level, format=Logger.LOG_FORMAT)

            # blanket for all kafka.* loggers
            logging.getLogger("kafka").setLevel(logging.WARNING)

    @staticmethod
    def get_logger() -> logging.Logger:
        """Get the application logger, ensuring logging is set up."""
        Logger()  # Ensure singleton is created and logging configured
        return logging.getLogger(os.getenv("APP_NAME", "kafka-poc"))
