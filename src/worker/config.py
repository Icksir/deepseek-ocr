import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

# Redis settings
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
INPUT_QUEUE = "input_queue"
RESULT_QUEUE = "result_queue"

# Worker settings
SEMAPHORE_SIZE = int(os.getenv("SEMAPHORE_SIZE", 10))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", 3))
RETRY_BACKOFF_BASE = float(os.getenv("RETRY_BACKOFF_BASE", 1.0))

# Logging settings
LOG_DIR = Path(os.getenv("LOG_DIR", "logs"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
LOG_FILE = LOG_DIR / "workers.log"
