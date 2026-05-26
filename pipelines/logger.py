"""
Centralized logger factory.
All pipeline modules call get_logger(__name__) — logs go to stdout + rotating file.
"""
import logging
import os
import sys
from logging.handlers import RotatingFileHandler


LOG_DIR   = os.path.join(os.path.dirname(os.path.dirname(__file__)), "logs")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()


def get_logger(name: str) -> logging.Logger:
    os.makedirs(LOG_DIR, exist_ok=True)

    logger = logging.getLogger(name)
    if logger.handlers:          # already configured — don't double-add
        return logger

    logger.setLevel(LOG_LEVEL)

    fmt = logging.Formatter(
        fmt="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # stdout handler (Airflow captures this)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(sh)

    # rotating file handler — 5 MB max, keep 3 backups
    fh = RotatingFileHandler(
        filename=os.path.join(LOG_DIR, "pipeline.log"),
        maxBytes=5 * 1024 * 1024,
        backupCount=3,
    )
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    return logger
