"""Centralized logging setup."""

from __future__ import annotations

import logging
import os
from datetime import datetime


def setup_logging(verbose: bool = False, log_dir: str | None = None) -> logging.Logger:
    """Configure and return the package-level logger.

    Args:
        verbose: If True, set level to DEBUG; otherwise INFO.
        log_dir: If provided, also write logs to a timestamped file in this directory.
    """
    logger = logging.getLogger("power_grid")

    if logger.handlers:
        return logger

    level = logging.DEBUG if verbose else logging.INFO
    logger.setLevel(level)
    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")

    console = logging.StreamHandler()
    console.setLevel(level)
    console.setFormatter(formatter)
    logger.addHandler(console)

    if log_dir:
        os.makedirs(log_dir, exist_ok=True)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        fh = logging.FileHandler(os.path.join(log_dir, f"power_grid_{timestamp}.log"))
        fh.setLevel(level)
        fh.setFormatter(formatter)
        logger.addHandler(fh)

    return logger
