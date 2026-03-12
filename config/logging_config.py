import logging, sys, traceback
from config.runtime_config import LOG_FILE

class DropVerboseLogs(logging.Filter):
    """
    Filter to drop:
    - Py4J logs
    - Azure Blob verbose logs
    """
    def filter(self, record: logging.LogRecord) -> bool:
        msg = (record.getMessage() or "").lower()
        pathname = (getattr(record, "pathname", "") or "").lower()
        logger_name = (record.name or "").lower()

        # 1. Drop py4j logs
        if "py4j" in logger_name or "/py4j/" in pathname or "\\py4j\\" in pathname:
            return False
        if record.exc_info:
            tb_txt = "".join(traceback.format_exception(*record.exc_info)).lower()
            if "py4j" in tb_txt:
                return False

        # 2. Drop Azure Blob verbose logs
        if "blob.core.windows.net" in msg or "windows-azure-blob" in msg:
            return False

        # 3. Optionally drop other noise (like HTTP headers if needed)
        noisy_keywords = ["response headers:", "x-ms-", "content-length", "content-type", "last-modified"]
        if any(k in msg for k in noisy_keywords):
            return False

        return True


def setup_logging():
    fmt = logging.Formatter(
        "%(asctime)s - %(levelname)s - %(message)s",
        "%Y-%m-%d %H:%M:%S",
    )

    # File handler
    file_h = logging.FileHandler(LOG_FILE)
    file_h.setFormatter(fmt)
    file_h.addFilter(DropVerboseLogs())

    # stderr handler
    stderr_h = logging.StreamHandler(sys.stderr)
    stderr_h.setFormatter(fmt)
    stderr_h.addFilter(DropVerboseLogs())

    # Configure root logger
    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(logging.INFO)
    root.addHandler(file_h)
    root.addHandler(stderr_h)

    # Suppress all py4j loggers completely
    for name, logger in logging.root.manager.loggerDict.items():
        if isinstance(logger, logging.Logger) and name.lower().startswith("py4j"):
            logger.handlers.clear()
            logger.propagate = False
            logger.setLevel(logging.CRITICAL)
