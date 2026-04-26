import functools
import time
from collections.abc import Callable
from typing import Any

import requests
import structlog


def retry(
    max_attempts: int = 3,
    backoff_base: float = 2.0,
    retry_on: tuple = (requests.HTTPError, requests.Timeout, requests.ConnectionError),
) -> Callable[..., Any]:
    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            log = structlog.get_logger()
            for attempt in range(max_attempts):
                try:
                    return func(*args, **kwargs)
                except Exception as exc:
                    if not isinstance(exc, retry_on):
                        raise

                    if isinstance(exc, requests.HTTPError) and (
                        exc.response is not None and exc.response.status_code < 500
                    ):
                        raise

                    if attempt == max_attempts - 1:
                        log.error(
                            "retry.failed",
                            function=func.__name__,
                            exc_type=type(exc).__name__,
                            attempt=attempt + 1,
                            max_attempts=max_attempts,
                        )
                        raise

                    sleep_s = backoff_base**attempt
                    log.warning(
                        "retry.attempt",
                        function=func.__name__,
                        exc_type=type(exc).__name__,
                        attempt=attempt + 1,
                        sleep_s=sleep_s,
                    )
                    time.sleep(sleep_s)

        return wrapper

    return decorator
