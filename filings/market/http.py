"""HTTP for market data: an identified session per thread, one shared pace,
and retries.

Yahoo publishes no rate limit and answers bursts with HTTP 429, so every
request of a :class:`Client` waits its turn behind the one before
(:class:`Throttle`), across the threads a run fetches listings in. A 429,
a server error, a timeout or a dropped connection is retried on the next
URL first (another host of the same service), and after a round of all of
them, with backoff.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable, Optional, Sequence

import requests

logger = logging.getLogger(__name__)

#: Yahoo refuses the default ``python-requests`` agent more often.
USER_AGENT = "Mozilla/5.0"

#: Statuses that mean "not now" rather than "no".
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})


def session() -> requests.Session:
    """An HTTP session that identifies this client and asks for fresh data."""
    http = requests.Session()
    http.headers["User-Agent"] = USER_AGENT
    http.headers["Cache-Control"] = "no-cache"
    return http


class NotFound(Exception):
    """The service has nothing at that URL: an unknown symbol, say."""


class Throttle:
    """At most one request start per ``interval`` seconds, across threads."""

    def __init__(
        self,
        interval: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.interval = interval
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._next = 0.0

    def wait(self) -> None:
        with self._lock:
            now = self._clock()
            if self._next > now:
                self._sleep(self._next - now)
                now = self._next
            self._next = now + self.interval


class Client:
    """GETs JSON, paced and retried; safe to share between threads."""

    def __init__(
        self,
        interval: float = 0.5,
        rounds: int = 4,
        backoff: float = 2.0,
        timeout: float = 60.0,
        make_session: Callable[[], Any] = session,
        sleep: Callable[[float], None] = time.sleep,
        throttle: Optional[Throttle] = None,
    ) -> None:
        self.rounds = rounds
        self.backoff = backoff
        self.timeout = timeout
        self._make_session = make_session
        self._sleep = sleep
        self._throttle = throttle or Throttle(interval, sleep=sleep)
        self._local = threading.local()

    def _session(self) -> Any:
        # requests.Session is not thread-safe; each thread keeps its own.
        http = getattr(self._local, "session", None)
        if http is None:
            http = self._local.session = self._make_session()
        return http

    def get_json(self, urls: Sequence[str]) -> Any:
        """The JSON of the first of ``urls`` that answers.

        Raises:
            NotFound: A URL answered 404.
            requests.RequestException: Every round of every URL failed; the
                last failure.
        """
        last: Optional[BaseException] = None
        for attempt in range(self.rounds):
            if attempt:
                self._sleep(self.backoff * 2 ** (attempt - 1))
            for url in urls:
                self._throttle.wait()
                try:
                    response = self._session().get(url, timeout=self.timeout)
                except (requests.ConnectionError, requests.Timeout) as exc:
                    logger.warning("GET %s failed: %s", url, exc)
                    last = exc
                    continue
                if response.status_code == 404:
                    raise NotFound(url)
                if response.status_code in RETRY_STATUSES:
                    logger.warning("GET %s answered %s", url, response.status_code)
                    last = requests.HTTPError(
                        f"{response.status_code} for {url}", response=response
                    )
                    continue
                response.raise_for_status()
                return response.json()
        assert last is not None
        raise last
