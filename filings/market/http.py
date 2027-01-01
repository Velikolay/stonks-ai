"""HTTP for market data: an identified session per thread, one shared pace,
and retries.

Yahoo publishes no rate limit and answers bursts with HTTP 429, so every
request of a :class:`Client` waits its turn behind the one before
(:class:`Throttle`), across the threads a run fetches listings in. A 429,
a server error, a timeout or a dropped connection is retried on the next
URL first (another host of the same service), and after a round of all of
them, with backoff. A 404 raises :class:`NotFound` and a 401 or 403
:class:`Unauthorized` at once: neither is "not now", and a service that
wants a session token (Yahoo's crumb) asks for a new one on the second.
Query parameters are appended to the URL and never logged, nor put in an
error's message, which a run logs and stores: Yahoo's crumb is one.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from typing import Any, Callable, Mapping, Optional, Sequence
from urllib.parse import urlencode

import requests

logger = logging.getLogger(__name__)

#: Yahoo refuses the default ``python-requests`` agent more often.
USER_AGENT = "Mozilla/5.0"

#: Statuses that mean "not now" rather than "no".
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})

#: A URL's query in an error's message, up to the space or quote after it.
_QUERY = re.compile(r"\?[^\s'\"()]+")


def session() -> requests.Session:
    """An HTTP session that identifies this client and asks for fresh data."""
    http = requests.Session()
    http.headers["User-Agent"] = USER_AGENT
    http.headers["Cache-Control"] = "no-cache"
    return http


class NotFound(Exception):
    """The service has nothing at that URL: an unknown symbol, say."""


class Unauthorized(requests.HTTPError):
    """The service refused the session (401 or 403): an expired token. An
    HTTP error still, for callers that catch those."""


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
    """GETs (and POSTs) JSON, paced and retried; safe to share between
    threads."""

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

    def get_json(
        self, urls: Sequence[str], params: Optional[Mapping[str, str]] = None
    ) -> Any:
        """The JSON of the first of ``urls`` that answers.

        Raises:
            NotFound: A URL answered 404.
            Unauthorized: A URL answered 401 or 403.
            requests.RequestException: Every round of every URL failed; the
                last failure.
        """
        return self._get(urls, params).json()

    def get_text(
        self, urls: Sequence[str], params: Optional[Mapping[str, str]] = None
    ) -> str:
        """The body of the first of ``urls`` that answers, as text; raises as
        :meth:`get_json` does."""
        return str(self._get(urls, params).text)

    def get_bytes(
        self, urls: Sequence[str], params: Optional[Mapping[str, str]] = None
    ) -> bytes:
        """The body of the first of ``urls`` that answers, as received;
        raises as :meth:`get_json` does."""
        return bytes(self._get(urls, params).content)

    def get_served(
        self, urls: Sequence[str], params: Optional[Mapping[str, str]] = None
    ) -> tuple[bytes, str]:
        """The body of the first of ``urls`` that answers, and the address
        that served it once redirects were followed; raises as
        :meth:`get_json` does."""
        response = self._get(urls, params)
        return bytes(response.content), str(response.url)

    def post_json(
        self,
        urls: Sequence[str],
        body: Any,
        params: Optional[Mapping[str, str]] = None,
    ) -> Any:
        """POST ``body`` as JSON to the first of ``urls`` that answers and
        return the JSON it answers; raises as :meth:`get_json` does."""
        return self._get(urls, params, body=body).json()

    def visit(self, url: str) -> int:
        """GET ``url`` for what it sets on the session (a cookie) and return
        its status, whatever it is; a dropped connection is retried as
        :meth:`get_json` retries it."""
        last: Optional[BaseException] = None
        for attempt in range(self.rounds):
            if attempt:
                self._sleep(self.backoff * 2 ** (attempt - 1))
            self._throttle.wait()
            try:
                return int(self._session().get(url, timeout=self.timeout).status_code)
            except (requests.ConnectionError, requests.Timeout) as exc:
                logger.warning("GET %s failed: %s", url, exc)
                last = exc
        assert last is not None
        raise last

    def _get(
        self,
        urls: Sequence[str],
        params: Optional[Mapping[str, str]],
        body: Any = None,
    ) -> Any:
        query = f"?{urlencode(params)}" if params else ""
        method = "GET" if body is None else "POST"
        last: Optional[BaseException] = None
        for attempt in range(self.rounds):
            if attempt:
                self._sleep(self.backoff * 2 ** (attempt - 1))
            for url in urls:
                self._throttle.wait()
                try:
                    if body is None:
                        response = self._session().get(
                            url + query, timeout=self.timeout
                        )
                    else:
                        response = self._session().post(
                            url + query, json=body, timeout=self.timeout
                        )
                except (requests.ConnectionError, requests.Timeout) as exc:
                    last = _without_query(exc, query)
                    logger.warning("%s %s failed: %s", method, url, last)
                    continue
                if response.status_code == 404:
                    raise NotFound(url)
                if response.status_code in (401, 403):
                    raise Unauthorized(
                        f"{response.status_code} for {url}", response=response
                    )
                if response.status_code in RETRY_STATUSES:
                    logger.warning(
                        "%s %s answered %s", method, url, response.status_code
                    )
                    last = requests.HTTPError(
                        f"{response.status_code} for {url}", response=response
                    )
                    continue
                if response.status_code >= 400:
                    # Not raise_for_status, whose message prints the query.
                    raise requests.HTTPError(
                        f"{response.status_code} for {url}", response=response
                    )
                return response
        assert last is not None
        raise last


def _without_query(
    exc: requests.RequestException, query: str
) -> requests.RequestException:
    """``exc`` with the query left out of its message: a dropped connection
    prints the URL it asked for, and a run logs the message and stores it as
    the series' error, which ``/admin`` serves."""
    if not query:
        return exc
    text = str(exc)
    # Any query, as urllib3 may print it requoted.
    redacted = _QUERY.sub("?...", text)
    if redacted == text:
        return exc
    try:
        return type(exc)(redacted)
    except TypeError:
        return requests.ConnectionError(redacted)
