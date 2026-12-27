"""The market data client: paced, retried, and falling back to the next host."""

from __future__ import annotations

import pytest
import requests

from filings.market.http import Client, NotFound, Throttle


class _Response:
    def __init__(self, status: int, body: object = None) -> None:
        self.status_code = status
        self._body = body

    def json(self) -> object:
        return self._body

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code), response=self)  # type: ignore[arg-type]


class _Session:
    """Answers each GET with the next of ``answers``: a status, or an
    exception to raise."""

    def __init__(self, answers: list) -> None:
        self.answers = answers
        self.urls: list[str] = []

    def get(self, url: str, timeout: float) -> _Response:
        self.urls.append(url)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return _Response(answer, {"from": url})


def _client(answers: list, rounds: int = 3):
    session = _Session(answers)
    sleeps: list[float] = []
    client = Client(
        rounds=rounds,
        backoff=2.0,
        make_session=lambda: session,
        sleep=sleeps.append,
        throttle=Throttle(0.0, sleep=sleeps.append),
    )
    return client, session, sleeps


def test_a_429_falls_back_to_the_next_host_at_once():
    client, session, sleeps = _client([429, 200])
    assert client.get_json(["https://a/x", "https://b/x"]) == {"from": "https://b/x"}
    assert session.urls == ["https://a/x", "https://b/x"]
    assert sleeps == []


def test_a_round_of_failures_waits_and_tries_again():
    client, session, sleeps = _client([503, requests.ConnectionError("reset"), 200])
    assert client.get_json(["https://a/x", "https://b/x"]) == {"from": "https://a/x"}
    assert session.urls == ["https://a/x", "https://b/x", "https://a/x"]
    assert sleeps == [2.0]


def test_the_last_failure_is_raised_after_every_round():
    client, _, sleeps = _client([429, 429, 429], rounds=3)
    with pytest.raises(requests.HTTPError, match="429"):
        client.get_json(["https://a/x"])
    assert sleeps == [2.0, 4.0]


def test_a_404_is_not_retried():
    client, session, _ = _client([404, 200])
    with pytest.raises(NotFound):
        client.get_json(["https://a/x", "https://b/x"])
    assert session.urls == ["https://a/x"]


def test_another_client_error_is_raised_at_once():
    client, _, _ = _client([403])
    with pytest.raises(requests.HTTPError, match="403"):
        client.get_json(["https://a/x", "https://b/x"])


def test_the_throttle_spaces_request_starts():
    now = [100.0]
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        now[0] += seconds

    throttle = Throttle(0.5, clock=lambda: now[0], sleep=sleep)
    throttle.wait()
    throttle.wait()
    now[0] += 2.0
    throttle.wait()
    assert slept == [0.5]


class _TextResponse(_Response):
    text = "the-crumb"


class _RecordingSession(_Session):
    def get(self, url: str, timeout: float) -> _Response:
        self.urls.append(url)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return _TextResponse(answer, {"from": url})


def _recording(answers: list):
    session = _RecordingSession(answers)
    client = Client(
        rounds=2,
        make_session=lambda: session,
        sleep=lambda _: None,
        throttle=Throttle(0.0, sleep=lambda _: None),
    )
    return client, session


def test_parameters_are_appended_to_every_url_tried():
    client, session = _recording([503, 200])
    client.get_json(["https://a/x", "https://b/x"], {"modules": "a,b", "crumb": "c/d"})
    assert session.urls == [
        "https://a/x?modules=a%2Cb&crumb=c%2Fd",
        "https://b/x?modules=a%2Cb&crumb=c%2Fd",
    ]


def test_no_error_message_prints_the_query(caplog):
    # urllib3 prints the path and query it asked for; the crumb is a token.
    dropped = requests.ConnectionError(
        "Max retries exceeded with url: /x?modules=a%2Cb&crumb=c%2Fd (Caused by X)"
    )
    client, _ = _recording([dropped, dropped])
    with pytest.raises(requests.ConnectionError) as raised:
        client.get_json(["https://a/x"], {"modules": "a,b", "crumb": "c/d"})
    assert "crumb" not in str(raised.value) and "/x?..." in str(raised.value)
    assert "crumb" not in caplog.text

    client, _ = _recording([400])
    with pytest.raises(requests.HTTPError) as raised:
        client.get_json(["https://a/x"], {"crumb": "c/d"})
    assert str(raised.value) == "400 for https://a/x"


def test_a_401_or_403_is_unauthorized_at_once_and_an_http_error_still():
    from filings.market.http import Unauthorized

    for status in (401, 403):
        client, session = _recording([status, 200])
        with pytest.raises(Unauthorized):
            client.get_text(["https://a/x", "https://b/x"])
        assert session.urls == ["https://a/x"]
    assert issubclass(Unauthorized, requests.HTTPError)


def test_text_and_a_visit_whatever_it_answers():
    client, session = _recording([200, 404, requests.ConnectionError("reset"), 200])
    assert client.get_text(["https://a/crumb"]) == "the-crumb"
    assert client.visit("https://cookie") == 404
    assert client.visit("https://cookie") == 200
    assert session.urls == ["https://a/crumb"] + ["https://cookie"] * 3
