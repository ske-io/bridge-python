import json

import pytest

from ske_bridge.outcome import JobOutcome
from ske_bridge.routes import Routes, is_internal
from tests.conftest import INTERNAL_TOKEN


class FakeRunner:
    def __init__(self):
        self.calls = []

    def process(self, records, options=None, received=None):
        self.calls.append((records, options, received))
        return [JobOutcome.success(r["message_id"], attempts=1) for r in records]


@pytest.fixture(autouse=True)
def platform_token(monkeypatch):
    monkeypatch.setenv("SKE_INTERNAL_TOKEN", INTERNAL_TOKEN)


@pytest.fixture
def runner():
    return FakeRunner()


@pytest.fixture
def routes(runner):
    return Routes(lambda: runner)


def queue_body(*ids, **options):
    payload = {"source": "sqs", "records": [{"message_id": i, "body": "{}"} for i in ids]}
    if options:
        payload["options"] = options
    return json.dumps(payload).encode()


@pytest.mark.parametrize(("value", "internal"), [("true", True), ("True", False), ("1", False), ("", False), (None, False), ("true ", False)])
def test_only_the_platforms_exact_header_is_internal(value, internal):
    assert is_internal(value, INTERNAL_TOKEN) is internal


@pytest.mark.parametrize("token", [INTERNAL_TOKEN + "x", INTERNAL_TOKEN[:-1], "", None, "t\u00f6ken", INTERNAL_TOKEN.upper()])
def test_only_the_platforms_exact_token_is_internal(token):
    assert is_internal("true", token) is False


@pytest.mark.parametrize("token", ["", None])
def test_nothing_is_internal_without_a_token_in_the_environment(monkeypatch, token):
    if token is None:
        monkeypatch.delenv("SKE_INTERNAL_TOKEN")
    else:
        monkeypatch.setenv("SKE_INTERNAL_TOKEN", token)
    monkeypatch.setenv("SKE_PROJECT_TYPE", "django")
    monkeypatch.setenv("SKE_ENVIRONMENT", "production")

    assert is_internal("true", "") is False
    assert is_internal("true", None) is False
    assert is_internal("true", INTERNAL_TOKEN) is False


def test_the_token_is_read_from_the_environment_on_each_request(monkeypatch):
    assert is_internal("true", INTERNAL_TOKEN)
    monkeypatch.setenv("SKE_INTERNAL_TOKEN", "rotated")

    assert not is_internal("true", INTERNAL_TOKEN)
    assert is_internal("true", "rotated")


def test_a_non_ascii_token_in_the_environment_refuses_rather_than_fails(monkeypatch):
    monkeypatch.setenv("SKE_INTERNAL_TOKEN", "t\u00f6ken")

    assert is_internal("true", "t\u00f6ken") is False


def test_the_queue_answers_the_platforms_shape(routes, runner):
    reply = routes.dispatch("POST", "/__ske/queue", "true", INTERNAL_TOKEN, queue_body("a", "b", timeout=60, tries=3))

    assert reply.status == 200
    assert reply.body == {
        "processed": 2,
        "outcomes": [
            {"message_id": "a", "deleted": True, "released": False, "release_delay": None, "failed": False, "dead_letter": False, "attempts": 1, "error": None},
            {"message_id": "b", "deleted": True, "released": False, "release_delay": None, "failed": False, "dead_letter": False, "attempts": 1, "error": None},
        ],
    }
    assert runner.calls[0][1] == {"timeout": 60, "tries": 3}


def test_the_batch_counts_from_when_the_request_arrived(routes, runner):
    routes.dispatch("POST", "/__ske/queue", "true", INTERNAL_TOKEN, queue_body("a"), 1234.5)

    assert runner.calls[0][2] == 1234.5


@pytest.mark.parametrize(("header", "token"), [(None, INTERNAL_TOKEN), ("false", INTERNAL_TOKEN), ("1", INTERNAL_TOKEN), ("true", None), ("true", "wrong-token")])
def test_the_queue_without_the_internal_headers_does_not_exist(routes, runner, header, token):
    reply = routes.dispatch("POST", "/__ske/queue", header, token, queue_body("a"))

    assert (reply.status, reply.body) == (404, {"error": "not found"})
    assert runner.calls == []


def test_other_internal_paths_do_not_exist(routes):
    assert routes.dispatch("POST", "/__ske/cli", "true", INTERNAL_TOKEN, b"{}").status == 404
    assert routes.dispatch("POST", "/__ske/scheduler", "true", INTERNAL_TOKEN, b"{}").status == 404


def test_the_queue_only_takes_post(routes):
    assert routes.dispatch("GET", "/__ske/queue", "true", INTERNAL_TOKEN, b"").status == 405


def test_health_answers_without_the_header(routes):
    reply = routes.dispatch("GET", "/__ske/health", None, None, b"")

    assert (reply.status, reply.body) == (200, {"status": "ok"})


@pytest.mark.parametrize("body", [b"not json", b"[1, 2]"])
def test_an_unreadable_batch_answers_400_so_the_platform_redelivers_it(routes, body):
    assert routes.dispatch("POST", "/__ske/queue", "true", INTERNAL_TOKEN, body).status == 400


def test_a_batch_with_no_records_reports_none(routes):
    assert routes.dispatch("POST", "/__ske/queue", "true", INTERNAL_TOKEN, b"{}").body == {"processed": 0, "outcomes": []}


def test_an_application_that_cannot_run_jobs_answers_500():
    def broken():
        raise ModuleNotFoundError("No module named 'celery'")

    reply = Routes(broken).dispatch("POST", "/__ske/queue", "true", INTERNAL_TOKEN, queue_body("a"))

    assert reply.status == 500
    assert "celery" in reply.body["error"]


def test_routes_handle_only_the_internal_prefix():
    assert Routes.handles("/__ske/queue")
    assert not Routes.handles("/__skeleton")
    assert not Routes.handles("/")
