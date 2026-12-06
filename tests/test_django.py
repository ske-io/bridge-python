import json
import logging
import os
from types import SimpleNamespace

import django
import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import Client

from ske_bridge.celery import NoCeleryApp
from ske_bridge.django.apps import MIDDLEWARE, SMTP_BACKEND, install_middleware, trust_forwarded_proto, use_cache_prefix, use_mail_service
from tests.conftest import INTERNAL, REFUSED, define_task, internal_token, record


@pytest.fixture(scope="module", autouse=True)
def django_project():
    os.environ["DJANGO_SETTINGS_MODULE"] = "tests.django_project.settings"
    os.environ["SKE_PROJECT_TYPE"] = "django"
    try:
        django.setup()
    finally:
        del os.environ["SKE_PROJECT_TYPE"]


@pytest.fixture
def client(platform):
    return Client(enforce_csrf_checks=True)


def queue(client, records, internal=True, **options):
    headers = INTERNAL if internal else {}
    payload = {"source": "sqs", "records": records}
    if options:
        payload["options"] = options
    return client.post("/__ske/queue", json.dumps(payload), content_type="application/json", headers=headers)


def test_the_app_puts_its_middleware_first_on_the_platform():
    from django.conf import settings

    assert settings.MIDDLEWARE[0] == MIDDLEWARE
    assert settings.MIDDLEWARE.count(MIDDLEWARE) == 1


def test_install_middleware_keeps_a_listed_position():
    settings = SimpleNamespace(MIDDLEWARE=("a", MIDDLEWARE))

    install_middleware(settings)

    assert list(settings.MIDDLEWARE) == ["a", MIDDLEWARE]


def test_the_app_leaves_middleware_alone_off_the_platform(monkeypatch):
    from django.apps import apps
    from django.conf import settings

    before = list(settings.MIDDLEWARE)
    monkeypatch.setattr(settings, "MIDDLEWARE", [m for m in before if m != MIDDLEWARE])

    apps.get_app_config("ske_bridge").ready()

    assert MIDDLEWARE not in settings.MIDDLEWARE


def test_the_queue_runs_a_batch_past_host_csrf_and_upload_limits(client, publish):
    from tests.celery_app import calls

    records = [record(publish("tests.add", (i, i)), message_id=f"m{i}") for i in range(3)]

    response = queue(client, records)

    assert response.status_code == 200
    body = response.json()
    assert body["processed"] == 3
    assert [o["deleted"] for o in body["outcomes"]] == [True, True, True]
    assert calls == [("add", 0, 0), ("add", 1, 1), ("add", 2, 2)]


def test_the_queue_reports_a_partial_batch(client, publish):
    response = queue(client, [record(publish("tests.add", (1, 1)), message_id="ok"), record(publish("tests.fail"), message_id="bad")])

    outcomes = {o["message_id"]: o for o in response.json()["outcomes"]}
    assert outcomes["ok"]["deleted"]
    assert outcomes["bad"]["failed"] and outcomes["bad"]["dead_letter"]


def test_the_queue_needs_the_internal_header(client, publish):
    response = queue(client, [record(publish("tests.add", (1, 1)))], internal=False)

    assert response.status_code == 404
    assert response.json() == {"error": "not found"}


@pytest.mark.parametrize(("token", "headers"), REFUSED)
def test_the_queue_needs_the_platforms_token(client, publish, monkeypatch, token, headers):
    from tests.celery_app import calls

    internal_token(monkeypatch, token)
    body = json.dumps({"source": "sqs", "records": [record(publish("tests.add", (1, 1)))]})
    response = client.post("/__ske/queue", body, content_type="application/json", headers=headers)

    assert (response.status_code, response.json()) == (404, {"error": "not found"})
    assert calls == []


def test_the_token_is_read_when_the_request_arrives(client, publish, monkeypatch):
    monkeypatch.setenv("SKE_INTERNAL_TOKEN", "rotated")
    body = json.dumps({"source": "sqs", "records": [record(publish("tests.add", (1, 1)))]})
    response = client.post("/__ske/queue", body, content_type="application/json", headers={**INTERNAL, "X-Ske-Internal-Token": "rotated"})

    assert response.status_code == 200


def test_csrf_still_guards_the_applications_own_posts(client):
    assert client.post("/", {}, headers={"host": "app.example.com"}).status_code == 403


def test_a_missing_celery_app_answers_500(client, publish, monkeypatch):
    import ske_bridge.django.middleware as middleware
    from ske_bridge.routes import Routes

    def no_app():
        from ske_bridge.celery import NoCeleryApp

        raise NoCeleryApp("no Celery app is configured")

    monkeypatch.setattr(middleware, "routes", Routes(no_app))
    response = queue(client, [record(publish("tests.add", (1, 1)))])

    assert response.status_code == 500
    assert "no Celery app" in response.json()["error"]


def test_the_queue_runs_jobs_and_tasks_in_one_batch(client, publish):
    import uuid

    from ske_bridge.jobs import job
    from ske_bridge.jobs.message import JobMessage, encode
    from tests.celery_app import calls

    seen = []

    @job("django-job")
    def handler(payload, ctx):
        from django.db import connection

        seen.append((payload, connection.vendor))

    body = encode(JobMessage("django-job", {"user_id": 7}, str(uuid.uuid4())))
    response = queue(client, [record(body, message_id="job"), record(publish("tests.add", (1, 1)), message_id="task")])

    assert response.status_code == 200
    assert [(o["message_id"], o["deleted"]) for o in response.json()["outcomes"]] == [("job", True), ("task", True)]
    assert seen == [({"user_id": 7}, "sqlite")]
    assert calls == [("add", 1, 1)]


def test_the_queue_runs_jobs_without_a_celery_app(client, monkeypatch):
    import uuid

    from ske_bridge.celery import NoCeleryApp
    from ske_bridge.jobs import job
    from ske_bridge.jobs.message import JobMessage, encode

    def no_app():
        raise NoCeleryApp("no Celery app is configured")

    monkeypatch.setattr("ske_bridge.celery.find_app", no_app)
    job("django-only-job")(lambda payload, ctx: None)

    response = queue(client, [record(encode(JobMessage("django-only-job", None, str(uuid.uuid4()))))])

    assert response.status_code == 200 and response.json()["outcomes"][0]["deleted"]


def test_health_answers_for_readiness(client):
    response = client.get("/__ske/health")

    assert (response.status_code, response.json()) == (200, {"status": "ok"})


def test_other_paths_reach_the_application(client):
    # The application's own host check still applies to its own routes.
    assert client.get("/").status_code == 400
    assert client.get("/", headers={"host": "app.example.com"}).content == b"home"


def test_ske_schedule_sends_the_due_entries(platform, sqs_sent, monkeypatch, capsys):
    import ske_bridge.celery.scheduler as scheduler
    from tests.test_scheduler import MONDAY_0930_PARIS

    monkeypatch.setattr(scheduler, "current_minute", lambda: MONDAY_0930_PARIS)

    call_command("ske_schedule")

    out = capsys.readouterr().out
    assert "sent every-minute (tests.record)" in out
    assert "sent weekday-mornings (tests.record)" in out
    assert len(sqs_sent) == 3


def test_ske_schedule_fails_when_an_entry_cannot_be_sent(platform, celery_app, monkeypatch):
    monkeypatch.setitem(celery_app.conf, "beat_schedule", {"bad": {"task": "tests.record", "schedule": 60, "options": {"queue": "nowhere"}}})

    with pytest.raises(CommandError, match="1 scheduled task"):
        call_command("ske_schedule")


def test_manage_py_ske_schedule_runs_the_tasks_after_the_beat_entries(platform, sqs_sent, monkeypatch, capsys):
    import ske_bridge.celery.scheduler as scheduler
    from tests.test_scheduler import MONDAY_0930_PARIS

    monkeypatch.setattr(scheduler, "current_minute", lambda: MONDAY_0930_PARIS)
    define_task("* * * * *", "native", lambda: print("native ran"))

    call_command("ske_schedule")

    out = capsys.readouterr().out.splitlines()
    assert out[:3] == [line for line in out if line.startswith("sent ")]
    assert out[3:5] == ["native ran", out[4]] and out[4].startswith("ran native in ")


def test_manage_py_ske_schedule_runs_tasks_without_a_celery_app(monkeypatch, capsys):
    import ske_bridge.django.management.commands.ske_schedule as command


    def no_celery():
        raise NoCeleryApp("no Celery app is configured")

    monkeypatch.setattr(command, "find_app", no_celery)
    define_task("* * * * *", "native")
    monkeypatch.setenv("SKE_SCHEDULED_AT", "2026-03-04T10:01:00Z")

    call_command("ske_schedule")
    assert capsys.readouterr().out.startswith("ran native in ")

    define_task("* * * * *", "broken", lambda: 1 / 0)
    with pytest.raises(CommandError, match="1 scheduled task\\(s\\) failed: broken"):
        call_command("ske_schedule")


def test_manage_py_ske_schedule_without_tasks_or_a_celery_app_names_both(monkeypatch):
    import ske_bridge.django.management.commands.ske_schedule as command

    def no_celery():
        raise NoCeleryApp("no Celery app is configured")

    monkeypatch.setattr(command, "find_app", no_celery)

    with pytest.raises(CommandError, match="no scheduled tasks are defined .*from AppConfig.ready\\(\\)\\?\\) and no Celery app is configured"):
        call_command("ske_schedule")


def test_manage_py_ske_schedule_runs_each_task_inside_connection_upkeep(monkeypatch):
    import django.db
    from django.apps import apps

    import ske_bridge.django.management.commands.ske_schedule as command

    # As the app's ready() sets it up; the test fixtures reset it.
    apps.get_app_config("ske_bridge").ready()
    events = []
    monkeypatch.setattr(django.db, "close_old_connections", lambda **kwargs: events.append("close old connections"))
    monkeypatch.setattr(command, "find_app", lambda: (_ for _ in ()).throw(NoCeleryApp("none")))
    define_task("* * * * *", "one", lambda: events.append("one"))
    define_task("* * * * *", "two", lambda: events.append("two"))

    call_command("ske_schedule")

    assert events == ["close old connections", "one", "close old connections"] * 1 + ["close old connections", "two", "close old connections"]


def test_in_django_a_task_without_a_time_zone_is_read_in_settings_time_zone(monkeypatch, capsys):
    from django.conf import settings

    import ske_bridge.django.management.commands.ske_schedule as command

    monkeypatch.setattr(command, "find_app", lambda: (_ for _ in ()).throw(NoCeleryApp("none")))
    # Django's default, which it applies to the process as TZ.
    assert settings.TIME_ZONE == "America/Chicago" == os.environ["TZ"]
    define_task("0 4 * * *", "four-in-chicago")
    # 10:00 UTC is 04:00 in Chicago in March, before daylight saving time.
    monkeypatch.setenv("SKE_SCHEDULED_AT", "2026-03-04T10:00:00Z")

    call_command("ske_schedule")

    assert capsys.readouterr().out.startswith("ran four-in-chicago in ")


FORWARDED = {
    "host": "app.example.com",
    "x-forwarded-for": "203.0.113.9, 198.51.100.7",
    "x-forwarded-proto": "https",
    "x-forwarded-host": "app.example.com",
    "x-forwarded-port": "443",
}


def test_the_client_is_the_address_the_platform_appended(client):
    seen = client.get("/client", headers=FORWARDED, REMOTE_ADDR="127.0.0.1").json()

    assert seen == {"remote_addr": "198.51.100.7", "secure": True, "url": "https://app.example.com/"}


def test_a_forwarded_for_entry_that_is_not_an_address_leaves_the_connections(client):
    seen = client.get("/client", headers={**FORWARDED, "x-forwarded-for": "198.51.100.7, unknown"}, REMOTE_ADDR="127.0.0.1").json()

    assert seen["remote_addr"] == "127.0.0.1"


def test_without_forwarded_headers_nothing_changes(client):
    seen = client.get("/client", headers={"host": "app.example.com"}, REMOTE_ADDR="127.0.0.1").json()

    assert seen == {"remote_addr": "127.0.0.1", "secure": False, "url": "http://app.example.com/"}


def test_off_the_platform_the_middleware_trusts_nothing():
    seen = Client().get("/client", headers={**FORWARDED, "x-forwarded-proto": "http"}, REMOTE_ADDR="127.0.0.1").json()

    assert seen["remote_addr"] == "127.0.0.1"


def test_the_app_trusts_the_forwarded_proto_on_the_platform():
    from django.conf import settings

    assert settings.SECURE_PROXY_SSL_HEADER == ("HTTP_X_FORWARDED_PROTO", "https")


def test_a_projects_own_proxy_ssl_header_is_kept():
    settings = SimpleNamespace(SECURE_PROXY_SSL_HEADER=("HTTP_X_SCHEME", "https"))

    trust_forwarded_proto(settings)

    assert settings.SECURE_PROXY_SSL_HEADER == ("HTTP_X_SCHEME", "https")


def project_mail_settings(**overrides):
    return SimpleNamespace(**{
        "EMAIL_BACKEND": SMTP_BACKEND,
        "EMAIL_HOST": "smtp.example.com",
        "EMAIL_PORT": 587,
        "EMAIL_USE_TLS": True,
        "EMAIL_USE_SSL": False,
        "EMAIL_HOST_USER": "app",
        "EMAIL_HOST_PASSWORD": "secret",
        **overrides,
    })


@pytest.fixture
def mail_service(platform, monkeypatch):
    monkeypatch.setenv("MAIL_HOST", "127.0.0.1")
    monkeypatch.setenv("MAIL_PORT", "2525")


def test_smtp_mail_goes_to_the_platforms_mail_service(mail_service):
    settings = project_mail_settings()

    use_mail_service(settings)

    assert vars(settings) == {
        "EMAIL_BACKEND": SMTP_BACKEND,
        "EMAIL_HOST": "127.0.0.1",
        "EMAIL_PORT": 2525,
        "EMAIL_USE_TLS": False,
        "EMAIL_USE_SSL": False,
        "EMAIL_HOST_USER": "",
        "EMAIL_HOST_PASSWORD": "",
    }


def test_the_default_backend_is_smtp(mail_service):
    settings = project_mail_settings()
    del settings.EMAIL_BACKEND

    use_mail_service(settings)

    assert settings.EMAIL_HOST == "127.0.0.1"


@pytest.mark.parametrize("backend", [
    "django.core.mail.backends.console.EmailBackend",
    "django.core.mail.backends.locmem.EmailBackend",
    "anymail.backends.amazon_ses.EmailBackend",
])
def test_other_backends_are_left_alone(mail_service, backend):
    settings = project_mail_settings(EMAIL_BACKEND=backend)

    use_mail_service(settings)

    assert settings.EMAIL_HOST == "smtp.example.com" and settings.EMAIL_HOST_USER == "app"


@pytest.mark.parametrize("env", [{}, {"MAIL_HOST": "127.0.0.1"}, {"MAIL_PORT": "2525"}, {"MAIL_HOST": "127.0.0.1", "MAIL_PORT": "smtp"}])
def test_without_a_usable_mail_service_the_settings_are_the_projects(platform, monkeypatch, env):
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    settings = project_mail_settings()

    use_mail_service(settings)

    assert settings.EMAIL_HOST == "smtp.example.com"


def test_off_the_platform_the_settings_are_the_projects(monkeypatch):
    monkeypatch.setenv("MAIL_HOST", "127.0.0.1")
    monkeypatch.setenv("MAIL_PORT", "2525")
    settings = project_mail_settings()

    use_mail_service(settings)

    assert settings.EMAIL_HOST == "smtp.example.com"


def test_djangos_smtp_backend_delivers_to_the_service_without_tls_or_login(mail_service, smtp_catcher, monkeypatch):
    from django.conf import settings
    from django.core.mail import send_mail
    from django.test import override_settings

    monkeypatch.setenv("MAIL_PORT", str(smtp_catcher.port))
    configured = project_mail_settings()
    use_mail_service(configured)

    with override_settings(**vars(configured)):
        send_mail("hi", "hello", "app@example.com", ["user@example.com"])

    assert b"Subject: hi" in smtp_catcher.messages[0]
    assert settings.EMAIL_BACKEND == SMTP_BACKEND


@pytest.fixture
def down(platform, monkeypatch):
    monkeypatch.setenv("MAINTENANCE_MODE", "true")
    monkeypatch.setenv("MAINTENANCE_MODE_SECRET", "preview-secret")
    monkeypatch.setenv("SKE_MAINTENANCE_BYPASS_TOKEN", BYPASS_TOKEN)


BYPASS_TOKEN = "6f1c0e9a4b7d2385f0a1c3e5b7d9f1a3c5e7092b4d6f8a1c3e5b7d9f1a3c5e70"


SITE = {"host": "app.example.com", "x-forwarded-proto": "https"}


def test_maintenance_answers_503_with_the_projects_template(down, client):
    response = client.get("/orders", headers=SITE)

    assert response.status_code == 503
    assert response.content.decode().strip() == "<h1>BACK SOON</h1>"


def test_maintenance_falls_back_to_a_minimal_page(down, client):
    from django.test import override_settings

    from ske_bridge.maintenance import DEFAULT_PAGE

    with override_settings(TEMPLATES=[]):
        response = client.get("/", headers=SITE)

    assert response.status_code == 503
    assert response.content == DEFAULT_PAGE


def test_maintenance_keeps_readiness_and_the_queue(down, client, publish):
    assert client.get("/__ske/health").status_code == 200
    assert queue(client, [record(publish("tests.add", (1, 1)))]).json()["outcomes"][0]["deleted"]


def test_the_platforms_warmup_request_passes_maintenance(down, client):
    assert client.get("/", headers={**SITE, **INTERNAL}).status_code == 200


@pytest.mark.parametrize(("token", "headers"), REFUSED)
def test_a_warmup_request_without_the_platforms_token_gets_maintenance(down, client, monkeypatch, token, headers):
    internal_token(monkeypatch, token)

    assert client.get("/", headers={**SITE, **headers}).status_code == 503


@pytest.mark.parametrize("secret", [None, "preview-secret"])
def test_the_platforms_maintenance_bypass_header_lets_the_request_in(down, client, monkeypatch, secret):
    if secret is None:
        monkeypatch.delenv("MAINTENANCE_MODE_SECRET")

    response = client.get("/", headers={**SITE, "SKE-Maintenance-Bypass": BYPASS_TOKEN})

    assert response.status_code == 200
    assert response.content == b"home"
    assert "Set-Cookie" not in response
    assert client.get("/", headers=SITE).status_code == 503


@pytest.mark.parametrize("value", ["", "1", "true", BYPASS_TOKEN[:-1], BYPASS_TOKEN + "0", BYPASS_TOKEN.upper(), f"{BYPASS_TOKEN}, {BYPASS_TOKEN}", "é"])
def test_other_maintenance_bypass_header_values_do_not_let_the_request_in(down, client, value):
    response = client.get("/", headers={**SITE, "SKE-Maintenance-Bypass": value})

    assert response.status_code == 503


@pytest.mark.parametrize(("token", "value"), [(None, "1"), (None, ""), ("", ""), ("", "1")])
def test_the_maintenance_bypass_header_is_ignored_without_a_platform_token(down, client, monkeypatch, token, value):
    # A platform that sets no token may also pass along a client's copy of
    # the header, so the header alone must never let a request in.
    monkeypatch.delenv("SKE_MAINTENANCE_BYPASS_TOKEN")
    if token is not None:
        monkeypatch.setenv("SKE_MAINTENANCE_BYPASS_TOKEN", token)

    response = client.get("/", headers={**SITE, "SKE-Maintenance-Bypass": value})

    assert response.status_code == 503


def test_the_maintenance_bypass_header_leaves_the_secret_path_to_the_app(down, client):
    from types import ModuleType

    from django.http import HttpResponse
    from django.test import override_settings
    from django.urls import path

    urls = ModuleType("secret_page_urls")
    urls.urlpatterns = [path("preview-secret", lambda request: HttpResponse("secret page"))]
    with override_settings(ROOT_URLCONF=urls):
        response = client.get("/preview-secret", headers={**SITE, "SKE-Maintenance-Bypass": BYPASS_TOKEN})

    assert response.status_code == 200
    assert response.content == b"secret page"
    assert "Set-Cookie" not in response


def test_the_secret_sets_a_cookie_that_lets_the_visitor_in(down, client):
    bypass = client.get("/preview-secret", headers=SITE)

    assert bypass.status_code == 302 and bypass["Location"] == "/"
    assert "Secure" in bypass["Set-Cookie"] and "HttpOnly" in bypass["Set-Cookie"]
    cookie = bypass["Set-Cookie"].split(";", 1)[0]
    assert client.get("/", headers={**SITE, "cookie": cookie}).content == b"home"


def test_without_maintenance_the_secret_is_an_ordinary_path(platform, client):
    assert client.get("/preview-secret", headers=SITE).status_code == 404


def test_the_request_id_reaches_the_logs(client):
    assert client.get("/request-id", headers={**SITE, "x-request-id": "req-9"}).content == b"req-9"


def test_the_app_writes_its_logs_in_the_platforms_format():
    from ske_bridge.logging import JsonFormatter

    root = logging.getLogger()
    assert any(isinstance(h.formatter, JsonFormatter) for h in root.handlers)
    # Django's own console handler would write each record a second time.
    assert not any(type(h) is logging.StreamHandler for h in logging.getLogger("django").handlers)


def project_cache_settings(**default):
    return SimpleNamespace(
        CACHES={
            "default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache", **default},
            "sessions": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache", "KEY_PREFIX": "sess"},
        }
    )


def cache_key(settings, alias="default", key="greeting"):
    """The key Django's cache backend writes for ``key`` with these settings."""
    from django.core.cache.backends.locmem import LocMemCache

    params = settings.CACHES[alias]
    return LocMemCache(f"test-{alias}", params).make_key(key)


def test_two_previews_write_different_cache_keys(monkeypatch):
    keys = []
    for prefix in ("shop-pr-1:cache:", "shop-pr-2:cache:"):
        monkeypatch.setenv("SKE_CACHE_PREFIX", prefix)
        settings = project_cache_settings()
        use_cache_prefix(settings)
        keys.append(cache_key(settings))

    assert keys == ["shop-pr-1:cache::1:greeting", "shop-pr-2:cache::1:greeting"]


def test_every_cache_alias_gets_the_prefix_before_its_own(monkeypatch):
    monkeypatch.setenv("SKE_CACHE_PREFIX", "shop-pr-1:cache:")
    settings = project_cache_settings(KEY_PREFIX="myapp")

    use_cache_prefix(settings)

    assert settings.CACHES["default"]["KEY_PREFIX"] == "shop-pr-1:cache:myapp"
    assert settings.CACHES["sessions"]["KEY_PREFIX"] == "shop-pr-1:cache:sess"


def test_caches_are_left_alone_without_a_prefix(monkeypatch):
    monkeypatch.delenv("SKE_CACHE_PREFIX", raising=False)
    settings = project_cache_settings(KEY_PREFIX="myapp")

    use_cache_prefix(settings)

    assert settings.CACHES["default"]["KEY_PREFIX"] == "myapp"
    assert settings.CACHES["sessions"]["KEY_PREFIX"] == "sess"
    assert cache_key(settings) == "myapp:1:greeting"


class BuiltCaches:
    """The cache handler's view of the backends already built in this thread."""

    def __init__(self, *backends):
        self.backends = backends

    def all(self, initialized_only=False):
        return list(self.backends)


def test_a_backend_built_before_the_app_is_ready_gets_the_prefix(monkeypatch):
    from django.core.cache.backends.locmem import LocMemCache

    monkeypatch.setenv("SKE_CACHE_PREFIX", "shop-pr-1:cache:")
    settings = project_cache_settings(KEY_PREFIX="myapp")
    # Another app used the cache in its own ready(), before this one.
    built = LocMemCache("built-early", dict(settings.CACHES["default"]))

    use_cache_prefix(settings, BuiltCaches(built))

    assert built.make_key("greeting") == "shop-pr-1:cache:myapp:1:greeting"


def test_the_prefix_is_applied_when_the_app_config_is_created(platform, monkeypatch):
    """App configs are created before any app's models or ready() run, so a
    cache another app builds then, in any thread, has the prefix."""
    import ske_bridge.django as module
    from django.conf import settings

    from ske_bridge.django.apps import SkeBridgeConfig

    monkeypatch.setenv("SKE_CACHE_PREFIX", "shop-pr-1:cache:")
    monkeypatch.setattr(settings, "CACHES", {"default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache", "KEY_PREFIX": "myapp"}})

    SkeBridgeConfig("ske_bridge.django", module)

    assert settings.CACHES["default"]["KEY_PREFIX"] == "shop-pr-1:cache:myapp"


@pytest.mark.parametrize("on_platform", [True, False])
def test_a_django_app_with_the_bridge_is_not_wrapped(on_platform, monkeypatch):
    from django.core.handlers.asgi import ASGIHandler
    from django.core.handlers.wsgi import WSGIHandler

    from ske_bridge import asgi, wsgi
    from ske_bridge.generic import AlreadyIntegrated

    if on_platform:
        monkeypatch.setenv("SKE_ENVIRONMENT", "production")
    with pytest.raises(AlreadyIntegrated, match="this Django app has ske_bridge.django already"):
        wsgi.wrap(WSGIHandler())
    with pytest.raises(AlreadyIntegrated, match="this Django app has ske_bridge.django already"):
        asgi.wrap(ASGIHandler())
