import ssl

import pytest

from ske_bridge.database import connect_args, prepared_statements, sqlalchemy

CA = "/opt/ske/certificates/connectors/provider.pem"

# A self-signed certificate with the subject "Test Root", standing in for a
# provider's root.
A_CERTIFICATE = """\
-----BEGIN CERTIFICATE-----
MIIBfjCCASWgAwIBAgIUbR4H200Wq4zVmu99kOGBLG/vx4YwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJVGVzdCBSb290MCAXDTI2MTIxMzIyMTAwOVoYDzIxMjYxMTE5
MjIxMDA5WjAUMRIwEAYDVQQDDAlUZXN0IFJvb3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAASZ7bbMrdPnglXb65bnHGG5m0zMJ1k9XN+bEL1Q3Um43aCZgW2ucXjG
agJ+L6lykxZ1zaamFQg+t/lBgdsR62Aqo1MwUTAdBgNVHQ4EFgQUHdpNXIyR2HHC
8vlWhdwSYilqzjIwHwYDVR0jBBgwFoAUHdpNXIyR2HHC8vlWhdwSYilqzjIwDwYD
VR0TAQH/BAUwAwEB/zAKBggqhkjOPQQDAgNHADBEAiBB/YyS18n8vCjAB6Y3FaPX
Y7ckZQ9Pm7dJmDyzdOOTtwIgFcngHFI6h/WjKtrLD+Q+G30f38l3JLM1g3g5kDmn
6pg=
-----END CERTIFICATE-----
"""


@pytest.mark.parametrize("value", ["false", "0", "off", "no", " FALSE ", "Off"])
def test_prepared_statements_off(monkeypatch, value):
    monkeypatch.setenv("SKE_DATABASE_PREPARED_STATEMENTS", value)
    assert prepared_statements() is False


@pytest.mark.parametrize("value", [None, "", "true", "1", "on", "yes", "maybe"])
def test_prepared_statements_on(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("SKE_DATABASE_PREPARED_STATEMENTS", raising=False)
    else:
        monkeypatch.setenv("SKE_DATABASE_PREPARED_STATEMENTS", value)
    assert prepared_statements() is True


@pytest.mark.parametrize(("driver", "expected"), [
    ("psycopg", {"prepare_threshold": None}),
    ("asyncpg", {"statement_cache_size": 0}),
    ("psycopg2", {}),
])
def test_connect_args_without_prepares(monkeypatch, driver, expected):
    monkeypatch.setenv("SKE_DATABASE_PREPARED_STATEMENTS", "false")
    assert connect_args(driver) == expected


@pytest.mark.parametrize("driver", ["psycopg", "asyncpg", "psycopg2"])
def test_connect_args_with_prepares(monkeypatch, driver):
    monkeypatch.delenv("SKE_DATABASE_PREPARED_STATEMENTS", raising=False)
    assert connect_args(driver) == {}


@pytest.mark.parametrize("value", [None, "false"])
def test_connect_args_refuses_another_driver(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("SKE_DATABASE_PREPARED_STATEMENTS", raising=False)
    else:
        monkeypatch.setenv("SKE_DATABASE_PREPARED_STATEMENTS", value)
    with pytest.raises(ValueError, match="pg8000"):
        connect_args("pg8000")


@pytest.mark.parametrize(("driver", "expected"), [
    ("psycopg", {"prepare_threshold": None}),
    ("psycopg_async", {"prepare_threshold": None}),
    ("asyncpg", {"statement_cache_size": 0, "prepared_statement_cache_size": 0}),
    ("psycopg2", {}),
])
def test_sqlalchemy_without_prepares(monkeypatch, driver, expected):
    monkeypatch.setenv("SKE_DATABASE_PREPARED_STATEMENTS", "false")
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p%40@h:6543/db")
    assert sqlalchemy(driver) == {"url": f"postgresql+{driver}://u:p%40@h:6543/db", "connect_args": expected}


def test_sqlalchemy_with_prepares_keeps_libpq_settings(monkeypatch):
    monkeypatch.delenv("SKE_DATABASE_PREPARED_STATEMENTS", raising=False)
    url = f"postgres://u:p@h:5432/db?sslmode=verify-full&sslrootcert={CA}"
    assert sqlalchemy("psycopg", url) == {"url": f"postgresql+psycopg://u:p@h:5432/db?sslmode=verify-full&sslrootcert={CA}", "connect_args": {}}


def test_sqlalchemy_asyncpg_gets_sslmode_as_its_ssl_argument(monkeypatch):
    monkeypatch.delenv("SKE_DATABASE_PREPARED_STATEMENTS", raising=False)
    assert sqlalchemy("asyncpg", "postgresql://u:p@h/db?sslmode=require&command_timeout=5") == {
        "url": "postgresql+asyncpg://u:p@h/db?command_timeout=5",
        "connect_args": {"ssl": "require"},
    }


def test_sqlalchemy_asyncpg_keeps_its_own_settings_encoded(monkeypatch):
    monkeypatch.delenv("SKE_DATABASE_PREPARED_STATEMENTS", raising=False)
    options = sqlalchemy("asyncpg", "postgresql://u:p@h/db?krbsrvname=post%20gres&sslmode=require&target_session_attrs=read-write")
    assert options["url"] == "postgresql+asyncpg://u:p@h/db?krbsrvname=post%20gres&target_session_attrs=read-write"


def test_sqlalchemy_asyncpg_refuses_libpq_settings_it_cannot_take(monkeypatch):
    monkeypatch.delenv("SKE_DATABASE_PREPARED_STATEMENTS", raising=False)
    with pytest.raises(ValueError, match="application_name, connect_timeout"):
        sqlalchemy("asyncpg", "postgresql://u:p@h/db?sslmode=require&connect_timeout=5&application_name=shop")


def test_sqlalchemy_asyncpg_without_sslmode_checks_no_certificate(monkeypatch):
    monkeypatch.delenv("SKE_DATABASE_PREPARED_STATEMENTS", raising=False)
    assert sqlalchemy("asyncpg", f"postgresql://u:p@h/db?sslrootcert={CA}") == {"url": "postgresql+asyncpg://u:p@h/db", "connect_args": {}}


@pytest.mark.parametrize(("mode", "check_hostname"), [("verify-full", True), ("verify-ca", False), ("require", False)])
def test_sqlalchemy_asyncpg_trusts_only_the_root_certificate(monkeypatch, tmp_path, mode, check_hostname):
    monkeypatch.setenv("SKE_DATABASE_PREPARED_STATEMENTS", "false")
    root = tmp_path / "provider.pem"
    root.write_text(A_CERTIFICATE)

    options = sqlalchemy("asyncpg", f"postgresql://u:p@h:6543/db?sslmode={mode}&sslrootcert={root}")

    assert options["url"] == "postgresql+asyncpg://u:p@h:6543/db"
    context = options["connect_args"].pop("ssl")
    assert options["connect_args"] == {"statement_cache_size": 0, "prepared_statement_cache_size": 0}
    assert isinstance(context, ssl.SSLContext)
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is check_hostname
    assert [c["subject"] for c in context.get_ca_certs()] == [((("commonName", "Test Root"),),)]


@pytest.mark.parametrize("url", ["mysql://u:p@h/db", "sqlite:///db.sqlite3"])
def test_sqlalchemy_refuses_another_database(url):
    with pytest.raises(ValueError):
        sqlalchemy("psycopg", url)


def test_sqlalchemy_refuses_another_driver():
    with pytest.raises(ValueError):
        sqlalchemy("pg8000", "postgresql://u:p@h/db")


def test_sqlalchemy_needs_a_url(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    with pytest.raises(ValueError):
        sqlalchemy("psycopg")
