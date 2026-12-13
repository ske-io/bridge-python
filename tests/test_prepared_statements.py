import pytest

from ske_bridge.database import connect_args, prepared_statements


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
    ("postgresql+psycopg://u:p@h/db", {"prepare_threshold": None}),
    ("asyncpg", {"statement_cache_size": 0}),
    ("postgresql+asyncpg://u:p@h/db", {"statement_cache_size": 0, "prepared_statement_cache_size": 0}),
    ("psycopg2", {}),
    ("postgresql://u:p@h/db", {}),
    ("postgres+psycopg2://u:p@h/db", {}),
    ("postgresql+psycopg_async://u:p@h/db", {"prepare_threshold": None}),
    ("mysql+pymysql://u:p@h/db", {}),
])
def test_connect_args_without_prepares(monkeypatch, driver, expected):
    monkeypatch.setenv("SKE_DATABASE_PREPARED_STATEMENTS", "false")
    assert connect_args(driver) == expected


@pytest.mark.parametrize("driver", ["psycopg", "asyncpg", "postgresql+psycopg://u:p@h/db", "pg8000", "postgresql+pg8000://u:p@h/db"])
def test_connect_args_with_prepares(monkeypatch, driver):
    monkeypatch.delenv("SKE_DATABASE_PREPARED_STATEMENTS", raising=False)
    assert connect_args(driver) == {}


@pytest.mark.parametrize("driver", ["pg8000", "postgresql+pg8000://u:secret@h/db"])
def test_connect_args_refuses_other_postgres_drivers_without_prepares(monkeypatch, driver):
    monkeypatch.setenv("SKE_DATABASE_PREPARED_STATEMENTS", "false")
    with pytest.raises(ValueError) as error:
        connect_args(driver)
    assert "secret" not in str(error.value)
