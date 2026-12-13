"""The database's prepared statements.

When the environment's database is reached through a transaction pooler, the
platform sets ``SKE_DATABASE_PREPARED_STATEMENTS=false``. The pooler runs
each transaction on any of its server connections, so a statement prepared
under a name on one is missing on the next. Each driver has its own setting
for this, given in code rather than in ``DATABASE_URL`` (another driver would
send it to the server, which refuses it), and connect_args() gives it.
"""

from __future__ import annotations

from typing import Any

from ske_bridge import environment

VARIABLE = "SKE_DATABASE_PREPARED_STATEMENTS"

# The connect arguments that keep each driver from naming statements.
# psycopg 2 never prepares a statement on the server, so it needs none.
# SQLAlchemy's asyncpg dialect keeps prepared statements of its own as well,
# so through SQLAlchemy asyncpg also gets the dialect's cache size.
_WITHOUT_PREPARES: dict[str, dict[str, Any]] = {
    "psycopg": {"prepare_threshold": None},
    "asyncpg": {"statement_cache_size": 0},
    "psycopg2": {},
}
_SQLALCHEMY_WITHOUT_PREPARES: dict[str, dict[str, Any]] = {
    "asyncpg": {"statement_cache_size": 0, "prepared_statement_cache_size": 0},
    "psycopg_async": {"prepare_threshold": None},
}


def prepared_statements() -> bool:
    """Whether the database lets the application keep named prepared
    statements: False when ``SKE_DATABASE_PREPARED_STATEMENTS`` is false, 0,
    off or no (any case), True when it is unset, empty or anything else."""
    value = environment.get(VARIABLE)
    return value is None or value.strip().lower() not in ("false", "0", "off", "no")


def connect_args(driver: str) -> dict[str, Any]:
    """The connect arguments a driver needs when prepared_statements() is
    False, else ``{}``, as it is for a URL of another database.

    ``driver`` is the driver used on its own, ``"psycopg"`` (psycopg 3),
    ``"asyncpg"`` or ``"psycopg2"``::

        conn = psycopg.connect(url, **ske_bridge.database.connect_args("psycopg"))

    or a SQLAlchemy URL, whose driver it reads (``postgresql+psycopg://``,
    ``postgresql+psycopg_async://``, ``postgresql+asyncpg://``; a bare
    ``postgresql://`` is psycopg 2), for
    SQLAlchemy's ``connect_args``::

        engine = create_engine(url, connect_args=ske_bridge.database.connect_args(url))

    Another PostgreSQL driver raises ValueError when prepared statements are
    off, since its setting is unknown.
    """
    if prepared_statements():
        return {}

    scheme, sep, _ = driver.partition("://")
    if sep:
        dialect, _, name = scheme.lower().partition("+")
        if dialect not in ("postgresql", "postgres"):
            return {}
        name = name or "psycopg2"
        settings = _SQLALCHEMY_WITHOUT_PREPARES.get(name, _WITHOUT_PREPARES.get(name))
    else:
        name = driver.lower()
        settings = _WITHOUT_PREPARES.get(name)
    if settings is None:
        raise ValueError(f"unknown PostgreSQL driver {name!r}; use one of {', '.join(_WITHOUT_PREPARES)}")
    return dict(settings)
