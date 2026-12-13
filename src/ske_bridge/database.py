"""The database's prepared statements, and SQLAlchemy's engine arguments.

When the environment's database is reached through a transaction pooler, the
platform sets ``SKE_DATABASE_PREPARED_STATEMENTS=false``. The pooler runs
each transaction on any of its server connections, so a statement prepared
under a name on one is missing on the next. Each driver has its own setting
for this, given in code rather than in ``DATABASE_URL`` (another driver would
send it to the server, which refuses it): connect_args() gives it for a
driver used on its own, and sqlalchemy() gives SQLAlchemy its URL and
connect arguments.
"""

from __future__ import annotations

import ssl
from typing import Any
from urllib.parse import parse_qsl, urlencode

from ske_bridge import environment

VARIABLE = "SKE_DATABASE_PREPARED_STATEMENTS"

# The connect arguments that keep each driver from naming statements.
# psycopg 2 never prepares a statement on the server, so it needs none.
_WITHOUT_PREPARES: dict[str, dict[str, Any]] = {
    "psycopg": {"prepare_threshold": None},
    "asyncpg": {"statement_cache_size": 0},
    "psycopg2": {},
}

# The same through SQLAlchemy, by its driver names. Its asyncpg dialect keeps
# prepared statements of its own as well, so it gets the dialect's cache size.
_SQLALCHEMY_WITHOUT_PREPARES: dict[str, dict[str, Any]] = {
    "psycopg": {"prepare_threshold": None},
    "psycopg_async": {"prepare_threshold": None},
    "asyncpg": {"statement_cache_size": 0, "prepared_statement_cache_size": 0},
    "psycopg2": {},
}


def prepared_statements() -> bool:
    """Whether the database lets the application keep named prepared
    statements: False when ``SKE_DATABASE_PREPARED_STATEMENTS`` is false, 0,
    off or no (any case), True when it is unset, empty or anything else."""
    value = environment.get(VARIABLE)
    return value is None or value.strip().lower() not in ("false", "0", "off", "no")


def connect_args(driver: str) -> dict[str, Any]:
    """The connect arguments a driver used on its own needs when
    prepared_statements() is False, else ``{}``. ``driver`` is
    ``"psycopg"`` (psycopg 3), ``"asyncpg"`` or ``"psycopg2"``::

        conn = psycopg.connect(url, **ske_bridge.database.connect_args("psycopg"))

    Another driver raises ValueError when prepared statements are off, since
    its setting is unknown. For SQLAlchemy, use sqlalchemy()."""
    if prepared_statements():
        return {}
    settings = _WITHOUT_PREPARES.get(driver.lower())
    if settings is None:
        raise ValueError(f"unknown PostgreSQL driver {driver!r}; use one of {', '.join(_WITHOUT_PREPARES)}")
    return dict(settings)


def sqlalchemy(driver: str, url: str | None = None) -> dict[str, Any]:
    """SQLAlchemy's engine arguments for a PostgreSQL URL (by default
    ``DATABASE_URL``) through ``driver``: ``"psycopg"`` (psycopg 3, sync or
    async), ``"psycopg_async"``, ``"asyncpg"`` or ``"psycopg2"``. The result
    is ``{"url": ..., "connect_args": ...}``::

        engine = create_engine(**ske_bridge.database.sqlalchemy("psycopg"))
        engine = create_async_engine(**ske_bridge.database.sqlalchemy("asyncpg"))

    ``url`` gets the driver in its scheme (``postgresql+asyncpg://``).
    ``connect_args`` holds the driver's setting when prepared_statements() is
    False. For asyncpg, which takes no libpq settings, the URL's ``sslmode``
    and ``sslrootcert`` become its ``ssl`` argument: the mode, or a context
    that trusts only the ``sslrootcert`` file (checking the host name too
    with ``verify-full``)."""
    name = driver.lower()
    if name not in _SQLALCHEMY_WITHOUT_PREPARES:
        raise ValueError(f"unknown PostgreSQL driver {driver!r}; use one of {', '.join(_SQLALCHEMY_WITHOUT_PREPARES)}")
    url = url or environment.get("DATABASE_URL")
    if url is None:
        raise ValueError("no database URL: DATABASE_URL is not set")

    scheme, sep, rest = url.partition("://")
    if not sep or scheme.lower().partition("+")[0] not in ("postgresql", "postgres"):
        raise ValueError(f"{scheme!r} is not a PostgreSQL URL")

    args: dict[str, Any] = {} if prepared_statements() else dict(_SQLALCHEMY_WITHOUT_PREPARES[name])
    if name == "asyncpg":
        rest, tls = _asyncpg_tls(rest)
        if tls is not None:
            args["ssl"] = tls
    return {"url": f"postgresql+{name}://{rest}", "connect_args": args}


def _asyncpg_tls(rest: str) -> tuple[str, str | ssl.SSLContext | None]:
    """The URL without ``sslmode`` and ``sslrootcert``, and asyncpg's
    ``ssl`` argument for them. Other query settings keep their place."""
    base, sep, query = rest.partition("?")
    if not sep:
        return rest, None
    fragment = ""
    if "#" in query:
        query, _, fragment = query.partition("#")
        fragment = "#" + fragment

    settings = parse_qsl(query, keep_blank_values=True)
    values = dict(settings)
    mode, root = values.get("sslmode"), values.get("sslrootcert")
    if mode is None and root is None:
        return rest, None

    kept = [(k, v) for k, v in settings if k not in ("sslmode", "sslrootcert")]
    rest = base + ("?" + urlencode(kept) if kept else "") + fragment

    if root is None or mode in (None, "disable", "allow", "prefer"):
        return rest, mode
    # As asyncpg builds it for an sslrootcert in its own DSN: only this
    # authority is trusted, and libpq checks the host name only with
    # verify-full.
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cafile=root)
    context.check_hostname = mode == "verify-full"
    return rest, context
