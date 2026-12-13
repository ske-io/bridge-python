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
from urllib.parse import parse_qsl, quote, urlencode

from ske_bridge import environment

_VARIABLE = "SKE_DATABASE_PREPARED_STATEMENTS"

# The connect arguments that keep each driver from naming statements.
# psycopg 2 never prepares a statement on the server, so it needs none.
_WITHOUT_PREPARES: dict[str, dict[str, Any]] = {
    "psycopg": {"prepare_threshold": None},
    "asyncpg": {"statement_cache_size": 0},
    "psycopg2": {},
}

# The query settings SQLAlchemy's asyncpg dialect passes on to
# asyncpg.connect() (and its own prepared statement cache size). Anything
# else in the URL makes asyncpg.connect() raise a TypeError.
_ASYNCPG_SETTINGS = frozenset({
    "passfile", "timeout", "statement_cache_size", "max_cached_statement_lifetime",
    "max_cacheable_statement_size", "command_timeout", "direct_tls", "server_settings",
    "target_session_attrs", "krbsrvname", "gsslib", "prepared_statement_cache_size",
})

# The same through SQLAlchemy, by its driver names. Its asyncpg dialect keeps
# prepared statements of its own as well, so it gets the dialect's cache size.
_SQLALCHEMY_WITHOUT_PREPARES: dict[str, dict[str, Any]] = {
    **_WITHOUT_PREPARES,
    "psycopg_async": _WITHOUT_PREPARES["psycopg"],
    "asyncpg": {**_WITHOUT_PREPARES["asyncpg"], "prepared_statement_cache_size": 0},
}


def prepared_statements() -> bool:
    """Whether the database lets the application keep named prepared
    statements: False when ``SKE_DATABASE_PREPARED_STATEMENTS`` is false, 0,
    off or no (any case), True when it is unset, empty or anything else."""
    value = environment.get(_VARIABLE)
    return value is None or value.strip().lower() not in ("false", "0", "off", "no")


def connect_args(driver: str) -> dict[str, Any]:
    """The connect arguments a driver used on its own needs when
    prepared_statements() is False, else ``{}``. ``driver`` is
    ``"psycopg"`` (psycopg 3), ``"asyncpg"`` or ``"psycopg2"``, and any other
    name raises ValueError::

        conn = psycopg.connect(url, **ske_bridge.database.connect_args("psycopg"))

    For SQLAlchemy, use sqlalchemy()."""
    settings = _driver_settings(_WITHOUT_PREPARES, driver)
    return {} if prepared_statements() else settings


def sqlalchemy(driver: str, url: str | None = None) -> dict[str, Any]:
    """SQLAlchemy's engine arguments for a PostgreSQL URL (by default
    ``DATABASE_URL``) through ``driver``: ``"psycopg"`` (psycopg 3, sync or
    async), ``"psycopg_async"``, ``"asyncpg"`` or ``"psycopg2"``. The result
    is ``{"url": ..., "connect_args": ...}``::

        engine = create_engine(**ske_bridge.database.sqlalchemy("psycopg"))
        engine = create_async_engine(**ske_bridge.database.sqlalchemy("asyncpg"))

    ``url`` gets the driver in its scheme (``postgresql+asyncpg://``).
    ``connect_args`` holds the driver's setting when prepared_statements() is
    False.

    asyncpg takes no libpq settings from SQLAlchemy's URL, so for it the
    platform's TLS settings move out of the URL into asyncpg's ``ssl``
    argument, read as libpq reads them: ``sslmode`` alone becomes the mode;
    with ``sslrootcert``, ``require``, ``verify-ca`` and ``verify-full``
    become a context that trusts only that file, checking the host name with
    ``verify-full`` only, and ``sslrootcert`` without ``sslmode`` (or with
    ``prefer``, ``allow`` or ``disable``) checks no certificate. The file is
    read when this is called. Any other libpq setting in the URL
    (``connect_timeout``, ``application_name``) raises ValueError naming it:
    drop it from the URL, or pass asyncpg's own argument in
    ``connect_args``. The settings asyncpg takes are kept, percent-encoded."""
    name = driver.lower()
    settings = _driver_settings(_SQLALCHEMY_WITHOUT_PREPARES, name)
    url = url or environment.get("DATABASE_URL")
    if url is None:
        raise ValueError("no database URL: DATABASE_URL is not set")

    scheme, sep, rest = url.partition("://")
    if not sep or scheme.lower().partition("+")[0] not in ("postgresql", "postgres"):
        raise ValueError(f"{scheme!r} is not a PostgreSQL URL")

    args: dict[str, Any] = {} if prepared_statements() else settings
    if name == "asyncpg":
        rest, tls = _asyncpg_tls(rest)
        if tls is not None:
            args["ssl"] = tls
    return {"url": f"postgresql+{name}://{rest}", "connect_args": args}


def _driver_settings(table: dict[str, dict[str, Any]], driver: str) -> dict[str, Any]:
    """A copy of the driver's settings in ``table``; ValueError for a driver
    it does not know."""
    settings = table.get(driver.lower())
    if settings is None:
        raise ValueError(f"unknown PostgreSQL driver {driver!r}; use one of {', '.join(table)}")
    return dict(settings)


def _asyncpg_tls(rest: str) -> tuple[str, str | ssl.SSLContext | None]:
    """The URL without ``sslmode`` and ``sslrootcert``, and asyncpg's
    ``ssl`` argument for them; see sqlalchemy()."""
    base, sep, query = rest.partition("?")
    if not sep:
        return rest, None
    query, hash_sign, fragment = query.partition("#")

    settings = parse_qsl(query, keep_blank_values=True)
    rejected = sorted({k for k, _ in settings if k not in _ASYNCPG_SETTINGS | {"sslmode", "sslrootcert"}})
    if rejected:
        raise ValueError(
            f"asyncpg does not take {', '.join(rejected)} from the database URL; "
            "remove it, or pass asyncpg's own argument in connect_args"
        )
    values = dict(settings)
    mode, root = values.get("sslmode"), values.get("sslrootcert")
    if mode is None and root is None:
        return rest, None

    kept = [(k, v) for k, v in settings if k not in ("sslmode", "sslrootcert")]
    rest = base + ("?" + urlencode(kept, quote_via=quote) if kept else "") + hash_sign + fragment

    if root is None or mode in (None, "disable", "allow", "prefer"):
        return rest, mode
    # As asyncpg builds it for an sslrootcert in its own DSN: only this
    # authority is trusted, and libpq checks the host name only with
    # verify-full.
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cafile=root)
    context.check_hostname = mode == "verify-full"
    return rest, context
