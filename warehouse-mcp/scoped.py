"""Per-person scoped read-only mode.

A ``scoped`` caller (``mcp_auth.users.access_level``) reads only the
``base_orchard_*`` and ``base_airtable_*`` schemas they can open in Orchard or
Airtable, plus ``marts_timeline``. ``warehouse_access_reconcile_job``
(``orpheus_engine/defs/warehouse_access/``) keeps one ``wh_u_<hash>`` Postgres
role per person and writes the role and its schemas to
``ops.warehouse_access_person_schemas``. warehouse-mcp runs a scoped caller's
SQL on a second pool, logged in as ``hc_warehouse_mcp_scoped`` (NOINHERIT, no
``pg_read_all_data``), inside one transaction that runs
``SET LOCAL ROLE wh_u_<hash>`` first: Postgres itself limits what the query reads.

On top of that, every catalog tool, warning and hint filters its output to the
caller's schemas, and errors that would tell a missing schema from a forbidden
one read the same (``SCOPED_NOT_FOUND``).

A ``limited`` caller reads one named limited permission scope
(``mcp_auth.users.access_scope``): the views in ``marts_scope_<scope>``, as the
``wh_s_<scope>`` role, which ``warehouse_limited_scopes_job``
(``orpheus_engine/defs/warehouse_access/limited_scopes.py``) keeps a member of no
role, with no ``USAGE`` anywhere else. It runs on the same scoped pool and the same
guard as a scoped caller, never on the full login's pool, and never through a
``wh_u_`` role, the select role or ``marts_timeline``.

This module holds the pieces with no database code: the scope a call runs
under (a context variable), the errors, and the naming rules. db.py runs the SQL.
"""

from __future__ import annotations

import contextlib
import contextvars
import hashlib
import re
from dataclasses import dataclass
from typing import Callable, Iterator, Optional

ACCESS_FULL = "full"
ACCESS_SCOPED = "scoped"
ACCESS_LIMITED = "limited"
ACCESS_LEVELS = (ACCESS_SCOPED, ACCESS_LIMITED, ACCESS_FULL)

# Must match orpheus_engine/defs/warehouse_access/limited_scopes.py.
LIMITED_SCOPE_RE = re.compile(r"^[a-z][a-z0-9_]{2,40}$")
LIMITED_ROLE_PREFIX = "wh_s_"
LIMITED_ROLE_RE = re.compile(r"^wh_s_[a-z][a-z0-9_]{2,40}$")
LIMITED_SCHEMA_STEM = "marts_scope_"
LIMITED_SCOPES_TABLE = "ops.warehouse_limited_scopes"


def limited_role_name(scope: str) -> str:
    return LIMITED_ROLE_PREFIX + scope


def limited_schema_name(scope: str) -> str:
    return LIMITED_SCHEMA_STEM + scope

# Must match orpheus_engine/defs/warehouse_access/reconcile.py.
ROLE_PREFIX = "wh_u_"
ROLE_RE = re.compile(r"^wh_u_[0-9a-f]{16}$")
PERSON_SCHEMAS_TABLE = "ops.warehouse_access_person_schemas"
RUNS_TABLE = "ops.warehouse_access_reconcile_runs"
# Schemas a person's row may name; anything else in the row is ignored.
PERSON_SCHEMA_RE = re.compile(r"^base_(orchard|airtable)_[a-z0-9_]+$")
# Read by every scoped caller whose role has USAGE on it (through the select role).
SHARED_SCHEMAS = ("marts_timeline",)

# The newest successful reconcile must be at most this old, or scoped callers are refused.
RECONCILE_MAX_AGE_SECONDS = 30 * 60
# How long a person's scope and the reconcile's age are reused before they are read again.
SCOPE_CACHE_SECONDS = 60.0

# One reply for a schema or table that does not exist and one the caller may not
# read, so a scoped caller cannot tell them apart.
SCOPED_NOT_FOUND = "schema or table not found or not permitted"
# undefined_table, invalid_schema_name, insufficient_privilege.
NOT_PERMITTED_SQLSTATES = frozenset({"42P01", "3F000", "42501"})


def normalize_email(value: str) -> str:
    return (value or "").strip().lower()


def role_name_for(email: str) -> str:
    """``wh_u_`` and the first 16 hex digits of sha256(lower(trim(email))), as the reconcile names it."""
    return ROLE_PREFIX + hashlib.sha256(normalize_email(email).encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class ScopedAccess:
    """The Postgres role a scoped caller's SQL runs as, and the schemas it may see."""

    role_name: str
    schemas: frozenset[str]
    # The limited permission scope's name for a limited caller; None for a scoped one.
    limited_scope: Optional[str] = None

    def __post_init__(self) -> None:
        if self.limited_scope is None:
            if not ROLE_RE.match(self.role_name):
                raise ValueError("scoped role name must be wh_u_ and 16 hex digits")
        elif (
            not LIMITED_SCOPE_RE.match(self.limited_scope)
            or self.role_name != limited_role_name(self.limited_scope)
            or self.schemas != frozenset({limited_schema_name(self.limited_scope)})
        ):
            raise ValueError("a limited scope reads only its own wh_s_ role and marts_scope_ schema")

    @property
    def fingerprint(self) -> str:
        """Changes when the role or its schemas change (cached results key on it)."""
        text = self.role_name + "\n" + "\n".join(sorted(self.schemas))
        return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


class ScopedAccessDenied(Exception):
    """A scoped caller cannot run anything right now. The message is safe to show them."""


class ScopedNotPermitted(Exception):
    """The query names a schema outside the caller's scope (or one that does not exist)."""

    def __init__(self) -> None:
        super().__init__(SCOPED_NOT_FOUND)


DENIED_NOT_CONFIGURED = (
    "Your warehouse access is scoped to the Orchard databases and Airtable bases you can "
    "open, but scoped access is not available on this server right now. Ask a warehouse "
    "admin."
)
DENIED_NOT_SET_UP = (
    "Your warehouse access is scoped to the Orchard databases and Airtable bases you can "
    "open, but the warehouse has not set up scoped access yet. Ask a warehouse admin."
)
# What is measured: the newest successful access reconcile. The reconcile itself
# fails while the Orchard or Airtable permission sync is stale, so this also covers them.
DENIED_STALE = (
    "Scoped warehouse access is paused: the warehouse has not refreshed who can read what "
    f"in the last {RECONCILE_MAX_AGE_SECONDS // 60} minutes (it waits for current Orchard "
    "and Airtable permissions), so your access could be out of date. Try again later, or "
    "ask a warehouse admin."
)
DENIED_LIMITED_UNAVAILABLE = (
    "Your warehouse access is limited to a research scope that is not available on this "
    "server right now. Ask a warehouse admin."
)
DENIED_NO_ROLE = (
    "No warehouse data is shared with your account yet: the warehouse found no Orchard "
    "database or Airtable base it mirrors that you can open. If you just got access, "
    "try again in 15 minutes."
)


_current_scope: contextvars.ContextVar[Optional[ScopedAccess]] = contextvars.ContextVar(
    "warehouse_scoped_access", default=None
)


def current_scope() -> Optional[ScopedAccess]:
    """The scope the current tool call runs under; None for full access."""
    return _current_scope.get()


@contextlib.contextmanager
def use_scope(scope: Optional[ScopedAccess]) -> Iterator[None]:
    token = _current_scope.set(scope)
    try:
        yield
    finally:
        _current_scope.reset(token)


# Words in server-written text (warnings, freshness notes) that name a schema.
_SCHEMA_WORD = re.compile(
    r"\b(?:base|marts|derived|ops)_[A-Za-z0-9_]+|\b(?:ops|private|internal|public)(?=\.)"
)
REDACTED_SCHEMA = "[another schema]"


def redact_schema_names(text: Optional[str], visible: Callable[[str], bool]) -> Optional[str]:
    """``text`` with every schema-like name the caller may not see replaced."""
    if not text:
        return text
    return _SCHEMA_WORD.sub(
        lambda m: m.group(0) if visible(m.group(0)) else REDACTED_SCHEMA, text
    )
