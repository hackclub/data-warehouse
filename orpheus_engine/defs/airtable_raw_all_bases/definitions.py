"""
Airtable Raw All Bases Sync

Discovers all Airtable bases accessible by the API token and syncs their
complete contents into the `base_airtable_raw_all_bases` PostgreSQL schema.

Two tables:
  - bases: One row per BASE with full schema as JSONB
    (base_id PK, base_name, schema JSONB, _synced_at)
  - records: One row per RECORD with fields as JSONB (field names as keys)
    (base_id + table_id + record_id composite PK, fields JSONB, _synced_at)

Architecture:
  - 5 bases download concurrently via a ThreadPoolExecutor
  - Downloaded data is pushed into a write queue (thread-safe)
  - The write queue flushes to PostgreSQL every 10k rows
  - After all bases are processed, a final flush writes remaining rows
  - Stale rows (with _synced_at < run start) are deleted
"""

import functools
import json
import os
import random
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Tuple

import psycopg2
import requests.exceptions
from psycopg2 import sql
from psycopg2.extras import execute_values
from pyairtable import Api as AirtableApi, Base
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from dagster import (
    AssetExecutionContext,
    Definitions,
    Failure,
    MetadataValue,
    Output,
    asset,
)


SCHEMA_NAME = "base_airtable_raw_all_bases"
FLUSH_THRESHOLD = 10_000
CONCURRENT_BASES = 2
TABLE_FETCH_DELAY = 0.25

BASES_DDL = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.bases (
    base_id TEXT PRIMARY KEY,
    base_name TEXT,
    schema JSONB,
    _synced_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);
"""

RECORDS_DDL = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.records (
    base_id TEXT NOT NULL,
    table_id TEXT NOT NULL,
    record_id TEXT NOT NULL,
    fields JSONB,
    _synced_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    PRIMARY KEY (base_id, table_id, record_id)
);
"""


def get_db_connection():
    conn_string = os.getenv("WAREHOUSE_COOLIFY_URL")
    if not conn_string:
        raise ValueError("WAREHOUSE_COOLIFY_URL environment variable is not set")
    return psycopg2.connect(conn_string)


def get_airtable_api() -> AirtableApi:
    token = (os.getenv("AIRTABLE_SYNC_PAT") or "").strip() or (
        os.getenv("AIRTABLE_PERSONAL_ACCESS_TOKEN") or ""
    ).strip()
    if not token:
        raise ValueError(
            "AIRTABLE_SYNC_PAT or AIRTABLE_PERSONAL_ACCESS_TOKEN environment variable is not set"
        )
    api = AirtableApi(token)
    # Strip 429 from pyairtable's internal retry list. By default pyairtable retries
    # 429s with short waits, exhausts its own retry budget, then throws RetryError —
    # all before our fetch_with_retry can apply the 30s wait Airtable requires.
    # We own 429 handling; pyairtable handles transient 5xx only.
    retry = Retry(total=3, status_forcelist=[500, 502, 503, 504], backoff_factor=1)
    api.session.mount("https://", HTTPAdapter(max_retries=retry))
    return api


def ensure_schema_and_tables(conn):
    with conn.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
            sql.Identifier(SCHEMA_NAME)
        ))
        cur.execute(BASES_DDL)
        cur.execute(RECORDS_DDL)
    conn.commit()


def _jsonb_safe(value: Any) -> Any:
    """Make every string Postgres jsonb can store: drop NUL characters and
    replace lone UTF-16 surrogates (Airtable can return half an emoji), which
    jsonb rejects as invalid JSON."""
    if isinstance(value, str):
        value = value.replace("\x00", "")
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            value = value.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
        return value
    if isinstance(value, dict):
        return {_jsonb_safe(k): _jsonb_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_jsonb_safe(v) for v in value]
    return value


def _clean_field_value(value: Any) -> Any:
    if isinstance(value, dict):
        if "specialValue" in value or "error" in value:
            return None
    return _jsonb_safe(value)


# --- Credential-named fields ---
#
# Every warehouse reader can read this schema (the private ops runbook), and
# program bases keep login tokens, one-time passwords and API keys in ordinary
# fields. A field whose name says it holds a credential, and whose Airtable type
# can hold one, is left out of `fields`. The schema JSON in `bases` still lists
# the field, so it stays discoverable. Matching uses whole words of the field
# name (split on punctuation, spaces and camelCase) and the field type, never
# the value. Lookup, rollup, formula and link fields go by their own name
# whatever their result type, and lookups, rollups and formulas also inherit
# from the fields they read (credential_field_ids). After each sync a
# count-only check fails the run if any stored record still has a left-out key.

# Field types whose values cannot be a credential string.
_NON_CREDENTIAL_FIELD_TYPES = frozenset({
    "number", "currency", "percent", "duration", "rating", "checkbox",
    "date", "dateTime", "createdTime", "lastModifiedTime", "autoNumber",
    "count", "multipleRecordLinks", "email", "phoneNumber",
    "createdBy", "lastModifiedBy", "singleCollaborator", "multipleCollaborators",
})
# Password words mark a credential whatever else the name says ("Generated
# Password", "password_hash": the inventory drops password hashes too).
_PASSWORD_WORDS = frozenset({"password", "passwd", "passcode", "passphrase", "passkey"})
# "pass" alone is usually a review pass or a ticket; next to Wi-Fi it is a password.
_PASS_WORD = "pass"
_NETWORK_WORDS = frozenset({"wifi", "wlan", "network"})
# Words that make the name describe something about a credential (when it
# expires, how often it was tried, what it allows), not the credential.
# A timestamp name ending in "at" ("token_generated_at") counts as well.
_ABOUT_A_CREDENTIAL_WORDS = frozenset({
    "expires", "expiry", "expiration", "expired", "attempt", "attempts",
    "scope", "scopes", "type", "clicked", "needs", "verified", "sent",
    "requested", "enabled", "modified",
})
# Hashes and ciphertext only look like secrets (the private ops runbook).
_HASH_WORDS = frozenset({"hash", "hashed", "sha", "digest", "encrypted", "ciphertext"})
# One of these words anywhere marks a credential.
_CREDENTIAL_WORDS = frozenset({
    "otp", "totp", "2fa", "mfa", "jwt", "credential", "apikey", "accesstoken",
    "refreshtoken", "authtoken", "sessiontoken", "bearer",
})
# A name that is only one of these words marks a credential ("Secret", "Cookie"),
# but the word inside a longer name does not ("Secret Shop", "Favorite Cookie").
_CREDENTIAL_WHOLE_NAMES = frozenset({"secret", "webhook", "cookie"})
# "auth" marks a credential ("ShipStation Auth", "magic_auth_link") unless the
# name is about an account or a step of signing in, not the credential.
_AUTH_WORD = "auth"
_AUTH_NOT_CREDENTIAL_WORDS = frozenset({
    "id", "email", "flow", "status", "provider", "method", "started",
    "finished", "completed", "linked", "account", "user", "username",
})
# These pairs mark a credential when the first word comes anywhere before the
# second ("magic ... link" matches "magic_auth_link").
_CREDENTIAL_PAIRS = frozenset({
    ("api", "secret"), ("client", "secret"), ("secret", "code"),
    ("verification", "code"), ("verify", "code"), ("auth", "code"), ("login", "code"),
    ("magic", "code"), ("access", "code"), ("code", "verifier"),
    ("magic", "link"), ("login", "link"), ("reset", "link"), ("auth", "link"),
    ("oauth", "state"),
    # An incoming-webhook URL carries its own secret.
    ("webhook", "url"),
    # HTTP session cookies and authorization headers.
    ("session", "cookie"), ("set", "cookie"), ("auth", "cookie"),
    ("cookie", "header"), ("authorization", "header"),
})
# "<qualifier> ... key(s)" marks a credential: an API, access or service key.
# A key named for anything else ("Primary Key", "Survey Key") does not.
_KEY_QUALIFIERS = frozenset({
    "api", "access", "secret", "private", "auth", "voter", "license", "stream",
    "signing", "encryption", "ssh", "activation", "product", "host",
    # Redeemable game and product keys.
    "game", "steam", "mc", "minecraft",
    # Services whose keys turn up in program bases.
    "airtable", "hackatime", "wakatime", "github", "slack", "openai",
    "anthropic", "stripe", "hcb", "loops", "fillout", "twilio", "sendgrid",
    "shipstation", "zenventory",
})
# "token" marks a credential unless the name is about counting tokens
# (an AI usage count, an in-game currency, a reward).
_TOKEN_WORD = "token"
_TOKEN_COUNTING_WORDS = frozenset({
    "count", "earned", "earn", "balance", "usage", "used", "use",
    "amount", "total", "spent", "spend", "limit", "cost",
    "price", "number", "num", "awarded", "award", "reward",
    "input", "output", "prompt", "completion", "per", "max", "min", "remaining",
    "left", "given", "granted", "bonus", "estimate", "estimated", "budget",
})
_CAMEL_RE = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
_WORD_SPLIT_RE = re.compile(r"[^a-z0-9]+")
# Plurals that matter here; "keys" and "tokens" match like "key" and "token".
_SINGULAR = {
    "passwords": "password", "passcodes": "passcode", "passphrases": "passphrase",
    "passkeys": "passkey", "passes": "pass", "secrets": "secret",
    "credentials": "credential", "apikeys": "apikey",
    "keys": "key", "codes": "code", "links": "link", "tokens": "token",
    "cookies": "cookie", "headers": "header",
    "otps": "otp", "jwts": "jwt", "counts": "count", "totals": "total",
    "limits": "limit", "costs": "cost", "rewards": "reward", "awards": "award",
}


def _field_name_words(name: str) -> List[str]:
    spaced = _CAMEL_RE.sub(" ", str(name))
    words = [w for w in _WORD_SPLIT_RE.split(spaced.lower()) if w]
    # "Wi-Fi" and "wi_fi" split in two.
    joined = []
    for w in words:
        if w == "fi" and joined and joined[-1] == "wi":
            joined[-1] = "wifi"
        else:
            joined.append(_SINGULAR.get(w, w))
    return joined


def _has_ordered_pair(words: List[str], first: str, second: str) -> bool:
    return first in words and second in words[words.index(first) + 1:]


@functools.lru_cache(maxsize=131072)
def is_credential_field_name(name: str, field_type: str | None = None) -> bool:
    """True when an Airtable field's name says it holds a credential and its
    type (when known) can hold one."""
    if field_type in _NON_CREDENTIAL_FIELD_TYPES:
        return False
    words = _field_name_words(name)
    if not words:
        return False
    if any(w in _PASSWORD_WORDS for w in words):
        return True
    if _PASS_WORD in words and any(w in _NETWORK_WORDS for w in words):
        return True
    if any(w in _ABOUT_A_CREDENTIAL_WORDS for w in words) or (len(words) > 1 and words[-1] == "at"):
        return False
    if any(w in _HASH_WORDS for w in words):
        return False
    joined = "".join(words)
    if any(w in _CREDENTIAL_WORDS for w in words) or joined in _CREDENTIAL_WORDS:
        return True
    if joined in _CREDENTIAL_WHOLE_NAMES:
        return True
    if any(_has_ordered_pair(words, a, b) for a, b in _CREDENTIAL_PAIRS):
        return True
    if "key" in words and any(q in words[: len(words) - words[::-1].index("key") - 1] for q in _KEY_QUALIFIERS):
        return True
    if _AUTH_WORD in words and not any(w in _AUTH_NOT_CREDENTIAL_WORDS for w in words):
        return True
    if _TOKEN_WORD in words:
        return not any(w in _TOKEN_COUNTING_WORDS for w in words)
    return False


def _effective_field_type(field) -> str | None:
    """The type a field's values have: a formula, lookup or rollup's result
    type when the schema gives one (a "Tokens" formula that counts tokens
    yields numbers), otherwise the field's own type."""
    options = getattr(field, "options", None)
    result = getattr(options, "result", None) if options is not None else None
    if isinstance(result, dict):
        result_type = result.get("type")
    else:
        result_type = getattr(result, "type", None)
    return result_type or getattr(field, "type", None)


# Fields that copy or compute from other fields. Their result type does not
# make them safe: an "Auth Token" lookup can come back as record ids, numbers
# or text depending on the source, and a "Login URL" formula can wrap a token.
_DERIVED_FIELD_TYPES = frozenset({"multipleLookupValues", "rollup", "formula"})
# A link field's values are record ids, but a link named for a credential
# points at the credential's records, and a formula that reads the link gets
# their primary field. It is left out like the credential it is named for.
_LINK_FIELD_TYPE = "multipleRecordLinks"


def _field_option(options, snake: str, camel: str):
    if options is None:
        return None
    if isinstance(options, dict):
        return options.get(camel, options.get(snake))
    return getattr(options, snake, None)


def _source_field_ids(field) -> List[str]:
    """Ids of the fields a lookup, rollup or formula reads its values from.

    A lookup or rollup reads `field_id_in_linked_table` through its link field;
    the link field itself only says which records, so it is not a source. A
    formula or rollup also lists `referenced_field_ids`.
    """
    options = getattr(field, "options", None)
    link_id = _field_option(options, "record_link_field_id", "recordLinkFieldId")
    ids: List[str] = []
    looked_up = _field_option(options, "field_id_in_linked_table", "fieldIdInLinkedTable")
    if looked_up:
        ids.append(looked_up)
    for ref in _field_option(options, "referenced_field_ids", "referencedFieldIds") or []:
        if ref and ref != link_id and ref not in ids:
            ids.append(ref)
    return ids


def credential_field_ids(fields_by_id: Mapping[str, Any]) -> frozenset:
    """Ids of a base's fields whose values are left out of records.fields.

    fields_by_id holds every field of the base (lookups reach across tables).
    A field is a credential when:
    - its name says so and its type can hold one (is_credential_field_name);
    - it is a lookup, rollup, formula or link field and its own name says so,
      whatever its result type; or
    - it is a lookup, rollup or formula that reads a credential field whose
      values can hold one, following chains of lookups, rollups and formulas.
    """
    memo: Dict[str, bool] = {}
    visiting: set = set()

    def is_credential(field_id: str) -> bool:
        if field_id in memo:
            return memo[field_id]
        field = fields_by_id.get(field_id)
        if field is None or field_id in visiting:
            return False
        visiting.add(field_id)
        name = getattr(field, "name", "")
        field_type = getattr(field, "type", None)
        if field_type in _DERIVED_FIELD_TYPES or field_type == _LINK_FIELD_TYPE:
            result = is_credential_field_name(name)
        else:
            result = is_credential_field_name(name, _effective_field_type(field))
        if not result and field_type in _DERIVED_FIELD_TYPES:
            result = any(carries_credential(src) for src in _source_field_ids(field))
        visiting.discard(field_id)
        memo[field_id] = result
        return result

    def carries_credential(field_id: str) -> bool:
        # A source passes a credential on only if its values can hold one: a
        # "Tokens" count or an "Is Token Set" checkbox is left out by its own
        # name, but a formula reading it gets a number or a boolean. A link
        # passes it on, because a formula reading a link gets the linked
        # records' primary field.
        if not is_credential(field_id):
            return False
        field = fields_by_id[field_id]
        if getattr(field, "type", None) == _LINK_FIELD_TYPE:
            return True
        return _effective_field_type(field) not in _NON_CREDENTIAL_FIELD_TYPES

    return frozenset(fid for fid in fields_by_id if is_credential(fid))


def _clean_record_fields(
    fields: Dict[str, Any],
    field_types: Mapping[str, str] | None = None,
    left_out: frozenset | set | None = None,
) -> Dict[str, Any]:
    """Clean values for jsonb and leave out credential fields.

    left_out names the table's credential fields (credential_field_ids, from
    the base schema). field_types maps the table's field names to their
    Airtable types. A field neither lists (added after the schema was read)
    is judged by its name alone.
    """
    field_types = field_types or {}
    left_out = left_out or frozenset()
    return {
        _jsonb_safe(k): _clean_field_value(v)
        for k, v in fields.items()
        if k not in left_out and not is_credential_field_name(k, field_types.get(k))
    }


def fetch_with_retry(fn, *, max_attempts=30, log=None):
    for attempt in range(max_attempts):
        try:
            return fn()
        except Exception as e:
            error_str = str(e)
            is_rate_limit = (
                isinstance(e, requests.exceptions.RetryError)
                or isinstance(e, requests.exceptions.HTTPError)
                and getattr(getattr(e, "response", None), "status_code", None) == 429
                or "429" in error_str
                or "RATE_LIMIT" in error_str.upper()
            )
            if is_rate_limit and attempt < max_attempts - 1:
                retry_after = None
                resp = getattr(e, "response", None)
                if resp is not None:
                    if log:
                        log.warning(
                            f"429 response — headers: {dict(resp.headers)}"
                            f" body: {resp.text[:500]}"
                        )
                    try:
                        retry_after = int(resp.headers.get("Retry-After", ""))
                    except (ValueError, TypeError):
                        pass
                wait = (retry_after if retry_after else min(30 * (2 ** attempt), 300)) + random.uniform(0, 5)
                if log:
                    log.warning(f"Rate limited, waiting {wait:.1f}s (attempt {attempt + 1}/{max_attempts})")
                time.sleep(wait)
                continue
            raise


def fetch_all_bases(api: AirtableApi, *, page_delay: float = 1.5, log=None) -> List[Tuple[Base, str]]:
    """Return bases paired with names from /v0/meta/bases, retrying per page.

    api.bases() paginates internally, so a retry restarts from page 1 and
    re-hammers every page we already fetched. Doing it ourselves means a 429
    on page N retries only page N.
    """
    base_infos: List[Dict] = []
    params: Dict[str, str] = {}
    page = 0

    while True:
        page += 1

        def fetch_page(p=dict(params)):
            resp = api.session.get("https://api.airtable.com/v0/meta/bases", params=p)
            resp.raise_for_status()
            return resp.json()

        if log:
            log.info(f"Fetching bases page {page} (offset={params.get('offset', 'none')})...")
        data = fetch_with_retry(fetch_page, log=log)
        page_bases = data.get("bases", [])
        base_infos.extend(page_bases)

        offset = data.get("offset")
        if log:
            log.info(f"Page {page}: got {len(page_bases)} bases ({len(base_infos)} total), next offset={'yes' if offset else 'done'}")
        if not offset:
            break

        params["offset"] = offset
        time.sleep(page_delay)

    return [(api.base(info["id"]), info["name"]) for info in base_infos]


def _build_schema_json(schema) -> List[Dict]:
    """Build a JSON-serializable schema list from a pyairtable BaseSchema."""
    tables = []
    for table_schema in schema.tables:
        fields = []
        for field in table_schema.fields:
            fields.append({
                "id": field.id,
                "name": field.name,
                "type": field.type,
            })
        tables.append({
            "table_id": table_schema.id,
            "table_name": table_schema.name,
            "fields": fields,
        })
    return tables


class WriteQueue:
    """Thread-safe queue that accumulates rows and flushes to PostgreSQL in batches."""

    def __init__(self, run_ts: datetime, log):
        self._lock = threading.Lock()
        self._bases_buf: List[Tuple] = []
        self._records_buf: List[Tuple] = []
        self._run_ts = run_ts
        self._log = log
        self._total_bases_flushed = 0
        self._total_records_flushed = 0
        self._skipped_records = 0

    @property
    def skipped_records(self) -> int:
        """Records Postgres rejected even after cleaning; logged one by one."""
        return self._skipped_records

    def push_base(self, row: Tuple):
        """Push a single base row (base_id, base_name, schema_json)."""
        with self._lock:
            self._bases_buf.append(row)
            if len(self._bases_buf) >= 100:
                self._flush_bases()

    def push_records(self, rows: List[Tuple]):
        with self._lock:
            self._records_buf.extend(rows)
            if len(self._records_buf) >= FLUSH_THRESHOLD:
                self._flush_records()

    def flush_all(self):
        with self._lock:
            self._flush_bases()
            self._flush_records()

    def _flush_bases(self):
        if not self._bases_buf:
            return
        rows = self._bases_buf
        self._bases_buf = []
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    f"""
                    INSERT INTO {SCHEMA_NAME}.bases
                        (base_id, base_name, schema, _synced_at)
                    VALUES %s
                    ON CONFLICT (base_id) DO UPDATE SET
                        base_name = EXCLUDED.base_name,
                        schema = EXCLUDED.schema,
                        _synced_at = EXCLUDED._synced_at
                    """,
                    [(r[0], r[1], r[2], self._run_ts) for r in rows],
                    template="(%s, %s, %s::jsonb, %s)",
                    page_size=100,
                )
            conn.commit()
            self._total_bases_flushed += len(rows)
            self._log.info(f"Flushed {len(rows)} bases (total: {self._total_bases_flushed})")
        finally:
            conn.close()

    def _flush_records(self):
        if not self._records_buf:
            return
        rows = self._records_buf
        self._records_buf = []
        # The buffer mixes rows from every base in flight. A failed batch used to
        # drop all of them and blame whichever table triggered the flush, so
        # whole bases never reached the warehouse.
        # On a data error, retry row by row and skip only the rows Postgres rejects.
        conn = get_db_connection()
        try:
            try:
                self._insert_records(conn, rows)
                conn.commit()
                written = len(rows)
            except psycopg2.DataError as exc:
                conn.rollback()
                self._log.warning(
                    f"Batch of {len(rows)} records failed ({type(exc).__name__}); retrying row by row"
                )
                written = 0
                for row in rows:
                    try:
                        self._insert_records(conn, [row])
                        conn.commit()
                        written += 1
                    except psycopg2.DataError as row_exc:
                        conn.rollback()
                        self._skipped_records += 1
                        self._log.warning(
                            f"Skipped record {row[0]}/{row[1]}/{row[2]}: "
                            f"{str(row_exc).splitlines()[0][:200]}"
                        )
            self._total_records_flushed += written
            self._log.info(f"Flushed {written} records (total: {self._total_records_flushed})")
        finally:
            conn.close()

    def _insert_records(self, conn, rows: List[Tuple]):
        with conn.cursor() as cur:
            execute_values(
                cur,
                f"""
                INSERT INTO {SCHEMA_NAME}.records
                    (base_id, table_id, record_id, fields, _synced_at)
                VALUES %s
                ON CONFLICT (base_id, table_id, record_id) DO UPDATE SET
                    fields = EXCLUDED.fields,
                    _synced_at = EXCLUDED._synced_at
                """,
                [(r[0], r[1], r[2], r[3], self._run_ts) for r in rows],
                template="(%s, %s, %s, %s::jsonb, %s)",
                page_size=500,
            )


def _stream_table_records(
    table,
    base_id: str,
    table_id: str,
    queue: WriteQueue,
    field_types: Mapping[str, str] | None = None,
    left_out: frozenset | None = None,
) -> int:
    """Stream a table's records page-by-page into the write queue.

    table.all() materializes every record in memory at once; with several
    large bases in flight that peaked near 30GB of RSS and invited the host
    OOM killer. Pages go straight to the upsert queue instead. A mid-table
    retry restarts the table and may re-push rows, but the (base_id,
    table_id, record_id) upsert makes that idempotent.
    """
    count = 0
    rows: List[Tuple] = []
    for page in table.iterate():
        for record in page:
            fields = _clean_record_fields(record.get("fields", {}), field_types, left_out)
            rows.append((base_id, table_id, record["id"], json.dumps(fields)))
        if len(rows) >= 1_000:
            queue.push_records(rows)
            count += len(rows)
            rows = []
    if rows:
        queue.push_records(rows)
        count += len(rows)
    return count


def process_base(base, base_name: str, queue: WriteQueue, log) -> Dict[str, Any]:
    """Process a single Airtable base: fetch schema + records, push to queue.

    stats["left_out_keys"] lists (base_id, table_id, [field names]) for every
    table with credential fields, for the post-sync check.
    """
    base_id = base.id
    stats: Dict[str, Any] = {
        "tables": 0, "fields": 0, "records": 0, "table_errors": 0, "credential_fields": 0,
        "left_out_keys": [],
    }

    log.info(f"[{base_name}] fetching schema...")
    try:
        schema = fetch_with_retry(lambda: base.schema(), log=log)
    except Exception as e:
        log.warning(f"[{base_name}] ({base_id}) schema fetch failed: {e}")
        raise

    schema_json = _build_schema_json(schema)
    for t in schema_json:
        stats["tables"] += 1
        stats["fields"] += len(t["fields"])
    queue.push_base((base_id, base_name, json.dumps(schema_json)))
    log.info(f"[{base_name}] schema OK — {stats['tables']} tables, {stats['fields']} fields")

    fields_by_id = {f.id: f for t in schema.tables for f in t.fields}
    credential_ids = credential_field_ids(fields_by_id)

    for i, table_schema in enumerate(schema.tables):
        if i > 0:
            time.sleep(TABLE_FETCH_DELAY)
        table_id = table_schema.id
        table_name = table_schema.name

        field_types = {f.name: _effective_field_type(f) for f in table_schema.fields}
        left_out = sorted(f.name for f in table_schema.fields if f.id in credential_ids)
        if left_out:
            stats["credential_fields"] += len(left_out)
            stats["left_out_keys"].append((base_id, table_id, left_out))
            log.info(f"[{base_name}] {table_name}: leaving out credential field(s) {left_out}")

        log.info(f"[{base_name}] fetching table {i+1}/{len(schema.tables)}: {table_name}...")
        try:
            table = base.table(table_id)
            table_records = fetch_with_retry(
                lambda t=table, ft=field_types, lo=frozenset(left_out): _stream_table_records(
                    t, base_id, table_id, queue, ft, lo
                ),
                log=log,
            )
        except Exception as e:
            log.warning(f"[{base_name}] table {table_name} ({table_id}) failed: {e}")
            stats["table_errors"] += 1
            continue

        stats["records"] += table_records
        log.info(f"[{base_name}] {table_name}: {table_records} records")

    return stats


def delete_stale_rows(conn, run_ts: datetime) -> Tuple[int, int]:
    with conn.cursor() as cur:
        cur.execute(
            f"DELETE FROM {SCHEMA_NAME}.bases WHERE _synced_at < %s",
            (run_ts,),
        )
        deleted_bases = cur.rowcount
        cur.execute(
            f"DELETE FROM {SCHEMA_NAME}.records WHERE _synced_at < %s",
            (run_ts,),
        )
        deleted_records = cur.rowcount
    conn.commit()
    return deleted_bases, deleted_records


def records_with_left_out_keys(
    conn, left_out_keys: List[Tuple[str, str, List[str]]]
) -> List[Tuple[str, str, int]]:
    """Count, per table, the stored records that still carry a key the sync
    left out. Returns (base_id, table_id, count) for tables with any.

    Count only: the query never reads a value. One statement for all tables,
    each matched on the (base_id, table_id) primary-key prefix.
    """
    if not left_out_keys:
        return []
    payload = json.dumps(
        [{"base_id": b, "table_id": t, "keys": list(keys)} for b, t, keys in left_out_keys]
    )
    with conn.cursor() as cur:
        cur.execute("SET LOCAL statement_timeout = '600s'")
        cur.execute(
            f"""
            SELECT v.base_id, v.table_id, count(*)
            FROM jsonb_to_recordset(%s::jsonb) AS v(base_id text, table_id text, keys text[])
            JOIN {SCHEMA_NAME}.records r
              ON r.base_id = v.base_id AND r.table_id = v.table_id
            WHERE r.fields ?| v.keys
            GROUP BY v.base_id, v.table_id
            ORDER BY v.base_id, v.table_id
            """,
            (payload,),
        )
        rows = [(b, t, int(n)) for b, t, n in cur.fetchall()]
    conn.rollback()
    return rows


@asset(
    compute_kind="airtable_api",
    group_name="airtable_raw_all_bases",
    description="Syncs all Airtable bases, tables, fields, and records into base_airtable_raw_all_bases schema (bases + records tables)",
)
def airtable_raw_all_bases_sync(
    context: AssetExecutionContext,
) -> Output[None]:
    """
    Discovers all Airtable bases and syncs their contents to PostgreSQL.

    1. Records a run timestamp
    2. Lists all bases via the Airtable API
    3. Downloads 5 bases concurrently, pushing rows to a write queue
    4. Write queue flushes to PostgreSQL every 10k rows
    5. Final flush after all bases are done
    6. Deletes any rows with _synced_at < run timestamp (stale data)
    """
    log = context.log
    from orpheus_engine.schedules import airtable_dual_writer_active_reason

    active_reason = airtable_dual_writer_active_reason(getattr(context, "instance", None))
    if active_reason:
        log.warning(
            "Skipping legacy airtable_raw_all_bases_sync because Dagster-native "
            f"airtable_sync dual-writer is active ({active_reason})."
        )
        return Output(
            None,
            metadata={"skipped": True, "reason": active_reason},
        )
    api = get_airtable_api()

    conn = get_db_connection()
    try:
        ensure_schema_and_tables(conn)
    finally:
        conn.close()

    run_ts = datetime.now(timezone.utc)
    log.info(f"Run timestamp: {run_ts.isoformat()}")

    log.info("Discovering all Airtable bases...")
    bases = fetch_all_bases(api, log=log)
    log.info(f"Found {len(bases)} bases")

    queue = WriteQueue(run_ts, log)

    total_tables = 0
    total_records = 0
    total_fields = 0
    base_errors = 0
    table_errors = 0
    credential_fields = 0
    left_out_keys: List[Tuple[str, str, List[str]]] = []
    bases_done = 0

    with ThreadPoolExecutor(max_workers=CONCURRENT_BASES) as executor:
        future_to_base = {
            executor.submit(process_base, base, base_name, queue, log): (base, base_name)
            for base, base_name in bases
        }

        for future in as_completed(future_to_base):
            base, base_name = future_to_base[future]
            bases_done += 1

            try:
                stats = future.result()
                total_tables += stats["tables"]
                total_fields += stats["fields"]
                total_records += stats["records"]
                table_errors += stats["table_errors"]
                credential_fields += stats["credential_fields"]
                left_out_keys.extend(stats["left_out_keys"])
            except Exception as e:
                log.warning(f"Base {base_name} ({base.id}) failed: {e}")
                base_errors += 1

            if bases_done % 50 == 0:
                log.info(
                    f"Progress: {bases_done}/{len(bases)} bases done, "
                    f"{total_tables} tables, {total_records} records"
                )

    log.info("Final flush of remaining queued rows...")
    queue.flush_all()

    log.info("Cleaning up stale data...")
    conn = get_db_connection()
    try:
        deleted_bases, deleted_records = delete_stale_rows(conn, run_ts)
    finally:
        conn.close()
    log.info(f"Deleted {deleted_bases} stale bases, {deleted_records} stale records")

    # Post-sync check, count only: no stored record may carry a key the sync
    # left out (the private ops runbook). It reads no values.
    conn = get_db_connection()
    try:
        leaked = records_with_left_out_keys(conn, left_out_keys)
    finally:
        conn.close()
    leaked_records = sum(n for _, _, n in leaked)
    log.info(
        f"Credential check: {leaked_records} stored records carry a left-out key "
        f"across {len(left_out_keys)} tables with credential fields"
    )

    log.info(
        f"Sync complete: {len(bases)} bases, {total_tables} tables, "
        f"{total_fields} fields, {total_records} records"
    )

    if leaked:
        tables = ", ".join(f"{b}/{t}: {n}" for b, t, n in leaked[:20])
        raise Failure(
            description=(
                f"{leaked_records} stored records still carry a credential key the sync "
                f"left out ({len(leaked)} tables; first: {tables}). Counts only. "
                "See the private ops runbook."
            ),
            metadata={
                "records_with_left_out_keys": MetadataValue.int(leaked_records),
                "tables_with_left_out_keys": MetadataValue.int(len(leaked)),
            },
        )

    return Output(
        value=None,
        metadata={
            "bases": MetadataValue.int(len(bases)),
            "tables": MetadataValue.int(total_tables),
            "fields": MetadataValue.int(total_fields),
            "records": MetadataValue.int(total_records),
            "base_errors": MetadataValue.int(base_errors),
            "table_errors": MetadataValue.int(table_errors),
            "credential_fields_left_out": MetadataValue.int(credential_fields),
            "records_with_left_out_keys": MetadataValue.int(leaked_records),
            "skipped_records": MetadataValue.int(queue.skipped_records),
            "deleted_bases": MetadataValue.int(deleted_bases),
            "deleted_records": MetadataValue.int(deleted_records),
        },
    )


defs = Definitions(
    assets=[airtable_raw_all_bases_sync],
)
