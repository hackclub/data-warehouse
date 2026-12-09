"""HCB admin-workflow streams: check deposits, invoices and PaperTrail history.

Config tests: check_deposits and invoices copy an allowlist of columns (no check
images, no free text, no payer card or bank details). The PaperTrail stream
(public.versions -> base_hcb.admin_workflow_versions) copies only the admin-workflow
models, never `object` or the raw `object_changes`, and cuts `object_changes` down
to an allowlist of attribute names on the source.

End-to-end test (skipped without initdb/pg_ctl or the Sling binary): the shipped
streams run through Sling against a throwaway loopback Postgres. Every value that
must not leave the source is planted in it, and none reaches the warehouse. A
second run appends only new versions, and the HCB growth app's reader can read the
new tables. All data is fake.
"""

from __future__ import annotations

import copy
import json
import os
import re
import shutil
import socket
import subprocess
from contextlib import closing
from pathlib import Path

import psycopg2
import pytest
import yaml

from orpheus_engine.defs.sling._helpers import _replication_index_specs
from orpheus_engine.defs.sling.assets import (
    HCB_ADMIN_WORKFLOW_VERSIONS_SQL,
    HCB_VERSION_CHANGE_KEYS,
    HCB_VERSION_ITEM_TYPES,
    hcb_db_connection,
    hcb_replication_config,
)
from scripts import provision_warehouse_schema_reader as schema_reader

CHECK_DEPOSIT_COLUMNS = [
    "id", "event_id", "created_by_id", "amount_cents", "increase_status",
    "rejection_reason", "increase_id", "column_id", "created_at", "updated_at",
]
INVOICE_COLUMNS = [
    "id", "sponsor_id", "creator_id", "aasm_state", "status", "amount_due",
    "amount_paid", "amount_remaining", "subtotal", "total", "due_date",
    "finalized_at", "attempted", "attempt_count", "auto_advance", "livemode",
    "payment_method_type", "manually_marked_as_paid_at",
    "manually_marked_as_paid_user_id", "archived_at", "archived_by_id",
    "voided_by_id", "void_v2_at", "payout_id", "payout_creation_queued_at",
    "payout_creation_queued_for", "payout_creation_balance_available_at",
    "payout_creation_balance_net", "payout_creation_balance_stripe_fee",
    "reimbursable", "fee_reimbursement_id", "created_at", "updated_at",
]
VERSION_COLUMNS = [
    "id", "item_type", "item_id", "event", "whodunnit", "impersonated_by_id",
    "user_session_id", "api_token_id", "created_at", "changed_fields", "changes",
]
TABLE_STREAMS = {"public.check_deposits": CHECK_DEPOSIT_COLUMNS, "public.invoices": INVOICE_COLUMNS}
VERSIONS = "public.versions"

# Source columns that must never be copied, per table (from HCB's db/schema.rb).
SENSITIVE_COLUMNS = {
    "public.check_deposits": ["front_file_id", "back_file_id"],
    "public.invoices": [
        "memo", "item_description", "statement_descriptor", "hosted_invoice_url",
        "invoice_pdf", "manually_marked_as_paid_reason", "stripe_invoice_id",
        "stripe_charge_id", "item_stripe_id", "slug", "payout_creation_queued_job_id",
        "payment_method_card_last4", "payment_method_card_exp_month",
        "payment_method_card_exp_year", "payment_method_card_brand",
        "payment_method_card_country", "payment_method_card_funding",
        "payment_method_card_checks_address_line1_check",
        "payment_method_card_checks_address_postal_code_check",
        "payment_method_card_checks_cvc_check",
        "payment_method_ach_credit_transfer_bank_name",
        "payment_method_ach_credit_transfer_routing_number",
        "payment_method_ach_credit_transfer_swift_code",
        "payment_method_ach_credit_transfer_account_number_ciphertext",
    ],
}

# Attribute names in HCB's versions.object_changes that hold personal data, bank
# details, free text or secrets. None may be in the allowlist.
SENSITIVE_CHANGE_KEYS = [
    "account_number", "account_number_ciphertext", "account_number_bidx",
    "routing_number", "routing_number_ciphertext", "bic_code", "bic_code_ciphertext",
    "address", "address_line1", "address_line2", "address_city", "address_state",
    "address_postal_code", "address_zip", "recipient_name", "recipient_email",
    "recipient_tel", "recipient_phone_number", "recipient_information",
    "recipient_information_ciphertext", "name", "first_name", "last_name", "email",
    "backup_email", "cosigner_email", "owner_name", "owner_email", "owner_phone",
    "owner_address", "owner_birthdate", "memo", "description", "reason",
    "other_reason", "review_message", "title", "payment_for", "tin_hash",
    "signing_url", "url", "initial_password_ciphertext", "migrated_initial_password",
    "dkim_key", "verification_key", "invite_message", "instructions", "prefills",
    "manually_marked_as_paid_reason", "hosted_invoice_url", "invoice_pdf",
    "description_ciphertext", "rate_cents", "political_description",
]
# Free-text-sounding names that HCB fills from a fixed list of values.
ENUM_REASONS = {"denial_reason", "rejection_reason"}
SENSITIVE_PATTERN = re.compile(
    r"(ciphertext|_bidx|address|email|phone|tel$|name|birth|password|tin|ssn|"
    r"account_number|routing|bic|memo|description|reason|message|url|token|secret)"
)


def _effective(stream: str) -> dict:
    return {**hcb_replication_config["defaults"], **(hcb_replication_config["streams"][stream] or {})}


def _shipped_config(streams) -> dict:
    config = copy.deepcopy(hcb_replication_config)
    config["streams"] = {k: v for k, v in config["streams"].items() if k in streams}
    return config


# --- Config: table streams ---


@pytest.mark.parametrize("stream,columns", TABLE_STREAMS.items())
def test_table_stream_selects_exactly_its_allowlist(stream, columns):
    assert _effective(stream)["select"] == columns


@pytest.mark.parametrize("stream", TABLE_STREAMS)
def test_table_stream_select_is_an_allowlist(stream):
    # An exclusion list ("-col") would copy any column HCB adds later.
    assert not any(c.startswith("-") for c in _effective(stream)["select"])
    assert "sql" not in _effective(stream)


@pytest.mark.parametrize("stream", TABLE_STREAMS)
def test_table_stream_leaves_out_sensitive_columns(stream):
    select = set(_effective(stream)["select"])
    assert select.isdisjoint(SENSITIVE_COLUMNS[stream])
    flagged = {c for c in select if SENSITIVE_PATTERN.search(c)} - ENUM_REASONS
    assert flagged == set()


@pytest.mark.parametrize("stream", TABLE_STREAMS)
def test_table_stream_is_incremental_on_updated_at(stream):
    options = _effective(stream)
    assert options["mode"] == "incremental"
    assert options["primary_key"] == ["id"]
    assert options["update_key"] == "updated_at"
    assert options["object"] == "base_hcb.{stream_table}"
    assert not options.get("disabled")


# --- Config: PaperTrail stream ---


def test_versions_stream_is_an_append_only_sql_stream():
    options = _effective(VERSIONS)
    assert options["sql"] == HCB_ADMIN_WORKFLOW_VERSIONS_SQL
    assert options["mode"] == "incremental"
    assert options["primary_key"] == ["id"]
    assert options["update_key"] == "id"
    assert options["object"] == "base_hcb.admin_workflow_versions"
    assert "select" not in options
    assert not options.get("disabled")


def test_versions_sql_reads_incrementally_and_only_the_listed_models():
    sql = HCB_ADMIN_WORKFLOW_VERSIONS_SQL
    assert "{incremental_where_cond}" in sql
    assert "v.item_type = any(" in sql
    assert "*" not in sql
    # Ledger items are most of the table and are not admin work.
    assert "Ledger::Item" not in HCB_VERSION_ITEM_TYPES


def test_versions_sql_never_selects_the_raw_snapshots():
    select_list = HCB_ADMIN_WORKFLOW_VERSIONS_SQL.split("from public.versions", 1)[0]
    # object_changes is read only inside the two subqueries that cut it down.
    assert select_list.count("v.object_changes") == 2
    assert "jsonb_object_keys(v.object_changes)" in select_list
    assert "jsonb_each(v.object_changes)" in select_list
    assert not re.search(r"\bv\.object\b", select_list)


def test_change_key_allowlist_has_no_sensitive_attribute():
    keys = set(HCB_VERSION_CHANGE_KEYS)
    assert keys.isdisjoint(SENSITIVE_CHANGE_KEYS)
    flagged = {k for k in keys if SENSITIVE_PATTERN.search(k)} - ENUM_REASONS
    assert flagged == set()
    assert len(keys) == len(HCB_VERSION_CHANGE_KEYS)


def test_approval_attempt_fields_are_kept():
    for key in ("user_id", "transfer_type", "transfer_id", "attempted_amount_cents",
                "result", "denial_reason", "governance_admin_transfer_limit_id",
                "governance_request_context_id", "current_limit_amount_cents",
                "current_limit_used_amount_cents", "current_limit_remaining_amount_cents"):
        assert key in HCB_VERSION_CHANGE_KEYS
    assert "Governance::Admin::Transfer::ApprovalAttempt" in HCB_VERSION_ITEM_TYPES


def test_mirror_indexes_the_new_streams():
    specs = set(_replication_index_specs(hcb_replication_config))
    for table in ("check_deposits", "invoices"):
        assert ("base_hcb", table, ("id",)) in specs
        assert ("base_hcb", table, ("updated_at",)) in specs
    assert ("base_hcb", "admin_workflow_versions", ("id",)) in specs


# --- End to end through Sling ---


def _pg_bin(name: str) -> str | None:
    found = shutil.which(name)
    if found:
        return found
    candidates = sorted(Path("/usr/lib/postgresql").glob(f"*/bin/{name}"), reverse=True)
    return str(candidates[0]) if candidates else None


def _sling_bin() -> str | None:
    try:
        import sling

        path = sling.SLING_BIN
    except Exception:  # noqa: BLE001
        return None
    return path if path and os.path.exists(path) else None


SOURCE_ROLE = "fake_hcb_replica"
SYNC_ROLE = "hc_warehouse_dagster"
PLANTED = "fake-secret"  # every value that must stay on the source contains this
STREAMS = [*TABLE_STREAMS, VERSIONS]


def _change(old, new):
    return [old, new]


def _versions_rows():
    """(item_type, item_id, event, whodunnit, object_changes) rows, HCB-shaped."""
    p = PLANTED
    return [
        ("Governance::Admin::Transfer::ApprovalAttempt", 1, "create", "7", {
            "id": _change(None, 1), "user_id": _change(None, 7),
            "transfer_type": _change(None, "AchTransfer"), "transfer_id": _change(None, 11),
            "attempted_amount_cents": _change(None, 5000), "result": _change(None, "approved"),
            "denial_reason": _change(None, None), "current_limit_amount_cents": _change(None, 100000),
            "created_at": _change(None, "2026-12-01T00:00:00Z"),
        }),
        ("AchTransfer", 11, "update", "7", {
            "aasm_state": _change("pending", "in_transit"), "processor_id": _change(None, 7),
            "recipient_name": _change(None, f"{p} name"), "account_number_ciphertext": _change(None, f"{p} ct"),
            "routing_number": _change(None, f"{p} 021"), "payment_for": _change(None, f"{p} memo"),
        }),
        ("Wire", 12, "update", "8", {
            "aasm_state": _change("pending", "approved"), "approved_at": _change(None, "2026-12-02T00:00:00Z"),
            "account_number": _change(None, f"{p} acct"), "address_line1": _change(None, f"{p} street"),
            "recipient_information": _change(None, {"iban": f"{p} iban"}),
        }),
        ("OrganizerPositionDeletionRequest", 13, "update", "9", {
            "closed_by_id": _change(None, 9), "closed_at": _change(None, "2026-12-03T00:00:00Z"),
            "reason": _change(None, f"{p} reason"),
        }),
        ("GSuiteAccount", 14, "create", "10", {
            "g_suite_id": _change(None, 3), "address": _change(None, f"{p}@example.org"),
            "first_name": _change(None, f"{p} first"), "initial_password_ciphertext": _change(None, f"{p} pw"),
        }),
        ("Tax::Form", 15, "update", None, {
            "aasm_state": _change("sent", "completed"), "tin_hash": _change(None, f"{p} tin"),
            "address_city": _change(None, f"{p} city"), "signing_url": _change(None, f"https://{p}.example"),
        }),
        ("Ledger::Item", 16, "update", "7", {"memo": _change(None, "not an admin model")}),
        ("Event", 17, "update", "7", {
            "financially_frozen": _change(False, True), "owner_email": _change(None, f"{p}@example.org"),
        }),
        ("Invoice", 18, "destroy", "7", None),
    ]


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    initdb, pg_ctl, sling_bin = _pg_bin("initdb"), _pg_bin("pg_ctl"), _sling_bin()
    if not initdb or not pg_ctl:
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    if not sling_bin:
        pytest.skip("Sling binary not installed")
    root = tmp_path_factory.mktemp("pg")
    pgdata = root / "pgdata"
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    subprocess.run(
        [initdb, "-D", str(pgdata), "-U", "postgres", "-A", "trust", "--no-instructions"],
        check=True, capture_output=True,
    )
    options = f"-F -p {port} -h 127.0.0.1 -k '' -c ssl=off"
    subprocess.run(
        [pg_ctl, "-D", str(pgdata), "-l", str(root / "log"), "-o", options, "-w", "start"],
        check=True, capture_output=True,
    )

    def connect(dbname: str, user: str = "postgres"):
        conn = psycopg2.connect(host="127.0.0.1", port=port, user=user, dbname=dbname)
        conn.autocommit = True
        return conn

    p = PLANTED
    try:
        with closing(connect("postgres")) as conn, conn.cursor() as cur:
            cur.execute("CREATE DATABASE hcb_source")
            cur.execute("CREATE DATABASE warehouse")
            cur.execute(f"CREATE ROLE {SOURCE_ROLE} LOGIN")
            cur.execute(f"CREATE ROLE {SYNC_ROLE} LOGIN")
        with closing(connect("hcb_source")) as conn, conn.cursor() as cur:
            cur.execute(
                "CREATE TABLE public.check_deposits (id bigserial PRIMARY KEY, event_id bigint, "
                "amount_cents integer, created_at timestamp NOT NULL, updated_at timestamp NOT NULL, "
                "front_file_id varchar, back_file_id varchar, increase_id varchar, created_by_id bigint, "
                "increase_status varchar, rejection_reason varchar, column_id varchar)"
            )
            cur.execute(
                "INSERT INTO public.check_deposits (event_id, amount_cents, created_at, updated_at, "
                "front_file_id, back_file_id, increase_id, created_by_id, increase_status, column_id) "
                f"SELECT g, g * 100, now(), now(), '{p} front', '{p} back', 'dep_' || g, g, 'submitted', 'chkdep_' || g "
                "FROM generate_series(1, 20) g"
            )
            sensitive_invoice_cols = ", ".join(f"{c} text" for c in SENSITIVE_COLUMNS["public.invoices"])
            kept = [c for c in INVOICE_COLUMNS if c not in {"id", "created_at", "updated_at"}]
            types = {
                "attempted": "boolean", "auto_advance": "boolean", "livemode": "boolean",
                "reimbursable": "boolean", "aasm_state": "varchar", "status": "text",
                "payment_method_type": "text", "due_date": "timestamp",
            }
            kept_cols = ", ".join(
                f"{c} {types.get(c, 'timestamp' if c.endswith(('_at', '_for')) else 'bigint')}" for c in kept
            )
            cur.execute(
                f"CREATE TABLE public.invoices (id bigserial PRIMARY KEY, {kept_cols}, {sensitive_invoice_cols}, "
                "created_at timestamp NOT NULL, updated_at timestamp NOT NULL)"
            )
            planted = ", ".join(f"'{p} {i}'" for i, _ in enumerate(SENSITIVE_COLUMNS["public.invoices"]))
            cur.execute(
                f"INSERT INTO public.invoices (sponsor_id, status, aasm_state, amount_due, "
                f"{', '.join(SENSITIVE_COLUMNS['public.invoices'])}, created_at, updated_at) "
                f"SELECT g, 'paid', 'paid_v2', g * 1000, {planted}, now(), now() FROM generate_series(1, 15) g"
            )
            cur.execute(
                "CREATE TABLE public.versions (id bigserial PRIMARY KEY, item_type varchar NOT NULL, "
                "item_id bigint NOT NULL, event varchar NOT NULL, whodunnit varchar, created_at timestamp, "
                "object jsonb, object_changes jsonb, impersonated_by_id bigint, user_session_id bigint, "
                "api_token_id bigint)"
            )
            cur.execute("CREATE INDEX ON public.versions (item_type, item_id)")
            for item_type, item_id, event, who, changes in _versions_rows():
                cur.execute(
                    "INSERT INTO public.versions (item_type, item_id, event, whodunnit, created_at, object, "
                    "object_changes) VALUES (%s, %s, %s, %s, now(), %s, %s)",
                    (item_type, item_id, event, who, json.dumps({"snapshot": f"{p} object"}),
                     json.dumps(changes) if changes is not None else None),
                )
            cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {SOURCE_ROLE}")
        with closing(connect("warehouse")) as conn, conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA base_hcb AUTHORIZATION {SYNC_ROLE}")
            cur.execute(f"CREATE SCHEMA marts_hcb AUTHORIZATION {SYNC_ROLE}")
            reader = schema_reader.READERS["hcb_growth"]
            cur.execute(f"CREATE ROLE {reader.role} LOGIN NOINHERIT")
            cur.execute(schema_reader.render_grants_sql(reader))
        yield {"port": port, "sling": sling_bin, "connect": connect, "root": root}
    finally:
        subprocess.run([pg_ctl, "-D", str(pgdata), "-m", "immediate", "-w", "stop"], capture_output=True, check=False)


def _run_sling(cluster) -> subprocess.CompletedProcess:
    settings = {
        k: v for k, v in dict(hcb_db_connection).items()
        if k not in {"name", "type", "host", "port", "database", "user", "password",
                     "ssh_tunnel", "ssh_private_key", "connection_string"} and v is not None
    }
    source = {"type": "postgres", "host": "127.0.0.1", "port": cluster["port"],
              "database": "hcb_source", "user": SOURCE_ROLE, "sslmode": "disable", **settings}
    target = {"type": "postgres", "host": "127.0.0.1", "port": cluster["port"],
              "database": "warehouse", "user": SYNC_ROLE, "sslmode": "disable"}
    path = cluster["root"] / "replication.yaml"
    path.write_text(yaml.safe_dump(_shipped_config(STREAMS)))
    env = dict(os.environ, HCB_DB=json.dumps(source), WAREHOUSE_DB=json.dumps(target),
               SLING_HOME_DIR=str(cluster["root"] / "sling-home"))
    return subprocess.run([cluster["sling"], "run", "-r", str(path)], env=env,
                          capture_output=True, text=True, timeout=600, check=False)


def _columns(cur, table: str) -> list[str]:
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'base_hcb' AND table_name = %s ORDER BY ordinal_position",
        (table,),
    )
    return [r[0] for r in cur.fetchall()]


@pytest.fixture(scope="module")
def first_load(cluster):
    run = _run_sling(cluster)
    assert run.returncode == 0, (run.stdout + run.stderr)[-3000:]
    return run


def test_only_the_allowlisted_columns_land(cluster, first_load):
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        assert _columns(cur, "check_deposits") == CHECK_DEPOSIT_COLUMNS
        assert _columns(cur, "invoices") == INVOICE_COLUMNS
        assert _columns(cur, "admin_workflow_versions") == VERSION_COLUMNS
        cur.execute(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'base_hcb' "
            "AND table_name = 'admin_workflow_versions' AND column_name IN ('changes', 'changed_fields', 'id')"
        )
        assert dict(cur.fetchall()) == {"id": "bigint", "changed_fields": "text", "changes": "jsonb"}
        cur.execute("SELECT count(*) FROM base_hcb.check_deposits")
        assert cur.fetchone() == (20,)
        cur.execute("SELECT count(*) FROM base_hcb.invoices")
        assert cur.fetchone() == (15,)


def test_no_planted_value_reaches_the_warehouse(cluster, first_load):
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        for table in ("check_deposits", "invoices", "admin_workflow_versions"):
            cur.execute(f"SELECT count(*) FROM base_hcb.{table} t WHERE t::text LIKE %s", (f"%{PLANTED}%",))
            assert cur.fetchone() == (0,), table


def test_versions_keep_only_admin_models(cluster, first_load):
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        cur.execute("SELECT item_type FROM base_hcb.admin_workflow_versions ORDER BY id")
        types = [r[0] for r in cur.fetchall()]
    assert "Ledger::Item" not in types
    assert len(types) == len(_versions_rows()) - 1


def test_versions_changes_hold_only_allowlisted_keys(cluster, first_load):
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        cur.execute("SELECT item_type, changed_fields, changes::jsonb FROM base_hcb.admin_workflow_versions ORDER BY id")
        rows = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
    for _, changes in rows.values():
        assert set(changes or {}) <= set(HCB_VERSION_CHANGE_KEYS)
    fields, attempt = rows["Governance::Admin::Transfer::ApprovalAttempt"]
    assert attempt["user_id"] == [None, 7]
    assert attempt["result"] == [None, "approved"]
    assert attempt["transfer_type"] == [None, "AchTransfer"]
    assert "id" not in attempt and "created_at" not in attempt
    ach_fields, ach = rows["AchTransfer"]
    assert ach == {"aasm_state": ["pending", "in_transit"], "processor_id": [None, 7]}
    # Names of changed attributes are kept, their values are not.
    assert ach_fields.split(",") == sorted([
        "aasm_state", "processor_id", "recipient_name", "account_number_ciphertext",
        "routing_number", "payment_for",
    ])
    assert rows["OrganizerPositionDeletionRequest"][1] == {
        "closed_by_id": [None, 9], "closed_at": [None, "2026-12-03T00:00:00Z"],
    }
    assert rows["GSuiteAccount"][1] == {"g_suite_id": [None, 3]}
    assert rows["Tax::Form"][1] == {"aasm_state": ["sent", "completed"]}
    assert rows["Event"][1] == {"financially_frozen": [False, True]}
    assert rows["Invoice"] == (None, None)


def test_second_run_appends_only_new_versions(cluster, first_load):
    with closing(cluster["connect"]("hcb_source")) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO public.versions (item_type, item_id, event, whodunnit, created_at, object_changes) "
            "VALUES ('Disbursement', 20, 'update', '7', now(), %s), "
            "('Ledger::Item', 21, 'update', '7', now(), '{}')",
            (json.dumps({"aasm_state": ["reviewing", "pending"], "fulfilled_by_id": [None, 7]}),),
        )
    run = _run_sling(cluster)
    output = run.stdout + run.stderr
    assert run.returncode == 0, output[-3000:]
    assert 'inserted 1 rows into "base_hcb"."admin_workflow_versions"' in output
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM base_hcb.admin_workflow_versions")
        assert cur.fetchone() == (len(_versions_rows()),)
        cur.execute("SELECT changes::jsonb FROM base_hcb.admin_workflow_versions WHERE item_type = 'Disbursement'")
        assert cur.fetchone() == ({"aasm_state": ["reviewing", "pending"], "fulfilled_by_id": [None, 7]},)


def test_hcb_growth_reader_can_read_the_new_tables(cluster, first_load):
    role = schema_reader.READERS["hcb_growth"].role
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        for table in ("base_hcb.check_deposits", "base_hcb.invoices", "base_hcb.admin_workflow_versions"):
            cur.execute("SELECT has_table_privilege(%s, %s, 'SELECT')", (role, table))
            assert cur.fetchone() == (True,), table
