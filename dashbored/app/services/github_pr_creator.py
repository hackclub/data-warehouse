"""Create a PR to hackclub/data-warehouse with generated warehouse code.

Uses libcst to structurally patch assets.py instead of regex anchors.
Uses PyYAML to patch sources.yml instead of string manipulation.
"""

from __future__ import annotations

import base64
import json
import re
import time
from pathlib import Path

import libcst as cst
import requests
import yaml


UPSTREAM_REPO = "hackclub/data-warehouse"
BASE_BRANCH = "main"
API = "https://api.github.com"
API_TIMEOUT = 10
FORK_READY_TIMEOUT = 10
SLING_ASSETS_PATH = "orpheus_engine/defs/sling/assets.py"
SLING_DEFINITIONS_PATH = "orpheus_engine/defs/sling/definitions.py"
SLING_PROGRAMS_DIR = "orpheus_engine/defs/sling/programs"
SOURCES_DIR = "orpheus_engine_dbt/models/sources"
DAU_MODEL_PATH = "orpheus_engine_dbt/models/summer_2026_analytics/summer_unified_time_log.sql"
WAREHOUSE_CATALOG_PATH = "warehouse_catalog.json"

_SCHEMA_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")
_MAX_PG_IDENTIFIER_BYTES = 63


class ConflictError(Exception):
    pass


class _GithubPrBase:
    """Shared GitHub API plumbing for fork-based PR creation.

    Forks upstream to the user's account, pushes there, then opens
    a cross-repo PR back to upstream. The contribution shows up as
    authored by the user.
    """

    def __init__(self, token: str, program_name: str, generated: dict, user: dict):
        self.token = token
        self.headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
        }
        self.program = program_name
        self.generated = generated
        self.user = user
        self._fork_repo = None

    @property
    def fork_repo(self) -> str:
        if not self._fork_repo:
            self._fork_repo = self._ensure_fork()
        return self._fork_repo

    def create(self) -> dict:
        self._check_conflicts()

        branch = f"dashbored/add-{self.program}"
        base_sha = self._get_ref_sha(f"heads/{BASE_BRANCH}")

        if self._ref_exists(f"heads/{branch}", repo=self.fork_repo):
            raise ConflictError(
                f"Branch '{branch}' already exists on your fork. "
                f"A PR for '{self.program}' may already be open."
            )

        tree_entries = self._build_tree()
        if not tree_entries:
            raise ConflictError("No files to commit")

        self._sync_fork()

        base_tree = self._get_commit_tree(base_sha, repo=self.fork_repo)
        new_tree_sha = self._create_tree(tree_entries, base_tree, repo=self.fork_repo)
        commit_sha = self._create_commit(
            self._commit_message(),
            new_tree_sha,
            base_sha,
            repo=self.fork_repo,
        )

        # Everything above is either read-only or produces unreferenced git
        # objects, so a failure leaves nothing behind. The ref is the first
        # thing a retry would trip over, so it goes last and gets rolled back.
        self._create_ref(branch, commit_sha, repo=self.fork_repo)
        try:
            return self._create_pr_request(branch, self.user.get("github_username", ""))
        except Exception:
            self._delete_ref(branch, repo=self.fork_repo)
            raise

    def _check_conflicts(self):
        source_file = _sources_file_path(self.generated)
        if self._fetch_file(source_file) is not None:
            source_name = _dbt_source_name(self.generated)
            raise ConflictError(
                f"{source_file} already exists — dbt source {source_name!r} "
                f"is already declared. Pick a different program name."
            )

        if self.generated.get("catalog_entry"):
            catalog_conflict = warehouse_catalog_conflict(
                self._require_file(WAREHOUSE_CATALOG_PATH), self.generated
            )
            if catalog_conflict:
                raise ConflictError(catalog_conflict)

        if not wants_dau(self.generated):
            return
        conflict = dau_model_conflict(self._require_file(DAU_MODEL_PATH), self.program)
        if conflict:
            raise ConflictError(conflict)

    def _build_tree(self) -> list[dict]:
        raise NotImplementedError

    def _commit_message(self) -> str:
        return f"Add {self.program} warehouse mirror via dashbored"

    def _pr_body(self) -> str:
        raise NotImplementedError

    def _create_pr_request(self, branch: str, username: str) -> dict:
        r = self._api(
            "POST", "pulls",
            json={
                "title": self._commit_message(),
                "head": f"{username}:{branch}",
                "base": BASE_BRANCH,
                "body": self._pr_body(),
            },
        )
        return r.json()

    def _blob(self, path: str, content: str) -> dict:
        return {"path": path, "mode": "100644", "type": "blob", "content": content}

    def _dau_tree_entries(self) -> list[dict]:
        if not wants_dau(self.generated):
            return []
        content = self._require_file(DAU_MODEL_PATH)
        patched = patch_dau_sql(content, self.program, self.generated)
        return [self._blob(DAU_MODEL_PATH, patched)]

    def _sources_tree_entry(self) -> list[dict]:
        return [self._blob(
            _sources_file_path(self.generated),
            sources_file_content(self.generated),
        )]

    def _catalog_tree_entry(self) -> list[dict]:
        if not self.generated.get("catalog_entry"):
            return []
        content = self._require_file(WAREHOUSE_CATALOG_PATH)
        patched = patch_warehouse_catalog(content, self.generated)
        return [self._blob(WAREHOUSE_CATALOG_PATH, patched)]

    def _dau_section(self) -> str:
        custom = custom_dau_sql(self.generated)
        if custom:
            return (
                f"<details>\n<summary>hand-written DAU SQL (from the wizard, needs review)"
                f"</summary>\n\n```sql\n{custom}\n```\n</details>"
            )

        parts = []
        if self.generated.get("dau_ht_claims"):
            parts.append(
                f"<details>\n<summary>hackatime claims CTE (draft, needs review)</summary>\n\n"
                f"```sql\n{self.generated['dau_ht_claims']}\n```\n</details>"
            )
        if self.generated.get("dau_custom_hourly"):
            parts.append(
                f"<details>\n<summary>custom time CTE (draft, needs review)</summary>\n\n"
                f"```sql\n{self.generated['dau_custom_hourly']}\n```\n</details>"
            )
        return "\n\n".join(parts)

    def _api(self, method: str, path: str, repo: str = UPSTREAM_REPO, **kwargs) -> requests.Response:
        url = f"{API}/repos/{repo}/{path}" if not path.startswith("http") else path
        kwargs.setdefault("timeout", API_TIMEOUT)
        r = requests.request(method, url, headers=self.headers, **kwargs)
        r.raise_for_status()
        return r

    def _ensure_fork(self) -> str:
        username = self.user.get("github_username", "")
        repo_name = UPSTREAM_REPO.split("/")[1]
        fork_full = f"{username}/{repo_name}"

        try:
            r = self._api("GET", "", repo=fork_full)
            if r.json().get("fork"):
                return fork_full
        except requests.HTTPError:
            pass

        r = self._api("POST", "forks", json={"default_branch_only": True})
        fork_full = r.json()["full_name"]

        # Forking is asynchronous. Waiting it out would blow the gunicorn
        # request window, so give up quickly and let the user retry against
        # the fork GitHub is already building.
        deadline = time.monotonic() + FORK_READY_TIMEOUT
        while True:
            try:
                self._api("GET", f"git/ref/heads/{BASE_BRANCH}", repo=fork_full)
                return fork_full
            except requests.HTTPError:
                if time.monotonic() >= deadline:
                    raise ConflictError(
                        f"GitHub is still creating your fork of {UPSTREAM_REPO}. "
                        f"Give it a moment and submit again."
                    )
                time.sleep(1)

    def _sync_fork(self):
        """Fast-forward the fork's main to upstream, without clobbering it."""
        try:
            self._api("POST", "merge-upstream", repo=self.fork_repo, json={"branch": BASE_BRANCH})
        except requests.HTTPError:
            pass

    def _fetch_file(self, path: str, repo: str = UPSTREAM_REPO) -> str | None:
        """None means the file is genuinely absent; anything else raises."""
        try:
            r = self._api("GET", f"contents/{path}", repo=repo)
        except requests.HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                return None
            raise
        return base64.b64decode(r.json()["content"]).decode()

    def _require_file(self, path: str, repo: str = UPSTREAM_REPO) -> str:
        try:
            content = self._fetch_file(path, repo=repo)
        except requests.RequestException as e:
            raise ConflictError(
                f"GitHub would not serve '{path}' ({e}). Nothing was changed — try again in a minute."
            ) from e
        if content is None:
            raise ConflictError(
                f"'{path}' no longer exists in {repo}. dashbored has to patch it to build this PR."
            )
        return content

    def _get_ref_sha(self, ref: str, repo: str = UPSTREAM_REPO) -> str:
        return self._api("GET", f"git/ref/{ref}", repo=repo).json()["object"]["sha"]

    def _ref_exists(self, ref: str, repo: str = UPSTREAM_REPO) -> bool:
        try:
            self._api("GET", f"git/ref/{ref}", repo=repo)
        except requests.HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                return False
            raise
        return True

    def _create_ref(self, branch: str, sha: str, repo: str = UPSTREAM_REPO):
        self._api("POST", "git/refs", repo=repo, json={"ref": f"refs/heads/{branch}", "sha": sha})

    def _delete_ref(self, branch: str, repo: str = UPSTREAM_REPO):
        try:
            self._api("DELETE", f"git/refs/heads/{branch}", repo=repo)
        except requests.RequestException:
            pass

    def _get_commit_tree(self, sha: str, repo: str = UPSTREAM_REPO) -> str:
        return self._api("GET", f"git/commits/{sha}", repo=repo).json()["tree"]["sha"]

    def _create_tree(self, entries: list[dict], base_tree: str, repo: str = UPSTREAM_REPO) -> str:
        r = self._api("POST", "git/trees", repo=repo, json={"tree": entries, "base_tree": base_tree})
        return r.json()["sha"]

    def _create_commit(self, message: str, tree_sha: str, parent_sha: str, repo: str = UPSTREAM_REPO) -> str:
        r = self._api(
            "POST", "git/commits",
            repo=repo,
            json={"message": message, "tree": tree_sha, "parents": [parent_sha]},
        )
        return r.json()["sha"]


class GithubPrCreator(_GithubPrBase):
    """Creates PRs for sling/postgres-backed programs."""

    def __init__(
        self,
        token: str,
        program_name: str,
        generated: dict,
        encrypted_url: str,
        user: dict,
    ):
        super().__init__(token, program_name, generated, user)
        self.encrypted_url = encrypted_url

    def _check_conflicts(self):
        super()._check_conflicts()
        program_file_path = f"{SLING_PROGRAMS_DIR}/{self.program}.py"
        if self._fetch_file(program_file_path) is not None:
            raise ConflictError(
                f"Program '{self.program}' already has a file at {program_file_path}"
            )
        conflict = check_conflicts(self._require_file(SLING_ASSETS_PATH), self.program)
        if conflict:
            raise ConflictError(conflict)

    def _build_tree(self) -> list[dict]:
        program_file_path = f"{SLING_PROGRAMS_DIR}/{self.program}.py"
        entries = [
            self._blob(program_file_path, self.generated["program_file"]),
        ]
        entries.extend(self._sources_tree_entry())
        entries.extend(self._catalog_tree_entry())
        entries.extend(self._dau_tree_entries())
        return entries

    def _pr_body(self) -> str:
        tables_list = ", ".join(self.generated.get("table_names") or []) or "see config"

        return f"""add `{self.program}` to the warehouse.

tables: {tables_list}
env var: `{self.generated['env_var_name']}`

<details>
<summary>connection url (age-encrypted)</summary>

```
{self.encrypted_url}
```
set as `{self.generated['env_var_name']}` in deployment env.
</details>

{self._dau_section()}

---
*via [dashbored](https://dashbored.hackclub.com)*"""


class AirtablePrCreator(_GithubPrBase):
    """Creates PRs for airtable-backed programs.

    The native Airtable sync (orpheus_engine/defs/airtable_sync) already loads
    every base its token can read, so the PR adds no loader code: it pins the
    base to base_airtable_<program> in warehouse_catalog.json, declares the dbt
    source, and wires the DAU model.
    """

    def _commit_message(self) -> str:
        return f"Add {self.program} airtable program via dashbored"

    def _check_conflicts(self):
        super()._check_conflicts()
        conflict = warehouse_catalog_pin_conflict(
            self._require_file(WAREHOUSE_CATALOG_PATH), self.generated
        )
        if conflict:
            raise ConflictError(conflict)

    def _build_tree(self) -> list[dict]:
        entries = self._sources_tree_entry()
        entries.append(self._blob(
            WAREHOUSE_CATALOG_PATH,
            patch_warehouse_catalog_pin(
                self._require_file(WAREHOUSE_CATALOG_PATH), self.generated
            ),
        ))
        entries.extend(self._dau_tree_entries())
        return entries

    def _pr_body(self) -> str:
        tables_list = ", ".join(self.generated.get("table_names") or []) or "see sources.yml"
        pin = self.generated.get("catalog_pin") or {}

        return f"""add `{self.program}` to the warehouse (airtable).

tables: {tables_list}
sync: the native Airtable sync (`orpheus_engine/defs/airtable_sync`) loads every table of base `{pin.get("source_id", "")}` once its token (`AIRTABLE_SYNC_PAT`) can read the base, polled every few minutes (every 2-3 minutes while the base is busy) and reconciled daily. this PR adds no loader code.

schema: `warehouse_catalog.json` pins the base to `{pin.get("schema", "")}`. if the sync already loads the base under another name, it renames that schema to the pinned name on its next run.

{self._dau_section()}

---
*via [dashbored](https://dashbored.hackclub.com)*"""


def check_conflicts(source: str, program: str) -> str | None:
    """Check if a program already exists in assets.py (legacy monolith check)."""
    try:
        tree = cst.parse_module(source)
    except cst.ParserSyntaxError:
        return None

    target_names = {f"{program}_db_connection", f"{program}_replication_config"}

    for stmt in tree.body:
        names = _assignment_names(stmt)
        for name in names:
            if name in target_names:
                return f"Program '{program}' already exists in assets.py (found {name})"
    return None


def check_program_file_conflict(program: str, repo_root: Path | None = None) -> str | None:
    """Check if a per-program file already exists."""
    if repo_root is not None:
        path = repo_root / SLING_PROGRAMS_DIR / f"{program}.py"
        if path.exists():
            return f"Program '{program}' already has a file at {SLING_PROGRAMS_DIR}/{program}.py"
    return None


def patch_sling_assets(source: str, program: str, generated: dict) -> str:
    """Refuse to patch a program that is already in assets.py, then patch."""
    conflict = check_conflicts(source, program)
    if conflict:
        raise ConflictError(conflict)
    return patch_assets_py(source, program, generated)


def patch_assets_py(source: str, program: str, generated: dict) -> str:
    """Structurally patch assets.py using libcst."""
    tree = cst.parse_module(source)

    tree = _visit_required(
        tree, _EnvVarInserter(generated["env_var_name"]), "_SLING_CONNECTION_URL_ENV_VARS"
    )
    tree = _visit_required(
        tree,
        _ConnectionsListInserter(generated["connection_variable_name"]),
        "the connections= list of sling_replication_resource",
    )
    tree = _insert_before_assignment(
        tree, "warehouse_db_connection", generated["connection_resource"]
    )

    suffix = f'{generated["replication_config"]}\n\n{generated["asset_function"]}\n'
    new_stmts = list(cst.parse_module(suffix).body)
    if new_stmts:
        new_stmts[0] = new_stmts[0].with_changes(
            leading_lines=[cst.EmptyLine(), cst.EmptyLine()]
        )
    tree = tree.with_changes(body=(*tree.body, *new_stmts))

    return tree.code


def patch_definitions_py(source: str, program: str, generated: dict) -> str:
    """Add import and asset list entry to definitions.py."""
    name = generated["definitions_import"]

    anchor = "    sling_replication_resource,\n"
    if anchor not in source:
        raise ConflictError(
            f"Could not find the sling_replication_resource import in "
            f"{SLING_DEFINITIONS_PATH}; dashbored's patch needs updating."
        )
    source = source.replace(anchor, f"    {name},\n{anchor}")

    tree = cst.parse_module(source)
    entry_name = generated["definitions_asset_entry"].strip().rstrip(",")
    tree = _visit_required(
        tree, _AssetsListInserter(entry_name), f"the assets= list in {SLING_DEFINITIONS_PATH}"
    )

    return tree.code


def _visit_required(tree: cst.Module, inserter: cst.CSTTransformer, what: str) -> cst.Module:
    """Run a transformer that must find its target, or say so out loud."""
    tree = tree.visit(inserter)
    if not inserter.done:
        raise ConflictError(f"Could not find {what}; dashbored's patch needs updating.")
    return tree


def _dbt_source_name(generated: dict) -> str:
    """Extract the dbt source name from the generated sources_yml fragment."""
    text = generated.get("sources_yml", "")
    m = re.search(r'name:\s*(\S+)', text)
    return m.group(1) if m else ""


def _sources_file_path(generated: dict) -> str:
    return f"{SOURCES_DIR}/{_dbt_source_name(generated)}.yml"


def sources_file_content(generated: dict) -> str:
    """Produce a standalone dbt source file from the generated fragment."""
    fragment = generated.get("sources_yml", "")
    if not fragment:
        return ""
    return "version: 2\n\nsources:\n" + fragment + "\n"


def patch_sources_yml(source: str, generated: dict) -> str:
    """Deprecated: kept for test compatibility. Use sources_file_content instead."""
    return sources_file_content(generated)


def wants_dau(generated: dict) -> bool:
    return bool((generated.get("dau_sql") or "").strip())


def custom_dau_sql(generated: dict) -> str | None:
    """The hand-written CTEs, when the review tab is showing them instead of ours.

    Both generators fold custom SQL into dau_sql and leave the auto-generated
    pieces in place beside it, so the difference between the two is the only
    signal that the user overrode them.
    """
    shown = (generated.get("dau_sql") or "").strip()
    if not shown:
        return None

    window = (generated.get("dau_program_window") or "").strip()
    body = shown[len(window):].strip() if window and shown.startswith(window) else shown
    ours = "\n\n".join(
        filter(None, [generated.get("dau_ht_claims"), generated.get("dau_custom_hourly")])
    ).strip()
    return body if body and body != ours else None


def patch_dau_sql(source: str, program: str, generated: dict) -> str:
    """Insert DAU CTEs into the unified time log model at the right anchor points."""
    result = source

    if wants_dau(generated):
        conflict = dau_model_conflict(source, program)
        if conflict:
            raise ConflictError(conflict)

    if wants_dau(generated) and not generated.get("dau_program_window"):
        raise ConflictError(
            f"'{program}' has DAU SQL but no program window: every CTE in "
            f"{DAU_MODEL_PATH.rsplit('/', 1)[-1]} is joined to program_windows, so without "
            f"a start date the program reports zero DAU. Go back and set one."
        )

    pw = generated.get("dau_program_window")
    if pw:
        entry = re.sub(r"^-- program_windows entry:\n", "", pw).strip().rstrip(",")
        anchor = _require_anchor(
            re.search(
                r"(\s*\)\s*AS\s+t\(program_name,\s*start_at,\s*end_at_exclusive\))",
                result,
            ),
            "the program_windows VALUES list",
        )
        before = result[:anchor.start()]
        lines = before.split("\n")
        for i in range(len(lines) - 1, -1, -1):
            stripped = lines[i].lstrip()
            if stripped.startswith("--") or not stripped:
                continue
            comment = lines[i].find("--")
            code = lines[i][:comment] if comment >= 0 else lines[i]
            if ")" in code and not code.rstrip().endswith(","):
                idx = code.rfind(")")
                lines[i] = lines[i][:idx + 1] + "," + lines[i][idx + 1:]
            break
        before = "\n".join(lines)
        result = before + f"\n        {entry}\n    " + result[anchor.start():]

    custom = custom_dau_sql(generated)
    if custom:
        return _verify_dau_patch(source, _patch_custom_dau(result, program, custom))

    ht = generated.get("dau_ht_claims")
    if ht:
        claims_cte = re.sub(r"^-- DRAFT:.*\n(-- .*\n)*", "", ht).strip()
        anchor = _require_anchor(
            re.search(r"^all_claims_raw AS \(", result, re.MULTILINE),
            "the all_claims_raw CTE",
        )
        result = result[:anchor.start()] + claims_cte + "\n\n" + result[anchor.start():]
        result = _union_into_claims(result, program)

    ch = generated.get("dau_custom_hourly")
    if ch:
        anchor = _require_anchor(
            re.search(r"^custom_in_window AS \(", result, re.MULTILINE),
            "the custom_in_window CTE",
        )
        result = result[:anchor.start()] + ch.strip() + "\n\n" + result[anchor.start():]
        result = _union_into_custom(result, program)

    return _verify_dau_patch(source, result)


def _union_into_claims(result: str, program: str) -> str:
    anchor = _require_anchor(
        re.search(r"(UNION ALL SELECT \* FROM \S+_ht_claims\s*\n)(\),)", result),
        "the last UNION ALL inside all_claims_raw",
    )
    return _insert_at(
        result, anchor.end(1), f"    UNION ALL SELECT * FROM {program}_ht_claims\n"
    )


def _union_into_custom(result: str, program: str) -> str:
    anchor = _require_anchor(
        re.search(r"(UNION ALL SELECT \* FROM \S+_custom_hourly\s*\n)(\s*\) c\b)", result),
        "the last UNION ALL inside custom_in_window",
    )
    return _insert_at(
        result, anchor.end(1), f"            UNION ALL SELECT * FROM {program}_custom_hourly\n"
    )


def _insert_at(source: str, index: int, text: str) -> str:
    return source[:index] + text + source[index:]


def _patch_custom_dau(result: str, program: str, custom: str) -> str:
    """Ship the CTEs the user wrote, wired into the same UNIONs the generated ones use.

    The wizard asks for CTEs named <program>_ht_claims and <program>_custom_hourly;
    anything else it defines is a helper those two select from. A block that defines
    neither cannot be reached by the model at all, so refuse it instead of committing
    dead SQL under a DAU tab that claimed it was in.
    """
    block = custom.strip().rstrip(";").rstrip()

    # The CTEs are spliced into the model's existing WITH clause, so a WITH the
    # user (or the LLM they pasted the copy-prompt into) wrote would land in the
    # middle of that list, where Postgres rejects it.  Strip leading -- comments
    # first so they can't hide the keyword from re.match.
    bare = re.sub(r"^(\s*--[^\n]*\n)*\s*", "", block)
    lead = re.match(r"WITH\s+(RECURSIVE\s+)?", bare, re.IGNORECASE)
    if lead and lead.group(1):
        raise ConflictError(
            f"The custom DAU SQL opens with WITH RECURSIVE. Its CTEs go into the WITH "
            f"clause {DAU_MODEL_PATH.rsplit('/', 1)[-1]} already has, which is not recursive "
            f"and cannot be made recursive for one program. Rewrite them without recursion."
        )
    if lead:
        block = bare[lead.end():]

    _dau_check(block, "The custom DAU SQL")
    defined = [name for name, _, _ in _top_level_ctes(block)]

    wired = False
    if f"{program}_ht_claims" in defined:
        result = _union_into_claims(result, program)
        wired = True
    if f"{program}_custom_hourly" in defined:
        result = _union_into_custom(result, program)
        wired = True

    if not wired:
        raise ConflictError(
            f"The custom DAU SQL defines {', '.join(defined) or 'no top-level CTE'}, but the "
            f"model only reads '{program}_ht_claims' and '{program}_custom_hourly'. Rename a "
            f"CTE to one of those so the DAU model can select from it."
        )

    anchor = _require_anchor(
        re.search(r"^all_claims_raw AS \(", result, re.MULTILINE),
        "the all_claims_raw CTE",
    )
    return _insert_at(result, anchor.start(), _sql_comma_terminated(block) + "\n\n")


_SQL_NONCODE = re.compile(r"--[^\n]*|'(?:[^']|'')*'|\"[^\"]*\"|\{\{.*?\}\}", re.S)


def _sql_blank(sql: str) -> str:
    """The SQL with comments, literals and jinja blanked out, every offset preserved.

    Block comments are handled with a depth counter so nested /* ... /* ... */ ... */
    is blanked as a unit (the regex fallback matched the inner pair only).
    """
    def _blank(m):
        return re.sub(r"[^\n]", " ", m.group())

    out = []
    i, n = 0, len(sql)
    while i < n:
        m = _SQL_NONCODE.match(sql, i)
        if m:
            out.append(_blank(m))
            i = m.end()
        elif sql.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if sql.startswith("/*", j):
                    depth += 1
                    j += 2
                elif sql.startswith("*/", j):
                    depth -= 1
                    j += 2
                else:
                    j += 1
            out.append(re.sub(r"[^\n]", " ", sql[i:j]))
            i = j
        else:
            out.append(sql[i])
            i += 1
    return "".join(out)


def _top_level_ctes(sql: str) -> list[tuple[str, int, int]]:
    """(name, offset of the name, offset past the closing paren) for each CTE in the WITH clause.

    Paren depth, not indentation: a block the user pasted indented defines its CTEs
    just as much as one flush against column 1, and a `foo AS (` inside a CTE body
    defines nothing.
    """
    blanked = _sql_blank(sql)
    depths, closes = [], {}
    stack: list[int] = []
    depth = 0
    for i, ch in enumerate(blanked):
        depths.append(depth)
        if ch == "(":
            stack.append(i)
            depth += 1
        elif ch == ")":
            depth -= 1
            if stack:
                closes[stack.pop()] = i

    entries = []
    for m in re.finditer(r"\b(\w+)\s+AS\s*\(", blanked, re.IGNORECASE):
        open_at = m.end() - 1
        if depths[m.start()] == 0 and open_at in closes:
            entries.append((m.group(1), m.start(), closes[open_at] + 1))
    return entries


def _sql_comma_terminated(block: str) -> str:
    """Comma after the last actual SQL, not inside whatever comment trails it."""
    end = len(_sql_blank(block).rstrip())
    if end and block[end - 1] == ",":
        return block
    return block[:end] + "," + block[end:]


def _line_of(source: str, offset: int) -> int:
    return source.count("\n", 0, offset) + 1


def _dau_check(sql: str, label: str):
    """The DAU model is SQL, so compile()/yaml.safe_load() cannot vouch for it.

    Catches the ways a CTE list stays a plausible-looking diff while no longer
    being SQL Postgres will run: unbalanced parens, a repeated query name ("WITH
    query name specified more than once"), and a comma eaten by a -- comment.
    """
    blanked = _sql_blank(sql)
    if blanked.count("(") != blanked.count(")"):
        raise ConflictError(
            f"{label} has unbalanced parentheses "
            f"({blanked.count('(')} open, {blanked.count(')')} close)."
        )

    ctes = _top_level_ctes(sql)
    names = [name for name, _, _ in ctes]
    dupes = sorted({name for name in names if names.count(name) > 1})
    if dupes:
        raise ConflictError(
            f"{label} defines {', '.join(dupes)} more than once. Postgres rejects a WITH "
            f"clause with a repeated query name, so this would break the model for every "
            f"program."
        )

    for (name, _, end), (nxt, nxt_start, _) in zip(ctes, ctes[1:]):
        if "," not in blanked[end:nxt_start]:
            raise ConflictError(
                f"{label} has no comma between CTE '{name}' (line {_line_of(sql, end)}) and "
                f"'{nxt}' — a trailing `--` comment swallowed it. Move the comment above the "
                f"CTE and try again."
            )


def _verify_dau_patch(source: str, patched: str) -> str:
    """Everything the patch added has to be reachable, or the program reports zero DAU."""
    _dau_check(patched, DAU_MODEL_PATH)

    before = {name for name, _, _ in _top_level_ctes(source)}
    blanked = _sql_blank(patched)
    orphans = [
        name
        for name, start, end in _top_level_ctes(patched)
        if name not in before
        and not re.search(rf"\b{re.escape(name)}\b", blanked[:start] + blanked[end:])
    ]
    if orphans:
        raise ConflictError(
            f"{', '.join(orphans)} would be added to {DAU_MODEL_PATH} but nothing in the "
            f"model selects from them, so those hours would never reach DAU. Name the CTEs "
            f"'<program>_ht_claims' and '<program>_custom_hourly' and let helpers feed them."
        )
    return patched


def dau_model_conflict(source: str, program: str) -> str | None:
    """Every program in the model already owns its CTE names and a program_windows row."""
    names = {name for name, _, _ in _top_level_ctes(source)}
    clash = sorted(names & {f"{program}_ht_claims", f"{program}_custom_hourly"})
    if clash:
        return (
            f"{DAU_MODEL_PATH} already defines {', '.join(clash)}. Adding {program} again "
            f"would repeat a WITH query name, which Postgres rejects — pick a different "
            f"program name, or edit the existing CTE by hand."
        )
    if re.search(rf"^\s*\('{re.escape(program)}',", source, re.MULTILINE):
        return (
            f"'{program}' already has a program_windows row in {DAU_MODEL_PATH}. A second "
            f"row would double every hour it logs — pick a different program name, or edit "
            f"the existing window by hand."
        )
    return None


def _require_anchor(match: re.Match | None, what: str) -> re.Match:
    if not match:
        raise ConflictError(
            f"Could not find {what} in {DAU_MODEL_PATH}. The model changed shape — "
            f"dashbored's DAU patch needs updating before this PR can include DAU support."
        )
    return match


class _EnvVarInserter(cst.CSTTransformer):
    def __init__(self, env_var: str):
        self.env_var = env_var
        self._in_target = False
        self.done = False

    def visit_Assign(self, node: cst.Assign) -> bool:
        for target in node.targets:
            if isinstance(target.target, cst.Name):
                if target.target.value == "_SLING_CONNECTION_URL_ENV_VARS":
                    self._in_target = True
        return True

    def leave_Assign(self, original: cst.Assign, updated: cst.Assign) -> cst.Assign:
        self._in_target = False
        return updated

    def leave_List(self, original: cst.List, updated: cst.List) -> cst.List:
        if not self._in_target:
            return updated

        elements = list(updated.elements)
        if not elements:
            elements.append(cst.Element(
                value=cst.SimpleString(f'"{self.env_var}"'),
            ))
            self._in_target = False
            self.done = True
            return updated.with_changes(elements=elements)

        ref_comma = elements[0].comma
        new_el = cst.Element(
            value=cst.SimpleString(f'"{self.env_var}"'),
            comma=ref_comma,
        )
        elements.insert(-1, new_el)

        self._in_target = False
        self.done = True
        return updated.with_changes(elements=elements)


class _ConnectionsListInserter(cst.CSTTransformer):
    def __init__(self, var_name: str):
        self.var_name = var_name
        self._in_target = False
        self.done = False

    def visit_Assign(self, node: cst.Assign) -> bool:
        for target in node.targets:
            if isinstance(target.target, cst.Name):
                if target.target.value == "sling_replication_resource":
                    self._in_target = True
        return True

    def leave_Assign(self, original: cst.Assign, updated: cst.Assign) -> cst.Assign:
        self._in_target = False
        return updated

    def leave_List(self, original: cst.List, updated: cst.List) -> cst.List:
        if not self._in_target:
            return updated

        elements = list(updated.elements)
        if not elements:
            elements.append(cst.Element(value=cst.Name(self.var_name)))
            self._in_target = False
            self.done = True
            return updated.with_changes(elements=elements)

        ref_comma = elements[0].comma
        new_el = cst.Element(
            value=cst.Name(self.var_name),
            comma=ref_comma,
        )

        insert_idx = len(elements) - 1
        for i, el in enumerate(elements):
            if isinstance(el.value, cst.Name) and el.value.value == "warehouse_db_connection":
                insert_idx = i
                break
        elements.insert(insert_idx, new_el)

        self._in_target = False
        self.done = True
        return updated.with_changes(elements=elements)


class _AssetsListInserter(cst.CSTTransformer):
    def __init__(self, entry: str):
        self.entry = entry
        self._in_assets_kwarg = False
        self.done = False

    def visit_Arg(self, node: cst.Arg) -> bool:
        if isinstance(node.keyword, cst.Name) and node.keyword.value == "assets":
            self._in_assets_kwarg = True
        return True

    def leave_Arg(self, original: cst.Arg, updated: cst.Arg) -> cst.Arg:
        self._in_assets_kwarg = False
        return updated

    def leave_List(self, original: cst.List, updated: cst.List) -> cst.List:
        if not self._in_assets_kwarg or self.done:
            return updated

        elements = list(updated.elements)
        if not elements:
            elements.append(cst.Element(value=cst.Name(self.entry)))
            self.done = True
            return updated.with_changes(elements=elements)

        ref_comma = elements[0].comma
        new_el = cst.Element(
            value=cst.Name(self.entry),
            comma=ref_comma,
        )
        elements.insert(-1, new_el)
        self.done = True
        return updated.with_changes(elements=elements)


def _insert_before_assignment(
    tree: cst.Module, target_name: str, code: str,
) -> cst.Module:
    body = list(tree.body)
    new_stmts = cst.parse_module(code + "\n\n").body

    for i, stmt in enumerate(body):
        names = _assignment_names(stmt)
        if target_name in names:
            for j, new_stmt in enumerate(new_stmts):
                body.insert(i + j, new_stmt)
            return tree.with_changes(body=body)

    for new_stmt in new_stmts:
        body.insert(-1, new_stmt)
    return tree.with_changes(body=body)


def _assignment_names(stmt: cst.BaseStatement) -> set[str]:
    names: set[str] = set()
    if isinstance(stmt, cst.SimpleStatementLine):
        for item in stmt.body:
            if isinstance(item, cst.Assign):
                for target in item.targets:
                    if isinstance(target.target, cst.Name):
                        names.add(target.target.value)
    return names


def _yaml_check(patched: str, label: str):
    yaml.safe_load(patched)


def _json_check(patched: str, label: str):
    json.loads(patched)


def warehouse_catalog_conflict(source: str, generated: dict) -> str | None:
    entry = generated.get("catalog_entry")
    if not entry:
        return None
    name = entry.get("name", "")
    if not _SCHEMA_IDENT_RE.match(name) or len(name.encode("utf-8")) > _MAX_PG_IDENTIFIER_BYTES:
        return (
            f"Target schema {name!r} is not a valid Postgres identifier for "
            f"{WAREHOUSE_CATALOG_PATH}."
        )
    try:
        doc = json.loads(source)
    except json.JSONDecodeError as e:
        return f"'{WAREHOUSE_CATALOG_PATH}' is not valid JSON ({e})."
    existing = {s.get("name") for s in doc.get("schemas", []) if isinstance(s, dict)}
    if name in existing:
        return (
            f"Schema '{name}' is already declared in {WAREHOUSE_CATALOG_PATH}. "
            f"Pick a different program or target schema name."
        )
    return None


def patch_warehouse_catalog(source: str, generated: dict) -> str:
    """Insert the new schema's entry into warehouse_catalog.json, sorted by name."""
    entry = generated.get("catalog_entry")
    if not entry:
        return source
    conflict = warehouse_catalog_conflict(source, generated)
    if conflict:
        raise ConflictError(conflict)
    doc = json.loads(source)
    schemas = list(doc.get("schemas", []))
    schemas.append(entry)
    schemas.sort(key=lambda s: s["name"])
    doc["schemas"] = schemas
    return json.dumps(doc, indent=2) + "\n"


def _airtable_family(doc: dict) -> dict | None:
    for family in (doc.get("dynamic_schemas") or {}).get("families", []):
        if family.get("prefix") == "base_airtable_":
            return family
    return None


def warehouse_catalog_pin_conflict(source: str, generated: dict) -> str | None:
    """Why the base's pin cannot go into warehouse_catalog.json, or None."""
    pin = generated.get("catalog_pin")
    if not pin:
        return "dashbored generated no warehouse_catalog.json pin for this Airtable base."
    name, base_id = pin.get("schema", ""), pin.get("source_id", "")
    if not _SCHEMA_IDENT_RE.match(name) or len(name.encode("utf-8")) > _MAX_PG_IDENTIFIER_BYTES:
        return f"Target schema {name!r} is not a valid Postgres identifier for {WAREHOUSE_CATALOG_PATH}."
    if not re.fullmatch(r"app[A-Za-z0-9]{14}", base_id or ""):
        return f"{base_id!r} is not an Airtable base id."
    try:
        doc = json.loads(source)
    except json.JSONDecodeError as e:
        return f"'{WAREHOUSE_CATALOG_PATH}' is not valid JSON ({e})."
    family = _airtable_family(doc)
    if family is None:
        return f"{WAREHOUSE_CATALOG_PATH} has no base_airtable_ dynamic schema family; dashbored's patch needs updating."
    for existing in family.get("pinned_schemas", []):
        if existing.get("schema") == name:
            return f"Schema '{name}' is already pinned to base {existing.get('source_id')} in {WAREHOUSE_CATALOG_PATH}. Pick a different program name."
        if existing.get("source_id") == base_id:
            return f"Base {base_id} is already pinned to '{existing.get('schema')}' in {WAREHOUSE_CATALOG_PATH}; it already has a warehouse schema."
    if name in {s.get("name") for s in doc.get("schemas", []) if isinstance(s, dict)}:
        return f"Schema '{name}' is already declared in {WAREHOUSE_CATALOG_PATH}. Pick a different program name."
    return None


def patch_warehouse_catalog_pin(source: str, generated: dict) -> str:
    """Add the base's pin to the base_airtable_ family in warehouse_catalog.json, sorted by schema."""
    conflict = warehouse_catalog_pin_conflict(source, generated)
    if conflict:
        raise ConflictError(conflict)
    doc = json.loads(source)
    family = _airtable_family(doc)
    pins = list(family.get("pinned_schemas", []))
    pins.append(dict(generated["catalog_pin"]))
    pins.sort(key=lambda p: p["schema"])
    family["pinned_schemas"] = pins
    return json.dumps(doc, indent=2) + "\n"


def validate_locally(repo_root: Path | None, program: str, generated: dict) -> dict:
    if repo_root is None:
        return {}

    results = {}

    if generated.get("source_type") == "airtable":
        # No loader code: the native Airtable sync loads the base. The PR pins it.
        checks = [
            ("warehouse_catalog.json", WAREHOUSE_CATALOG_PATH,
             lambda s: patch_warehouse_catalog_pin(s, generated), _json_check),
        ]
    else:
        program_file = generated.get("program_file", "")
        if program_file:
            conflict = check_program_file_conflict(program, repo_root)
            if conflict:
                return {"program_file": {"ok": False, "error": conflict}}
            try:
                compile(program_file, f"programs/{program}.py", "exec")
                results["program_file"] = {"ok": True, "lines": program_file.count("\n")}
            except SyntaxError as e:
                results["program_file"] = {"ok": False, "error": str(e)}
        checks = []

    if generated.get("catalog_entry"):
        checks.append(
            ("warehouse_catalog.json", WAREHOUSE_CATALOG_PATH,
             lambda s: patch_warehouse_catalog(s, generated), _json_check)
        )

    if wants_dau(generated):
        checks.append(
            (DAU_MODEL_PATH.rsplit("/", 1)[-1], DAU_MODEL_PATH,
             lambda s: patch_dau_sql(s, program, generated), _dau_check)
        )

    for label, relpath, patch, check in checks:
        path = repo_root / relpath
        if not path.exists():
            continue
        try:
            patched = patch(path.read_text())
            if check:
                check(patched, label)
            results[label] = {"ok": True, "lines": patched.count("\n")}
        except Exception as e:
            results[label] = {"ok": False, "error": str(e)}

    source_file_label = _sources_file_path(generated).rsplit("/", 1)[-1]
    try:
        content = sources_file_content(generated)
        _yaml_check(content, source_file_label)
        results[source_file_label] = {"ok": True, "lines": content.count("\n")}
    except Exception as e:
        results[source_file_label] = {"ok": False, "error": str(e)}

    return results
