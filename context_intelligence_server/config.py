"""Configuration via pydantic-settings for the Context Intelligence Server.

Values are resolved in this priority order (highest first):

1. Environment variables (``AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_*``).
2. YAML configuration file — path from the
   ``AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_CONFIG_FILE`` environment variable,
   or ``server-config.yaml`` in the working directory if it exists.
3. Built-in defaults.
"""

import hashlib
import logging
import os
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field, field_validator, model_validator
from pydantic.fields import FieldInfo
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

# Environment variable used to locate the YAML configuration file.
# This variable is intentionally NOT covered by the AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_
# prefix — it is read directly from the environment before the Settings class is
# instantiated, so the prefix-based machinery cannot apply.
_CONFIG_FILE_ENV = "AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_CONFIG_FILE"
_CONFIG_FILE_DEFAULT = "server-config.yaml"

logger = logging.getLogger(__name__)

# Config keys that USED to exist and were removed or renamed in the headless
# refactor.  Pydantic's settings sources silently drop unknown keys, so an
# operator upgrading a live deployment whose YAML still carries one of these
# would get a SILENT behaviour change (e.g. a customized timeout reverting to
# default, or a dashboard toggle becoming a no-op).  We warn loudly instead of
# failing -- the server must still boot -- so the drop is never invisible.
_REMOVED_CONFIG_KEYS: dict[str, str] = {
    "web_ui_enabled": (
        "removed -- the server is headless-only and has no web UI toggle; "
        "delete this key from your config"
    ),
    "dashboard_inactive_timeout": (
        "renamed to 'status_inactive_timeout' (same units/behaviour); "
        "rename this key or your override is ignored and the default is used"
    ),
}

# ---------------------------------------------------------------------------
# GUID validation helpers (Entra identities)
# ---------------------------------------------------------------------------
# Anchored pattern for lowercase hex groups of 8-4-4-4-12.
# re.fullmatch() anchors the match to the full string, so braces, urn:uuid:
# prefixes, and trailing junk are all rejected without explicit anchors in the
# pattern.
_GUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
# The all-zeros sentinel is explicitly rejected — a placeholder accidentally
# left in config should never authorize anyone.
_ALL_ZEROS_GUID = "00000000-0000-0000-0000-000000000000"


def _validate_identity_map(
    v: dict[str, dict[str, str]] | None,
    field_name: str,
    *,
    allow_empty: bool = False,
) -> dict[str, dict[str, str]] | None:
    """Shared validator for GUID-keyed identity maps (entra_identities, service_identities).

    Enforces the same rules for both fields so they stay in sync:

    - ``None`` passes through (field is optional).
    - An empty dict is rejected (fail-closed; omit or null-out to disable),
      UNLESS ``allow_empty=True`` (entra_identities only), in which case an
      empty dict is accepted and returned as ``{}`` so the server can boot on a
      fresh /data volume and be populated at runtime via the /admin API.
    - Every key must be a valid lowercase GUID in 8-4-4-4-12 form after
      normalization (rejects braces, urn:uuid: prefixes, trailing junk).
    - The all-zeros GUID is rejected (placeholder sentinel).
    - Every value must carry a non-empty, non-whitespace ``id`` string.
    - Keys are normalized to lowercase and returned as such.

    ``field_name`` is included verbatim in error messages so operators can tell
    which field failed at startup.
    """
    if v is None:
        return None
    if len(v) == 0:
        if allow_empty:
            # entra_identities ONLY: an explicit empty map is permitted so the
            # server boots on a fresh /data volume and is populated at runtime
            # via PUT /admin/identities (bootstrap). service_identities does NOT
            # pass allow_empty, so {} there remains a fail-closed startup error.
            return {}
        raise ValueError(
            f"{field_name} must contain at least one entry if specified; "
            "omit it or use null to disable"
        )
    normalized: dict[str, dict[str, str]] = {}
    for oid, meta in v.items():
        oid_lower = oid.lower()
        if not _GUID_RE.fullmatch(oid_lower):
            raise ValueError(
                f"{field_name} key {oid!r} must be a valid GUID "
                "(xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx)"
            )
        if oid_lower == _ALL_ZEROS_GUID:
            raise ValueError(
                f"{field_name} key {oid!r} must not be the all-zeros GUID; "
                "use the real oid from 'az ad signed-in-user show --query id -o tsv'"
            )
        contributor_id = meta.get("id")
        if not isinstance(contributor_id, str) or not contributor_id.strip():
            raise ValueError(
                f"{field_name}[{oid!r}]['id'] must be a non-empty, "
                f"non-whitespace string, got {contributor_id!r}"
            )
        normalized[oid_lower] = meta
    return normalized


def _build_identity_map_from(
    identity_dict: dict[str, dict[str, str]] | None,
) -> dict[str, str]:
    """Shared helper: return ``{oid_lower -> id}`` for a GUID-keyed identity map.

    Returns an empty dict when ``identity_dict`` is ``None`` or empty.
    Keys are lowercased as a belt-and-suspenders guarantee: the field validator
    already normalizes them, but both ``build_identity_map()`` and
    ``build_service_identity_map()`` need identical casing behaviour.
    """
    if not identity_dict:
        return {}
    return {oid.lower(): meta["id"] for oid, meta in identity_dict.items()}


def _default_identity_store_path(filename: str) -> str:
    """Return a host-install-writable default path for an identity-map store file.

    These paths used to default to "/data/identity/<filename>" -- an Azure
    Files volume path baked in for the container deployment. On a plain
    (non-container) host install nothing mounts /data, so the
    seed-on-first-boot write in IdentityStore.seed() silently failed with
    PermissionError: the server kept running fail-closed on the in-memory
    map, but nothing was ever persisted to disk, and any key added later via
    the /admin API would vanish on restart.

    Default to the invoking user's own writable data dir instead, using the
    same ~/.local/share/ci-server/... layout already illustrated as the
    host-install convention in YamlConfigSettingsSource's docstring above
    (its blob_path / log_path example values). Container deployments are
    unaffected: they set these paths explicitly via env/YAML (e.g.
    amplifier-online.yaml sets entra_identities_store_path to the mounted
    /data volume) -- this default only matters when nothing overrides it.
    """
    return str(Path.home() / ".local" / "share" / "ci-server" / "identity" / filename)


class YamlConfigSettingsSource(PydanticBaseSettingsSource):
    """Load settings from a YAML configuration file.

    The file path is resolved in this order:

    1. The ``yaml_file`` argument passed to the constructor (for tests / explicit use).
    2. The ``AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_CONFIG_FILE`` environment variable.
    3. ``server-config.yaml`` in the current working directory (silently skipped if
       it does not exist).

    Keys in the YAML file correspond to the field names in :class:`Settings` without
    the ``AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_`` prefix.  Unknown keys are ignored.

    Example ``server-config.yaml``::

        neo4j_url: neo4j://localhost:7687
        neo4j_password: ""
        blob_path: /home/user/.local/share/ci-server/blobs
        log_path: /home/user/.local/share/ci-server/logs/server.jsonl
    Environment variables always take precedence over values in the YAML file.
    """

    def __init__(
        self,
        settings_cls: type[BaseSettings],
        yaml_file: Path | None = None,
    ) -> None:
        super().__init__(settings_cls)
        if yaml_file is None:
            env_path = os.environ.get(_CONFIG_FILE_ENV)
            yaml_file = Path(env_path) if env_path else Path(_CONFIG_FILE_DEFAULT)
        self.yaml_file = yaml_file
        self._data: dict[str, Any] = {}
        if self.yaml_file.exists():
            with open(self.yaml_file) as fh:
                loaded = yaml.safe_load(fh)
                if isinstance(loaded, dict):
                    self._data = loaded

    def get_field_value(
        self, field: FieldInfo, field_name: str
    ) -> tuple[Any, str, bool]:
        if field_name in self._data:
            return self._data[field_name], field_name, False
        return None, field_name, False

    def __call__(self) -> dict[str, Any]:
        # Warn (do not fail) when the YAML still carries a config key that was
        # removed/renamed: pydantic silently drops unknown keys, so without this
        # the drop would be invisible on an upgrade.
        for key in self._data:
            if (
                key in _REMOVED_CONFIG_KEYS
                and key not in self.settings_cls.model_fields
            ):
                logger.warning(
                    "Ignoring obsolete config key %r in %s: %s",
                    key,
                    self.yaml_file,
                    _REMOVED_CONFIG_KEYS[key],
                )
        return {
            k: v for k, v in self._data.items() if k in self.settings_cls.model_fields
        }


class Neo4jClientConfig(BaseModel):
    """One Neo4j logical client (admin OR cypher_query). Same shape for both.

    Future RBAC fields (rbac_role, database, etc.) land in THIS object -- no
    new top-level knobs later (doc 11 Structured config).
    """

    url: str
    username: str = "neo4j"
    password: str = ""
    # access_mode steers session routing/intent. "WRITE" for admin, "READ" for
    # cypher_query. On a Community single instance over bolt:// this is a
    # routing HINT, not server-side enforcement (doc 11 Honest caveat).
    access_mode: Literal["READ", "WRITE"] = "WRITE"

    @property
    def auth(self) -> tuple[str, str] | None:
        """Return (username, password), or None when password is empty.

        Mirrors the existing registry.py semantics: an empty password means
        "no auth" (None), so behavior is identical to today's flat path.
        """
        return (self.username, self.password) if self.password else None


class Neo4jConfig(BaseModel):
    """The structured `neo4j` block: two same-shaped clients.

    When present, BOTH sub-clients are required (pydantic enforces this), so
    the only fallback case the startup guard must detect is
    `Settings.neo4j is None`.
    """

    admin: Neo4jClientConfig
    cypher_query: Neo4jClientConfig

    @model_validator(mode="after")
    def _validate_access_modes(self) -> "Neo4jConfig":
        """Enforce role/access_mode correctness -- fail loud, not silent.

        `Neo4jClientConfig.access_mode` defaults to "WRITE", so a `cypher_query`
        block that is a copy-paste of `admin` (or simply omits `access_mode`)
        would silently behave as a WRITE-capable "read" client -- defeating the
        entire point of the two-client split. Reject that at construction time:

        - `admin.access_mode` MUST be "WRITE" (the read/write client).
        - `cypher_query.access_mode` MUST be "READ" (the read-intent client).

        Both violations are reported together so the operator sees one clear
        message naming exactly which client has the wrong access_mode.
        """
        errors: list[str] = []
        if self.admin.access_mode != "WRITE":
            errors.append(
                f"neo4j.admin.access_mode must be 'WRITE', got "
                f"{self.admin.access_mode!r}"
            )
        if self.cypher_query.access_mode != "READ":
            errors.append(
                f"neo4j.cypher_query.access_mode must be 'READ', got "
                f"{self.cypher_query.access_mode!r}"
            )
        if errors:
            raise ValueError(
                "Neo4j client config invariant violated: " + "; ".join(errors)
            )
        return self


class ContributorGrant(BaseModel):
    """Scoped capabilities granted to one authenticated contributor."""

    workspaces: list[str] | None = None
    all_workspaces: bool = False
    capabilities: set[Literal["live:write", "recovery:write", "data:read"]]

    @model_validator(mode="after")
    def _validate_workspace_scope(self) -> "ContributorGrant":
        if self.all_workspaces == (self.workspaces is not None):
            raise ValueError(
                "contributor grant must specify exactly one of all_workspaces or workspaces"
            )
        if self.workspaces is not None and (
            not self.workspaces or any(not value.strip() for value in self.workspaces)
        ):
            raise ValueError("contributor grant workspaces must be non-empty strings")
        return self


class RecoveryConfig(BaseModel):
    """Opt-in native recovery ingress configuration."""

    enabled: bool = False
    # Server-issued permits are the default whenever recovery is enabled. The
    # switch exists only for an existing deployment that has not upgraded its
    # recovery client yet; it deliberately does not weaken the default.
    permit_required: bool = True
    permit_ttl_seconds: int = 15
    guard_lease_path: str | None = None
    receipt_store_path: str | None = None
    claims_store_path: str | None = None
    queues_path: str | None = None
    retry_after_seconds: int = 2

    @field_validator("retry_after_seconds")
    @classmethod
    def _positive_retry_after(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("recovery.retry_after_seconds must be > 0")
        return value

    @field_validator("permit_ttl_seconds")
    @classmethod
    def _positive_permit_ttl(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("recovery.permit_ttl_seconds must be > 0")
        return value


class RetentionResumeConfig(BaseModel):
    """Explicit storage qualification, NOT an automatic filesystem certification.

    The selected profile attests durable SQLite/FULL + directory fsync, stable
    non-reused (device,inode,birth-time) generations, trusted UTC, and exclusively
    cooperative in-process blob writers. Azure Files is not implicitly qualified.
    Pin the observed root; a remount changing it fails maintenance closed.
    """

    storage_profile: Literal["linux-statx-qualified-v1"]
    qualified: Literal[True]
    volume_id: str = Field(min_length=1, max_length=128)
    root_device: int = Field(ge=0)
    root_inode: int = Field(ge=1)
    root_birth_ns: int = Field(ge=1)


class Settings(BaseSettings):
    """Application settings for the Context Intelligence Server."""

    model_config = SettingsConfigDict(
        env_prefix="AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_",
        env_nested_delimiter="__",
    )

    # -------------------------------------------------------------------------
    # Server
    # -------------------------------------------------------------------------
    server_host: str = "0.0.0.0"
    server_port: int = 8000
    # None preserves v3 previews and legacy interrupted-on-restart deletion.
    retention_resume: RetentionResumeConfig | None = None

    # Gunicorn worker timeouts (run() in main.py). Both were hardcoded until
    # the incident below made that a problem: a durable-spool boot whose
    # crash-recovery work is legitimately O(backlog size) (see
    # crash_recovery_respawn_limit above) can take minutes on a large
    # backlog, and gunicorn's own worker-timeout watchdog cannot distinguish
    # "still doing legitimate startup work" from "hung" -- it just SIGKILLs
    # the worker either way, which then gets restarted by systemd and repeats
    # the same slow boot forever. Defaults (30s / 10s) are UNCHANGED from the
    # previous hardcoded values, so this PR is a no-op unless an operator
    # opts in to raise them for a deployment that expects a slow/large-backlog
    # boot.
    #
    # gunicorn_worker_timeout: seconds gunicorn allows a worker to go silent
    #   (no heartbeat) before killing it. See gunicorn's `timeout` setting.
    # gunicorn_graceful_timeout: seconds gunicorn waits for a worker to finish
    #   handling in-flight work after SIGTERM before force-killing it. See
    #   gunicorn's `graceful_timeout` setting.
    gunicorn_worker_timeout: int = 30
    gunicorn_graceful_timeout: int = 10

    # -------------------------------------------------------------------------
    # Authentication
    # -------------------------------------------------------------------------
    api_key: str | None = None

    @field_validator("api_key", mode="before")
    @classmethod
    def _normalize_api_key(cls, v: str | None) -> str | None:
        """Normalize empty string to None so that api_key: '' in config disables auth."""
        return None if v == "" else v

    # Per-contributor API keys (NESTED form, design D4): the keystore is keyed by
    # the SHA-256 hex digest of the raw token (64 lowercase hex chars), and each
    # value is a metadata dict carrying at least ``id`` (the contributor id). The
    # nested shape leaves room to add ``role`` / ``label`` later without a breaking
    # config change. Raw tokens NEVER appear here — only their digests.
    #
    #   api_keys:
    #     "<64-hex sha256 of token>":
    #       id: owner
    #     "<64-hex sha256 of token>":
    #       id: peer-test
    api_keys: dict[str, dict[str, str]] | None = None

    @field_validator("api_keys", mode="after")
    @classmethod
    def _validate_api_keys(
        cls, v: dict[str, dict[str, str]] | None
    ) -> dict[str, dict[str, str]] | None:
        """Fail-closed: raise unless every entry is ``<64-hex> -> {"id": <non-empty str>}``.

        Rejects (by raising ``ValueError``):
        - an explicitly empty dict (omit or null-out to disable authentication);
        - a key that is not exactly 64 lowercase-hex characters after normalization
          (whitespace characters are rejected because they are not valid hex digits);
        - a value whose ``id`` is missing, empty, or whitespace-only.

        Non-dict values are already rejected by pydantic's ``dict[str, dict[str, str]]``
        coercion before this validator runs (``mode="after"``), so no extra
        ``isinstance`` check is needed here.

        Digest keys are normalized to lowercase before validation and returned as
        lowercase so an UPPERCASE digest in a config file maps correctly to the
        lowercase hexdigest produced by ``hashlib.sha256(...).hexdigest()``.

        NOTE: Duplicate digest keys in YAML/dict collapse to last-wins at the YAML
        parse level, before this validator sees the data.  Detection is not possible
        here.
        """
        if v is None:
            return None
        # An explicitly empty map is a SUPPORTED bootstrap state (symmetric with
        # entra_identities): the server boots fail-CLOSED with zero keys and is
        # populated at runtime via the admin API (PUT /admin/keys/{sha256hash}).
        if len(v) == 0:
            return {}
        normalized: dict[str, dict[str, str]] = {}
        for digest, meta in v.items():
            digest_lower = digest.lower()
            if len(digest_lower) != 64 or not all(
                c in "0123456789abcdef" for c in digest_lower
            ):
                raise ValueError(
                    f"api_keys key {digest!r} must be a 64-character SHA-256 hex digest"
                )
            contributor_id = meta.get("id")
            if not isinstance(contributor_id, str) or not contributor_id.strip():
                raise ValueError(
                    f"api_keys[{digest!r}]['id'] must be a non-empty, "
                    f"non-whitespace string, got {contributor_id!r}"
                )
            normalized[digest_lower] = meta
        return normalized

    def build_keystore(self) -> dict[str, str]:
        """Return ``{sha256_hex(token) -> contributor_id}`` for all configured keys.

        Combines the legacy ``api_key`` (folded to id ``"owner"``) with every entry
        in ``api_keys``.  An empty result means authentication is disabled (no keys
        configured) — backward-compatible with ``api_key=None`` setups.

        For the nested ``api_keys`` form the dict key IS already the SHA-256 hex
        digest of the token, so it is used verbatim; only the legacy single
        ``api_key`` is hashed here (over its UTF-8 bytes) so the bearer token sent
        in the Authorization header and the digest derived here always match.
        """
        ks: dict[str, str] = {}
        # Legacy api_key folds to contributor id "owner" for back-compat.
        if self.api_key is not None:
            digest = hashlib.sha256(self.api_key.encode()).hexdigest()
            ks[digest] = "owner"
        # Explicit per-contributor keys: key is the digest, value carries id.
        # (May overwrite the legacy "owner" entry if the same digest is present.)
        # Defensive .lower(): validator normalizes digests, but belt-and-suspenders here.
        for digest, meta in (self.api_keys or {}).items():
            ks[digest.lower()] = meta["id"]
        return ks

    # -------------------------------------------------------------------------
    # Entra authentication (auth_mode=entra)
    # -------------------------------------------------------------------------
    # auth_mode selects which resolver is active: "static" = today's sha256
    # keystore; "entra" = JWT validation via Entra / JWKS.  Exactly one mode
    # is active at a time — no "both".  Choosing "entra" without the required
    # supporting fields is a hard startup error (AC7 / §8b).
    auth_mode: Literal["static", "entra"] = "static"

    # allow_unauthenticated: the SOLE fail-open trigger in the whole server.
    #
    # An empty keystore / identity map alone NO LONGER fails open: the server
    # BOOTS fail-CLOSED with zero credentials (a supported bootstrap state,
    # announced by a loud startup WARNING) and every request 401/403s until the
    # store is populated at runtime via the /admin API.
    #
    # The ONLY way to make the server pass EVERY request through unauthenticated
    # is to set this flag to True AND leave credentials unconfigured
    # (auth_enabled=False).  In that case the middleware fails open and
    # create_asgi_app() emits a loud "WIDE OPEN" warning at startup.
    #
    # This flag exists ONLY for the test harness and local dev environments
    # where auth is intentionally disabled.  Never set it in production.
    # (In auth_mode=entra it has no effect: EntraResolver.auth_enabled is always
    # True, so the fail-open branch can never fire regardless of this flag.)
    allow_unauthenticated: bool = False

    # Compatibility preserves the historical write-implies-read behaviour.
    # Scoped deployments must explicitly grant each capability per contributor.
    access_control_mode: Literal["compatibility", "scoped"] = "compatibility"
    contributor_grants: dict[str, ContributorGrant] = Field(default_factory=dict)
    recovery: RecoveryConfig = Field(default_factory=RecoveryConfig)

    @field_validator("contributor_grants")
    @classmethod
    def _validate_contributor_grants(
        cls, grants: dict[str, ContributorGrant]
    ) -> dict[str, ContributorGrant]:
        if any(not contributor_id.strip() for contributor_id in grants):
            raise ValueError("contributor grant ids must be non-empty strings")
        return grants

    @model_validator(mode="after")
    def _validate_scoped_access_control(self) -> "Settings":
        if self.access_control_mode == "scoped" and not self.contributor_grants:
            raise ValueError(
                "contributor_grants must not be empty when access_control_mode='scoped'"
            )
        return self

    def recovery_paths(self) -> tuple[Path, Path, Path, Path]:
        """Resolve recovery storage beside the configured writable queue root.

        Defaults deliberately derive from ``queues_path`` rather than a
        hard-coded container-only location, so scoped tests and host installs
        do not create `/data` as a side effect of building the ASGI app.
        """
        root = Path(self.queues_path)
        base = root.parent
        recovery_queue = Path(self.recovery.queues_path or base / "recovery-queues")
        receipt_store = Path(
            self.recovery.receipt_store_path or base / "recovery-receipts.sqlite3"
        )
        claims_store = Path(
            self.recovery.claims_store_path or base / "session-claims.sqlite3"
        )
        lease = Path(
            self.recovery.guard_lease_path or base / "recovery-guard-lease.json"
        )
        return recovery_queue, receipt_store, claims_store, lease

    def _identity_store_and_mutability(self) -> tuple[Path, bool]:
        """Return the current mode's identity store path and whether this server
        can seed or mutate it (configured seeds or an enabled admin capability).

        Pure configuration: no filesystem access.  ``~`` is expanded.
        """
        if self.auth_mode == "static":
            return (
                Path(self.api_keys_store_path).expanduser(),
                bool(
                    self.build_keystore()
                    or self.resolve_admin_api_key_digest() is not None
                ),
            )
        return (
            Path(self.entra_identities_store_path).expanduser(),
            bool(
                self.entra_admin_role
                or self.build_identity_map()
                or self.build_service_identity_map()
            ),
        )

    def active_identity_store_path(self) -> Path | None:
        """Return the identity store this process must own, or ``None``.

        Used by identity initialization (a worker thread), never by early
        synchronous boot.  The store is *active* when this server can seed or
        mutate it, **or when the file already exists**: an existing store is
        read and enforced regardless of seeds, so it is locked like any other.

        Only genuine absence (``FileNotFoundError``) means "absent".  A path
        that cannot be inspected raises ``ValueError`` (identity then reports
        unavailable) instead of silently disabling protection; a dangling
        symlink counts as present.  An unselected, absent path is never
        created, locked, or loaded.
        """
        path, mutable = self._identity_store_and_mutability()
        if mutable:
            return path
        try:
            os.lstat(path)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise ValueError(
                f"identity store path {path} cannot be inspected ({exc!r}); "
                "refusing to treat it as absent"
            ) from exc
        return path

    def stateful_root(self) -> Path:
        """Return the one volume root that the process-instance lock protects.

        The file lock is meaningful only when it covers *every* durable
        single-writer resource.  The live queue's parent is the implicit root:
        the live queue, session-claim ledger, recovery queue and receipt ledger
        must each be a DIRECT child of it (the defaults already are).  A deeper
        spelling such as ``<root>/nested/recovery`` is refused: another server
        rooted at ``<root>/nested`` could name the same resource yet take a
        different root lock, so two writers would drain it independently.
        Direct children make every contender of a shared resource resolve to the
        same canonical root, hence the same lock.

        The identity store is deliberately NOT part of this root.  It is guarded
        by its own canonical per-store ``IdentityStoreLock`` (taken during
        identity initialization, before any load or seed), which is independent
        of the queue root.  The default store lives under the user's data dir
        while the default queue root is ``/data``, so requiring containment here
        would reject the supported default layout for every authenticated
        configuration.

        This runs synchronously during early boot, so it is configuration-only
        and never inspects the identity file.
        """
        live_queue = Path(self.queues_path).resolve()
        root = live_queue.parent
        recovery_queue, receipt_store, claims_store, _lease = self.recovery_paths()
        protected = [
            ("live queue", live_queue),
            ("session claims", claims_store.resolve()),
        ]
        if self.recovery.enabled:
            protected.extend(
                (
                    ("recovery queue", recovery_queue.resolve()),
                    ("recovery receipt ledger", receipt_store.resolve()),
                )
            )
        split = [f"{name}={path}" for name, path in protected if path.parent != root]
        if split:
            rendered = ", ".join(split)
            raise ValueError(
                "all mutable server state must be beneath the live queue parent "
                f"{root}, with queues and ledgers as its direct children so one "
                "root lock covers every shared resource; incompatible paths: "
                f"{rendered}"
            )
        return root

    # azure_client_id / azure_tenant_id: the App Registration coordinates.
    # Both are required when auth_mode="entra".  Empty / whitespace-only
    # strings are normalized to None so that a template placeholder in a YAML
    # file (e.g. azure_client_id: "") behaves identically to omitting the field
    # and triggers a clear startup error rather than a silent wrong-value lookup.
    azure_client_id: str | None = None
    azure_tenant_id: str | None = None

    @field_validator("azure_client_id", "azure_tenant_id", mode="before")
    @classmethod
    def _normalize_azure_field(cls, v: Any) -> str | None:
        """Normalize empty/whitespace-only strings to None (mirrors _normalize_api_key)."""
        if v is None:
            return None
        if isinstance(v, str) and not v.strip():
            return None
        return v

    # entra_identities: the oid→contributor map — exact parity with api_keys.
    #
    # Shape: { "<oid-GUID>": {"id": "<contributor>"} }  (value = {id} only)
    #
    # Key  = the user's Azure AD object ID (oid), stored verbatim (public id);
    #        not hashed — hashing buys nothing for a public id and hurts auditability.
    # Value = {"id": "<contributor>"} matching the api_keys payload — same
    #        contributor string space, same write-once provenance semantics.
    #
    # Many oids → one contributor works automatically: each oid is its own key
    # with the same "id" value (e.g. two AD identities for the same person).
    #
    # NOTE: oid is a persistent personal identifier.  Do NOT commit real oid
    # values to product repos — use env/secret injection or a git-ignored map
    # (see §3 PII note in the auth plan).
    entra_identities: dict[str, dict[str, str]] | None = None

    @field_validator("entra_identities", mode="after")
    @classmethod
    def _validate_entra_identities(
        cls, v: dict[str, dict[str, str]] | None
    ) -> dict[str, dict[str, str]] | None:
        """Fail-closed: raise unless every entry is ``<GUID> -> {"id": <non-empty str>}``.

        Delegates to the shared ``_validate_identity_map()`` helper which enforces
        GUID key validation, the all-zeros sentinel rejection, non-empty ``id``
        requirement, and key lowercasing.  See that function's docstring for the
        full rule set.

        This validator runs in ``mode="after"``, so pydantic has already coerced
        the field as ``dict[str, dict[str, str]]`` before this function is called.
        Non-dict values and non-string ``id`` values are caught by pydantic before
        reaching this code.
        """
        return _validate_identity_map(v, "entra_identities", allow_empty=True)

    @model_validator(mode="after")
    def _validate_entra_config(self) -> "Settings":
        """Cross-field startup validator for auth_mode='entra' (AC7).

        When auth_mode is 'entra' ALL of the following must be present and
        non-None after normalization:
        - azure_client_id
        - azure_tenant_id

        entra_identities is NOT required: an empty/omitted identity map is a
        supported bootstrap state (populate at runtime via /admin/identities).

        A single ValueError names every missing field so the operator sees one
        clear startup message rather than cryptic downstream failures.
        """
        if self.auth_mode == "entra":
            errors: list[str] = []
            if self.azure_client_id is None:
                errors.append(
                    "azure_client_id is required when auth_mode='entra'; "
                    "set AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_AZURE_CLIENT_ID "
                    "or azure_client_id in the config file"
                )
            if self.azure_tenant_id is None:
                errors.append(
                    "azure_tenant_id is required when auth_mode='entra'; "
                    "set AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_AZURE_TENANT_ID "
                    "or azure_tenant_id in the config file"
                )
            # NOTE: entra_identities is intentionally NOT required here.
            # An empty/omitted map is a SUPPORTED bootstrap state: the server
            # boots and operators onboard the first oid at runtime via the
            # IdentityAdmin-gated /admin/identities API. main.create_asgi_app()
            # logs a loud warning when the effective map is empty at startup.
            if errors:
                raise ValueError(
                    "Entra auth misconfiguration (startup refused): "
                    + "; ".join(errors)
                )
        return self

    def build_identity_map(self) -> dict[str, str]:
        """Return ``{oid_lower -> contributor_id}`` for all configured Entra identities.

        Mirrors ``build_keystore()`` — returns a plain ``{key: contributor_id}``
        dict that the EntraResolver can use for O(1) lookup after extracting the
        ``oid`` claim from a validated JWT.

        Keys are lowercased as a belt-and-suspenders guarantee: the field
        validator already normalizes them, but the resolver also lowercases the
        JWT ``oid`` claim before lookup, so both sides use the same casing.
        """
        return _build_identity_map_from(self.entra_identities)

    # -------------------------------------------------------------------------
    # M2 non-interactive auth: service / app-token identity path
    # -------------------------------------------------------------------------
    # service_identities: the OID → contributor map for service principals /
    # managed identities.  Same shape as entra_identities; first-boot-only seed
    # into the SAME shared store entra_identities uses (oids are disjoint across
    # users and service principals, so one oid -> contributor map serves both).
    #
    # Shape: { "<oid-GUID>": {"id": "<contributor>"} }
    #
    # Validation rules are identical to entra_identities (both delegate to the
    # shared _validate_identity_map() helper) — GUID keys, non-empty id, no
    # all-zeros sentinel.
    #
    # This field is OPTIONAL.  The service identity path never participates in
    # the _validate_entra_config cross-field check, so auth_mode=entra boots
    # with only client_id / tenant_id / entra_identities.
    service_identities: dict[str, dict[str, str]] | None = None

    @field_validator("service_identities", mode="after")
    @classmethod
    def _validate_service_identities(
        cls, v: dict[str, dict[str, str]] | None
    ) -> dict[str, dict[str, str]] | None:
        """Same GUID-map rules as entra_identities (shared helper); empty map allowed.

        Delegates to ``_validate_identity_map()`` with ``allow_empty=True`` --
        an empty map is a supported bootstrap state, not a startup error.
        """
        return _validate_identity_map(v, "service_identities", allow_empty=True)

    def build_service_identity_map(self) -> dict[str, str]:
        """Return ``{oid_lower -> contributor_id}`` for all configured service identities.

        Mirrors ``build_identity_map()`` — returns a plain ``{key: contributor_id}``
        dict for O(1) lookup after extracting the ``oid`` claim from an app token.

        Returns ``{}`` when ``service_identities`` is ``None`` or empty.
        """
        return _build_identity_map_from(self.service_identities)

    # -------------------------------------------------------------------------
    # Admin API key (static mode only — gates /admin/* map-mutation endpoints)
    # -------------------------------------------------------------------------
    # admin_api_key is a separate credential from the data-auth api_keys.
    # It is set via the YAML config file (same CONFIG_FILE that carries api_keys)
    # and/or the env var below (env overrides YAML — standard pydantic-settings
    # priority).  Empty string is normalised to None so that admin_api_key: ""
    # in a YAML template behaves identically to omitting the field.
    admin_api_key: str | None = None

    @field_validator("admin_api_key", mode="before")
    @classmethod
    def _normalize_admin_api_key(cls, v: object) -> str | None:
        """Normalize empty string to None (mirrors _normalize_api_key)."""
        return None if v == "" else v  # type: ignore[return-value]

    # admin_api_key_sha256 is the RECOMMENDED way to configure the admin key:
    # store the SHA-256 hex digest of the admin token at rest, never the raw
    # token — mirroring how the data-auth ``api_keys`` map stores digests, not
    # tokens (see docs/managing-api-keys.md).  A leak of the config file then
    # yields only a one-way digest, not a usable admin credential.
    #
    # The legacy raw ``admin_api_key`` above still works for back-compat (it is
    # hashed at load time, exactly like the legacy singular ``api_key``), but is
    # DEPRECATED because it stores the secret in plaintext at rest.  When both
    # are set, ``admin_api_key_sha256`` wins and the raw field is ignored
    # (surfaced as a startup warning in create_asgi_app).
    #
    # Set via YAML or the env var
    # ``AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_ADMIN_API_KEY_SHA256``.  Empty
    # string normalises to None (mirrors admin_api_key).
    admin_api_key_sha256: str | None = None

    @field_validator("admin_api_key_sha256", mode="before")
    @classmethod
    def _normalize_admin_api_key_sha256(cls, v: object) -> str | None:
        """Normalize empty string to None (mirrors _normalize_admin_api_key)."""
        return None if v == "" else v  # type: ignore[return-value]

    @field_validator("admin_api_key_sha256", mode="after")
    @classmethod
    def _validate_admin_api_key_sha256(cls, v: str | None) -> str | None:
        """Fail-closed: require a 64-char lowercase SHA-256 hex digest (or None).

        Mirrors ``_validate_api_keys``' digest check so a misconfigured admin
        digest fails loudly at startup rather than silently rejecting every
        admin request at runtime.  An UPPERCASE digest is normalized to
        lowercase so it matches ``hashlib.sha256(...).hexdigest()``.
        """
        if v is None:
            return None
        digest_lower = v.strip().lower()
        if len(digest_lower) != 64 or not all(
            c in "0123456789abcdef" for c in digest_lower
        ):
            raise ValueError(
                f"admin_api_key_sha256 must be a 64-character SHA-256 hex digest, "
                f"got {v!r}. Derive it with: python3 -c "
                f'"import hashlib,sys;print(hashlib.sha256(sys.argv[1].encode())'
                f'.hexdigest())" "<token>" (see docs/managing-api-keys.md).'
            )
        return digest_lower

    def resolve_admin_api_key_digest(self) -> str | None:
        """Return the admin key's sha256-hex digest, or None if not configured.

        Precedence:
        - ``admin_api_key_sha256`` (digest stored at rest, RECOMMENDED) is used
          verbatim (already validated/lowercased).
        - the legacy raw ``admin_api_key`` (DEPRECATED, plaintext at rest) is
          hashed here over its UTF-8 bytes so the derived digest matches the
          bearer token sent in the Authorization header.
        - ``None`` when neither is set (admin API disabled in static mode).

        Pure function (no logging/side effects) so it is safe to call from
        config, request handlers, and status endpoints.  The one-time
        deprecation/precedence warnings are emitted by create_asgi_app().
        """
        if self.admin_api_key_sha256 is not None:
            return self.admin_api_key_sha256
        if self.admin_api_key is not None:
            return hashlib.sha256(self.admin_api_key.encode()).hexdigest()
        return None

    # -------------------------------------------------------------------------
    # Entra admin role (entra mode only — gates /admin/* map-mutation endpoints)
    # -------------------------------------------------------------------------
    # entra_admin_role is the Entra App Role name whose presence in a token's
    # `roles` claim grants access to /admin/* endpoints.  The role is created
    # in the App Registration (approles-patch.json).
    #
    # Empty string ("") means the admin API is DISABLED in entra mode (callers
    # receive 503).  The default "IdentityAdmin" matches the App Registration
    # role defined for the pilot.  Override via YAML or env var to rename.
    #
    # NOTE: the check ONLY reads the `roles` claim — NEVER `groups`.  A value
    # in the `groups` claim must NOT grant admin access (TB-09 / design §6).
    entra_admin_role: str = "IdentityAdmin"

    @field_validator("entra_admin_role", mode="before")
    @classmethod
    def _normalize_entra_admin_role(cls, v: object) -> str:
        """Normalize None → '' so that entra_admin_role: null disables the admin API."""
        if v is None:
            return ""
        return str(v)

    # M2 service role names
    #
    # service_data_role: the Entra App Role name whose presence in an app token's
    # ``roles`` claim grants the standard Contributor-level data access.  This
    # mirrors what a delegated user gets via entra_identities, but for service
    # principals.  Empty string ('') disables the service data path entirely.
    #
    # reader_role: the Entra App Role name granting read-only access.  Empty string
    # disables read-only app-token gating.  Default 'Reader' matches the App
    # Registration role defined for the M2 service path.
    #
    # Both fields normalize None → '' (same pattern as entra_admin_role).
    service_data_role: str = "Contributor"
    reader_role: str = "Reader"

    @field_validator("service_data_role", "reader_role", mode="before")
    @classmethod
    def _normalize_service_role_fields(cls, v: object) -> str:
        """Normalize None → '' so that null in config disables the respective role."""
        if v is None:
            return ""
        return str(v)

    # -------------------------------------------------------------------------
    # Durable identity-map store paths
    # -------------------------------------------------------------------------
    # These paths control where the two JSON identity-map files live. Both are
    # env/YAML overridable to allow non-default layouts in development,
    # custom deployments, or containers -- e.g. amplifier-online.yaml sets
    # entra_identities_store_path explicitly to the mounted Azure Files
    # volume (/data/identity/entra-identities.json).
    #
    # The DEFAULT (see _default_identity_store_path()) is a host-writable
    # per-user path, not /data/... -- see that helper's docstring for why.
    #
    # api_keys_store_path:          SHA-256 digest → contributor map (static mode)
    # entra_identities_store_path:  OID → contributor map (entra mode)
    api_keys_store_path: str = _default_identity_store_path("api-keys.json")
    entra_identities_store_path: str = _default_identity_store_path(
        "entra-identities.json"
    )

    # -------------------------------------------------------------------------
    # Neo4j
    # -------------------------------------------------------------------------
    neo4j_url: str = "neo4j://neo4j:7687"
    neo4j_user: str = "neo4j"
    neo4j_password: str = "password"
    neo4j_browser_url: str = "http://localhost:7474"

    # Structured two-client config (doc 11). OPTIONAL for backward-compat: when
    # absent, BOTH clients fall back to the legacy flat neo4j_* fields above.
    # The real amplifier-online.yaml MUST set this explicitly (see
    # neo4j_require_explicit_clients + the startup guard).
    neo4j: Neo4jConfig | None = None

    # Deployed-profile signal (gap #12). When True, the startup guard REFUSES to
    # boot on the legacy fallback (i.e. neo4j is None) -- the deployed system must
    # declare admin + cypher_query explicitly, even pointing at the same instance.
    # Default False so existing deployments / server-config.yaml keep booting on
    # the legacy fallback during the transition.
    # Env: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J_REQUIRE_EXPLICIT_CLIENTS=true
    neo4j_require_explicit_clients: bool = False

    def resolve_neo4j_admin(self) -> Neo4jClientConfig:
        """Admin (read/write) client config. Structured block wins; else legacy flat."""
        if self.neo4j is not None:
            return self.neo4j.admin
        return Neo4jClientConfig(
            url=self.neo4j_url,
            username=self.neo4j_user,
            password=self.neo4j_password,
            access_mode="WRITE",
        )

    def resolve_neo4j_query(self) -> Neo4jClientConfig:
        """Read-intent client config. Structured block wins; else legacy flat + READ."""
        if self.neo4j is not None:
            return self.neo4j.cypher_query
        return Neo4jClientConfig(
            url=self.neo4j_url,
            username=self.neo4j_user,
            password=self.neo4j_password,
            access_mode="READ",
        )

    # Upper bound on concurrent bolt connections for a driver shared across many
    # logical callers (the lifespan admin driver, the lifespan query driver, the
    # registry's shared per-session driver). Well under the server's default
    # bolt thread-pool size so a driver leak can no longer starve it. The neo4j
    # driver's own default is 100; 50 is a deliberate reduction, since every
    # session now shares one pool instead of holding a private one.
    #
    # No companion max_connection_lifetime knob: the driver already recycles
    # pooled connections at 3600 s by default, so a setting whose default equals
    # the library default would change nothing.
    neo4j_max_connection_pool_size: int = 50

    @field_validator("neo4j_max_connection_pool_size")
    @classmethod
    def _validate_neo4j_max_connection_pool_size(cls, v: int) -> int:
        """Fail loud on a non-positive pool size."""
        if v <= 0:
            raise ValueError(f"neo4j_max_connection_pool_size must be > 0, got {v}")
        return v

    # -------------------------------------------------------------------------
    # Storage paths
    # -------------------------------------------------------------------------
    blob_path: str = "/data/blobs"
    queues_path: str = "/data/queues"

    # Seconds advertised in the Retry-After header (and body) of a 409 when a
    # delete is refused because the graph still has undrained queue records.
    # The condition is transient -- the drain clears it -- so the caller is told
    # how long to wait before retrying. A small poll interval; configurable.
    delete_retry_after_seconds: int = 2

    # -------------------------------------------------------------------------
    # Durable ingest queue
    # -------------------------------------------------------------------------
    # Conservative working defaults pending tuning (design Open Question 4).
    write_concurrency: int = 8  # global cap on concurrent Neo4j-write flushes
    max_delivery_attempts: int = 5  # flush retries for one batch before dead-letter
    # Sub-transaction chunk bounds for _flush_body (issue #278).
    # A chunk closes when EITHER bound trips first: cardinality or payload size.
    neo4j_flush_chunk_rows: int = (
        100  # max rows per sub-transaction (cardinality bound)
    )
    neo4j_flush_chunk_bytes: int = (
        4_194_304  # max serialized bytes per sub-tx (4 MiB payload bound)
    )
    neo4j_lock_timeout: float = (
        30.0  # per-transaction server-side timeout in seconds (Layer B)
    )
    # A conservative default matching max_transaction_retry_time=30s.  Prevents
    # a blocked flush from parking indefinitely when db.lock.acquisition.timeout=0
    # (Neo4j default) holds all write_semaphore permits and stalls the pipeline.
    # Set to 0 to disable (no per-transaction timeout).

    # Crash-recovery respawn ceiling (incident: a 38 GB / 583-file durable
    # spool made cold start respawn 94/94 drainers before the server could
    # accept a single request; startup took ~4 minutes and RSS peaked at
    # 43.9 GB, tripping the kernel OOM killer -- which systemd then restarted,
    # repeating the same unbounded respawn and never letting the backlog
    # shrink). This mirrors write_concurrency's role as a hard ceiling on a
    # startup-time resource cost, but bounds the RESPAWN LOOP in
    # lifespan() (main.py) rather than write-flush concurrency: at most this
    # many sessions from the recovered backlog get a drainer respawned on
    # THIS boot; the remainder are DEFERRED -- left completely untouched on
    # disk (still durable, still recoverable on a later boot, or instantly
    # via get_or_create() the moment a new event for that session arrives
    # through POST /events). A deferred backlog is never silent: lifespan()
    # logs a WARNING naming the exact respawned/deferred counts and this
    # setting, and /status's spool block (pending_sessions, spool_bytes_total)
    # makes the backlog observable continuously, not just at boot.
    #
    # None (the default) preserves TODAY'S BEHAVIOUR EXACTLY: unbounded,
    # every recovered session is respawned on this boot, matching every
    # existing deployment -- this PR is a no-op unless an operator opts in
    # by setting a finite ceiling.
    crash_recovery_respawn_limit: int | None = None

    @field_validator("crash_recovery_respawn_limit")
    @classmethod
    def _validate_crash_recovery_respawn_limit(cls, v: int | None) -> int | None:
        """Fail loud on a negative ceiling; None (unbounded) and 0 are valid."""
        if v is not None and v < 0:
            raise ValueError(
                "crash_recovery_respawn_limit must be a non-negative integer "
                f"or null (unbounded), got {v}"
            )
        return v

    # Crash-recovery deferred-backlog SWEEP interval (seconds). Only relevant
    # when crash_recovery_respawn_limit is FINITE. Without this, a finite cap
    # would drain the head of the backlog on boot and leave the deferred tail
    # untouched until either a restart or a NEW event for that exact session
    # arrives -- so a backlog of already-COMPLETED sessions (the incident's
    # shape) would never drain at all, and a cap of 0 would strand EVERYTHING
    # permanently. This sweep periodically re-runs recover() and tops the
    # drainer pool back up to the ceiling: because respawn is idempotent
    # (get_or_create) and recover() drops sessions the moment they finish, the
    # number of live recovered drainers stays <= the ceiling while the deferred
    # tail advances in deterministic sorted order as head sessions drain.
    #
    # Default 300s applies ONLY when a finite ceiling is set; with the default
    # crash_recovery_respawn_limit=None (unbounded) there is no deferred tail
    # and NO sweep task is ever started -- so every existing deployment is
    # completely unaffected. Set to 0 to DISABLE the sweep even under a finite
    # ceiling (the deferred tail then drains only on restart or a new event --
    # an explicit, documented choice, not a silent surprise).
    crash_recovery_sweep_interval_seconds: int = 300

    @field_validator("crash_recovery_sweep_interval_seconds")
    @classmethod
    def _validate_crash_recovery_sweep_interval(cls, v: int) -> int:
        """Fail loud on a negative interval; 0 (disabled) and positive are valid."""
        if v < 0:
            raise ValueError(
                "crash_recovery_sweep_interval_seconds must be a non-negative "
                f"integer (0 disables the sweep), got {v}"
            )
        return v

    # How often the background loop (_spool_stats_refresher in main.py) walks
    # the queue directory to refresh the snapshot QueueManager.spool_stats()
    # serves to /status. Exists because that scan is NOT cheap enough to run
    # on the request path: incident 2026-09-09 -- /status called the
    # equivalent of today's refresh_spool_stats() inline, per request, and on
    # a ~5000-file spool on Azure Files SMB that meant a stat() round trip
    # per file (plus an open+read+close of every session's .offset), taking
    # minutes while /version on the same server returned in under a second.
    # Moving the scan to a periodic background refresh makes /status's read
    # O(1) regardless of spool size; this setting controls how stale that
    # snapshot is allowed to get between refreshes (surfaced honestly via
    # /status's spool.as_of_seconds, never presented as though it were live).
    spool_stats_refresh_interval_seconds: float = 60.0

    @field_validator("spool_stats_refresh_interval_seconds")
    @classmethod
    def _validate_spool_stats_refresh_interval(cls, v: float) -> float:
        """Fail loud on a non-positive interval; there is no "disabled" value."""
        if v <= 0:
            raise ValueError(
                "spool_stats_refresh_interval_seconds must be a positive "
                f"number of seconds, got {v}"
            )
        return v

    # -------------------------------------------------------------------------
    # Logging
    # -------------------------------------------------------------------------
    log_level: str = "INFO"
    log_path: str = "/data/logs/server.jsonl"

    # -------------------------------------------------------------------------
    # Session lifecycle timeouts
    # -------------------------------------------------------------------------
    status_inactive_timeout: float = 1800.0  # 30 min  — /status visibility
    stale_session_timeout: float = 432000.0  # 5 days  — worker reap

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # Priority: programmatic > env vars > YAML file > defaults
        return (
            init_settings,
            env_settings,
            YamlConfigSettingsSource(settings_cls),
            file_secret_settings,
        )


@lru_cache
def get_settings() -> Settings:
    """Return a cached :class:`Settings` instance."""
    return Settings()
