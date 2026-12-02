from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from app.governance import GovernanceContract


@dataclass(frozen=True)
class WorkspaceDefinition:
    key: str
    name: str
    teamspace_name: str
    aliases: tuple[str, ...]
    contract: GovernanceContract
    authoritative: bool = False
    deprecated: bool = False
    teamspace_key: str = ""

    def descriptor(self) -> dict[str, Any]:
        return {
            "workspace_key": self.key,
            "workspace_name": self.name,
            "workspace_id": self.contract.workspace_id,
            "teamspace_key": self.teamspace_key,
            "teamspace_name": self.teamspace_name,
            "teamspace_id": self.contract.teamspace_id,
            "authoritative": self.authoritative,
            "deprecated": self.deprecated,
            **self.contract.receipt(),
        }


SANITY_MANAGEMENT = WorkspaceDefinition(
    key="sanity-management",
    name="Sanity Management",
    teamspace_name="Sanity-Cloud-InScene",
    teamspace_key="sanity-cloud-inscene",
    aliases=(
        "sanity-management",
        "sanity management",
        "management",
        "sm",
        "fe8b13aa-3ad2-811e-8292-0003b78a02f9",
    ),
    contract=GovernanceContract(
        version="sanitycloud-governance-v2-sanity-management",
        workspace_id="fe8b13aa-3ad2-811e-8292-0003b78a02f9",
        teamspace_id="3acb13aa-3ad2-8176-9ff3-004220d4868f",
        authority_page_id="3acb13aa-3ad2-816c-b6ec-d4930a87e12e",
        documented_output_parent_page_id="3acb13aa-3ad2-8161-b851-f9bb30c31ecc",
        procedural_feedback_parent_page_id="3acb13aa-3ad2-813f-81c9-c659c579c093",
    ).validated(),
    authoritative=False,
)

SANITY_MONKEY = WorkspaceDefinition(
    key="sanity-monkey",
    name="Sanity Monkey",
    teamspace_name="Sanity-Monk",
    teamspace_key="sanity-monk",
    aliases=(
        "sanity-monkey",
        "sanity monkey",
        "monkey",
        "d6b4f527-e627-8130-9f4b-0003742d8be6",
    ),
    contract=GovernanceContract(
        version="sanitycloud-governance-v3-sanity-monkey",
        workspace_id="d6b4f527-e627-8130-9f4b-0003742d8be6",
        teamspace_id="3d14f527-e627-8141-ad57-0042fe5872c1",
        authority_page_id="9444f527-e627-82aa-a146-81b63c534c18",
        documented_output_parent_page_id="9444f527-e627-82aa-a146-81b63c534c18",
        procedural_feedback_parent_page_id="9444f527-e627-82aa-a146-81b63c534c18",
    ).validated(),
    authoritative=True,
)


SANITYCLOUD_HQ = WorkspaceDefinition(
    key="sanitycloud-hq",
    name="SanityCloud-HQ (Deprecated)",
    teamspace_name="Sanity-Cloud-InScene-Deprecated",
    teamspace_key="sanity-cloud-inscene-deprecated",
    aliases=(
        "sanitycloud-hq",
        "legacy-sanitycloud-hq",
        "deprecated-sanitycloud-hq",
        "034bf4af-15b3-81a9-a6ce-000330e15c65",
    ),
    contract=GovernanceContract(
        version="sanitycloud-governance-v1-deprecated",
        workspace_id="034bf4af-15b3-81a9-a6ce-000330e15c65",
        teamspace_id="3aabf4af-15b3-810f-a1e8-004254c8eb80",
        authority_page_id="3a8bf4af-15b3-811e-aca0-d011efea6b50",
        documented_output_parent_page_id="1f2e3064-f1f9-424d-9892-ca82f88238d7",
        procedural_feedback_parent_page_id="3a8bf4af-15b3-81f1-a9bf-ebf67111b1ab",
    ).validated(),
    deprecated=True,
)

# StCloud is the workspace identity; SternCounty is a separate default teamspace.
# The combined legacy selector remains an alias only during migration.
# The route fails closed until its three owner-adopted governance roots are configured.
STCLOUD_WORKSPACE_KEY = "stcloud"
STCLOUD_LEGACY_WORKSPACE_KEY = "stcloud-sterncounty"
STCLOUD_STERNCOUNTY_KEY = STCLOUD_WORKSPACE_KEY  # compatibility constant; canonical value is workspace-only
STCLOUD_STERNCOUNTY_TEAMSPACE_KEY = "sterncounty"
STCLOUD_STERNCOUNTY_WORKSPACE_ID = "bfbe8db4-6926-81f1-838f-0003e37dae19"
STCLOUD_STERNCOUNTY_TEAMSPACE_ID = "427e8db4-6926-8161-8562-0042633e6187"
_STERNCOUNTY_SELECTORS = frozenset(
    {
        STCLOUD_WORKSPACE_KEY,
        STCLOUD_LEGACY_WORKSPACE_KEY,
        STCLOUD_STERNCOUNTY_WORKSPACE_ID,
    }
)
_STERNCOUNTY_GOVERNANCE_ENV = (
    "SANITYCLOUD_STERNCOUNTY_CONTRACT_VERSION",
    "SANITYCLOUD_STERNCOUNTY_AUTHORITY_PAGE_ID",
    "SANITYCLOUD_STERNCOUNTY_OUTPUT_PARENT_PAGE_ID",
    "SANITYCLOUD_STERNCOUNTY_FEEDBACK_PARENT_PAGE_ID",
)


def _stcloud_sterncounty_definition() -> WorkspaceDefinition:
    """Fail closed until owner-adopted StCloud governance destinations exist."""
    values = {name: os.getenv(name, "").strip() for name in _STERNCOUNTY_GOVERNANCE_ENV}
    missing = [name for name, value in values.items() if not value]
    if missing:
        raise ValueError(
            "StCloud/SternCounty requires explicitly approved governance bindings: "
            + ", ".join(missing)
        )
    return WorkspaceDefinition(
        key=STCLOUD_WORKSPACE_KEY,
        name="StCloud",
        teamspace_name="SternCounty",
        teamspace_key=STCLOUD_STERNCOUNTY_TEAMSPACE_KEY,
        aliases=(STCLOUD_LEGACY_WORKSPACE_KEY, STCLOUD_WORKSPACE_KEY),
        contract=GovernanceContract(
            version=values["SANITYCLOUD_STERNCOUNTY_CONTRACT_VERSION"],
            workspace_id=STCLOUD_STERNCOUNTY_WORKSPACE_ID,
            teamspace_id=STCLOUD_STERNCOUNTY_TEAMSPACE_ID,
            authority_page_id=values["SANITYCLOUD_STERNCOUNTY_AUTHORITY_PAGE_ID"],
            documented_output_parent_page_id=values[
                "SANITYCLOUD_STERNCOUNTY_OUTPUT_PARENT_PAGE_ID"
            ],
            procedural_feedback_parent_page_id=values[
                "SANITYCLOUD_STERNCOUNTY_FEEDBACK_PARENT_PAGE_ID"
            ],
        ).validated(),
        authoritative=True,
    )


KNOWN_WORKSPACES = (SANITY_MANAGEMENT, SANITY_MONKEY, SANITYCLOUD_HQ)
DEFAULT_WORKSPACES = (SANITY_MONKEY,)


def _normalize(value: Any) -> str:
    return " ".join(str(value or "").strip().casefold().replace("_", "-").split())


def resolve_workspace_definition(selector: Any) -> WorkspaceDefinition:
    normalized = _normalize(selector)
    if not normalized:
        raise ValueError("A workspace selector is required")
    if normalized in {_normalize(value) for value in _STERNCOUNTY_SELECTORS}:
        return _stcloud_sterncounty_definition()
    matches = [
        item
        for item in KNOWN_WORKSPACES
        if normalized
        in {
            _normalize(item.key),
            _normalize(item.name),
            _normalize(item.contract.workspace_id),
            *(_normalize(alias) for alias in item.aliases),
        }
    ]
    if not matches:
        raise ValueError(f"Unknown Notion workspace selector: {selector}")
    if len(matches) > 1:
        raise ValueError(f"Ambiguous Notion workspace selector: {selector}")
    return matches[0]


def resolve_teamspace_selector(
    workspace_selector: Any,
    selector: Any = None,
) -> str:
    """Resolve a teamspace only inside an already selected workspace.

    Teamspace names and IDs are never accepted by resolve_workspace_definition.
    This prevents an organizational destination from being mistaken for an
    authentication/account boundary.
    """
    workspace = (
        workspace_selector
        if isinstance(workspace_selector, WorkspaceDefinition)
        else resolve_workspace_definition(workspace_selector)
    )
    normalized = _normalize(selector)
    if not normalized:
        return workspace.teamspace_key
    accepted = {
        _normalize(workspace.teamspace_key),
        _normalize(workspace.teamspace_name),
        _normalize(workspace.contract.teamspace_id),
    }
    if normalized in accepted:
        return workspace.teamspace_key
    raise ValueError(
        f"Unknown teamspace selector for workspace {workspace.key!r}: {selector}"
    )


def configured_workspace_definitions() -> tuple[WorkspaceDefinition, ...]:
    raw = os.getenv("SANITYCLOUD_ENABLED_WORKSPACES", "").strip()
    if not raw:
        return DEFAULT_WORKSPACES
    selected: list[WorkspaceDefinition] = []
    for token in raw.split(","):
        item = resolve_workspace_definition(token)
        if item not in selected:
            selected.append(item)
    if not selected:
        raise ValueError("SANITYCLOUD_ENABLED_WORKSPACES did not select any workspaces")
    return tuple(selected)


def default_workspace_definition() -> WorkspaceDefinition:
    selector = os.getenv("SANITYCLOUD_DEFAULT_WORKSPACE", SANITY_MONKEY.key)
    selected = resolve_workspace_definition(selector)
    if selected.deprecated:
        raise ValueError(
            f"Deprecated workspace {selected.key!r} cannot be the default workspace"
        )
    enabled = configured_workspace_definitions()
    if selected not in enabled:
        raise ValueError(
            f"Default workspace {selected.key!r} is not in SANITYCLOUD_ENABLED_WORKSPACES"
        )
    return selected


def expand_accounts_for_workspaces(
    accounts: Iterable[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Create one credential-safe routing record per user/workspace membership.

    The browser credential and active-user selector are reused, but each record gets
    its own workspace, teamspace, and governance contract. This is the identity used
    for chat binding. Durable pages remain workspace/teamspace scoped.
    """
    expanded: list[dict[str, Any]] = []
    for workspace in configured_workspace_definitions():
        workspace_accounts: list[dict[str, Any]] = []
        for source in accounts:
            account = dict(source)
            raw_workspace_keys = account.get("workspace_keys")
            has_workspace_scope_declaration = "workspace_keys" in account
            # An explicit empty scope list means no workspace authorization.
            # Never reinterpret it as legacy/default access to another workspace.
            if has_workspace_scope_declaration:
                selectors = (
                    [item.strip() for item in raw_workspace_keys.split(",") if item.strip()]
                    if isinstance(raw_workspace_keys, str)
                    else list(raw_workspace_keys or [])
                )
                if not selectors:
                    continue
                allowed_workspace_keys = {
                    resolve_workspace_definition(selector).key for selector in selectors
                }
                if workspace.key not in allowed_workspace_keys:
                    continue
            else:
                # Legacy accounts without a scope declaration may remain bound
                # to the workspace already recorded on their own credential.
                # An unscoped account with no resolvable workspace is retained
                # only for the single legacy Sanity Monkey default, never for
                # StCloud or a newly enabled secondary workspace.
                source_workspace_id = str(account.get("space_id") or "").strip()
                try:
                    source_workspace_key = (
                        resolve_workspace_definition(source_workspace_id).key
                        if source_workspace_id
                        else ""
                    )
                except ValueError:
                    source_workspace_key = ""
                if source_workspace_key:
                    if workspace.key != source_workspace_key:
                        continue
                elif (
                    workspace.key != default_workspace_definition().key
                    or workspace.key == STCLOUD_STERNCOUNTY_KEY
                ):
                    continue
            base_profile = str(account.get("base_profile_name") or account.get("profile_name") or "").strip()
            user_id = str(account.get("user_id") or "").strip()
            account.update(
                {
                    "base_profile_name": base_profile,
                    "credential_profile_name": base_profile,
                    "routing_profile_name": f"{workspace.key}:{base_profile}",
                    "chat_scope_key": f"{workspace.contract.workspace_id}:{user_id}",
                    "page_scope_key": (
                        f"{workspace.contract.workspace_id}:"
                        f"{workspace.contract.teamspace_id}"
                    ),
                    "workspace_key": workspace.key,
                    "workspace_name": workspace.name,
                    "teamspace_key": workspace.teamspace_key,
                    "teamspace_name": workspace.teamspace_name,
                    "space_id": workspace.contract.workspace_id,
                    # A workspace_keys declaration authorizes routing intent,
                    # but is not an authenticated proof of provider membership.
                    "workspace_membership_verified": False,
                    "workspace_membership_declared": has_workspace_scope_declaration,
                }
            )
            workspace_accounts.append(account)
        expanded.extend(workspace.contract.bind_accounts(workspace_accounts))
    return expanded


def workspace_descriptors() -> list[dict[str, Any]]:
    return [item.descriptor() for item in configured_workspace_definitions()]
