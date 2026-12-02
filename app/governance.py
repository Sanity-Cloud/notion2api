from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any, Iterable, Mapping


DEFAULT_CONTRACT_VERSION = "sanitycloud-governance-v3-sanity-monkey"
DEFAULT_WORKSPACE_ID = "d6b4f527-e627-8130-9f4b-0003742d8be6"
DEFAULT_TEAMSPACE_ID = "3d14f527-e627-8141-ad57-0042fe5872c1"
DEFAULT_AUTHORITY_PAGE_ID = "9444f527-e627-82aa-a146-81b63c534c18"
DEFAULT_OUTPUT_PARENT_PAGE_ID = "9444f527-e627-82aa-a146-81b63c534c18"
DEFAULT_FEEDBACK_PARENT_PAGE_ID = "9444f527-e627-82aa-a146-81b63c534c18"


def _clean(value: Any) -> str:
    return str(value or "").strip()


def _normalized_notion_id(value: Any) -> str:
    return _clean(value).replace("-", "").lower()


@dataclass(frozen=True)
class GovernanceContract:
    """Canonical governance and knowledge-routing contract for every provider route."""

    version: str
    workspace_id: str
    teamspace_id: str
    authority_page_id: str
    documented_output_parent_page_id: str
    procedural_feedback_parent_page_id: str

    @classmethod
    def from_env(cls) -> "GovernanceContract":
        return cls(
            version=_clean(os.getenv("SANITYCLOUD_GOVERNANCE_CONTRACT_VERSION"))
            or DEFAULT_CONTRACT_VERSION,
            workspace_id=_clean(os.getenv("SANITYCLOUD_NOTION_WORKSPACE_ID"))
            or DEFAULT_WORKSPACE_ID,
            teamspace_id=_clean(os.getenv("SANITYCLOUD_NOTION_TEAMSPACE_ID"))
            or DEFAULT_TEAMSPACE_ID,
            authority_page_id=_clean(
                os.getenv("SANITYCLOUD_GOVERNANCE_AUTHORITY_PAGE_ID")
            )
            or DEFAULT_AUTHORITY_PAGE_ID,
            documented_output_parent_page_id=_clean(
                os.getenv("SANITYCLOUD_DOCUMENTED_OUTPUT_PARENT_PAGE_ID")
            )
            or DEFAULT_OUTPUT_PARENT_PAGE_ID,
            procedural_feedback_parent_page_id=_clean(
                os.getenv("SANITYCLOUD_PROCEDURAL_FEEDBACK_PARENT_PAGE_ID")
            )
            or DEFAULT_FEEDBACK_PARENT_PAGE_ID,
        ).validated()

    def validated(self) -> "GovernanceContract":
        fields = {
            "version": self.version,
            "workspace_id": self.workspace_id,
            "teamspace_id": self.teamspace_id,
            "authority_page_id": self.authority_page_id,
            "documented_output_parent_page_id": self.documented_output_parent_page_id,
            "procedural_feedback_parent_page_id": self.procedural_feedback_parent_page_id,
        }
        missing = [name for name, value in fields.items() if not _clean(value)]
        if missing:
            raise ValueError(
                "SanityCloud governance contract is incomplete: " + ", ".join(missing)
            )
        return self

    def receipt(self) -> dict[str, Any]:
        return {
            "contract_version": self.version,
            "workspace_id": self.workspace_id,
            "teamspace_id": self.teamspace_id,
            "authority_page_id": self.authority_page_id,
            "documented_output_parent_page_id": self.documented_output_parent_page_id,
            "procedural_feedback_parent_page_id": self.procedural_feedback_parent_page_id,
            "aligned": True,
        }

    def operating_instruction(self) -> str:
        return (
            f"Notion2API governance contract {self.version}: authenticate and bind accounts "
            f"to workspace {self.workspace_id}. Teamspace {self.teamspace_id} is the default "
            "organizational destination within that workspace, not an authentication or "
            "account-selection boundary. Treat page "
            f"{self.authority_page_id} as the governance authority and source of truth. "
            "Workspace-wide discovery may search every page the "
            "authenticated account is authorized to access, regardless of teamspace. New "
            "durable outputs default beneath "
            f"{self.documented_output_parent_page_id}; procedural feedback, contradictions, "
            "exceptions, and lessons learned default beneath "
            f"{self.procedural_feedback_parent_page_id}. Explicit workspace overrides must "
            "resolve a separate authorized workspace membership. Explicit teamspace or "
            "parent-page overrides must remain within the selected workspace and pass "
            "provider-native access checks. Changing teamspace must never switch workspace. "
            "Do not silently substitute another workspace, teamspace, authority page, output "
            "root, or feedback root. Preserve source lineage and distinguish verified "
            "evidence, hypotheses, drafts, and adopted decisions."
        )

    def bind_accounts(
        self, accounts: Iterable[Mapping[str, Any]]
    ) -> list[dict[str, Any]]:
        bound: list[dict[str, Any]] = []
        for index, source in enumerate(accounts):
            account = dict(source)
            actual_space = _clean(account.get("space_id"))
            if _normalized_notion_id(actual_space) != _normalized_notion_id(
                self.workspace_id
            ):
                raise ValueError(
                    "Notion account workspace does not match the SanityCloud governance "
                    f"contract (account {index}: {actual_space or '<missing>'}; expected "
                    f"{self.workspace_id})."
                )

            configured_teamspace = _clean(account.get("governance_teamspace_id"))
            if configured_teamspace and _normalized_notion_id(
                configured_teamspace
            ) != _normalized_notion_id(self.teamspace_id):
                raise ValueError(
                    "Notion account governance_teamspace_id conflicts with the canonical "
                    f"teamspace (account {index})."
                )

            configured_context = _clean(account.get("context_page_id"))
            if configured_context and _normalized_notion_id(
                configured_context
            ) != _normalized_notion_id(self.authority_page_id):
                raise ValueError(
                    "Notion account context_page_id conflicts with the canonical governance "
                    f"authority (account {index})."
                )

            configured_output = _clean(account.get("repo_ai_parent_page_id"))
            if configured_output and _normalized_notion_id(
                configured_output
            ) != _normalized_notion_id(self.documented_output_parent_page_id):
                raise ValueError(
                    "Notion account repo_ai_parent_page_id conflicts with the canonical "
                    f"documented-output root (account {index})."
                )

            account.update(
                {
                    "space_id": actual_space,
                    "context_page_id": self.authority_page_id,
                    "repo_ai_parent_page_id": self.documented_output_parent_page_id,
                    "governance_contract_version": self.version,
                    "governance_workspace_id": self.workspace_id,
                    "governance_teamspace_id": self.teamspace_id,
                    "governance_authority_page_id": self.authority_page_id,
                    "documented_output_parent_page_id": self.documented_output_parent_page_id,
                    "procedural_feedback_parent_page_id": self.procedural_feedback_parent_page_id,
                    "governance_operating_instruction": self.operating_instruction(),
                }
            )
            bound.append(account)
        return bound


def governance_receipt_from_client(client: Any) -> dict[str, Any]:
    return {
        "contract_version": _clean(getattr(client, "governance_contract_version", "")),
        "workspace_key": _clean(getattr(client, "workspace_key", "")),
        "workspace_name": _clean(getattr(client, "workspace_name", "")),
        "workspace_id": _clean(getattr(client, "governance_workspace_id", "")),
        "teamspace_key": _clean(getattr(client, "teamspace_key", "")),
        "teamspace_name": _clean(getattr(client, "teamspace_name", "")),
        "teamspace_id": _clean(getattr(client, "governance_teamspace_id", "")),
        "authority_page_id": _clean(
            getattr(client, "governance_authority_page_id", "")
        ),
        "documented_output_parent_page_id": _clean(
            getattr(client, "documented_output_parent_page_id", "")
        ),
        "procedural_feedback_parent_page_id": _clean(
            getattr(client, "procedural_feedback_parent_page_id", "")
        ),
        "aligned": bool(getattr(client, "governance_aligned", False)),
    }


def governance_instruction_from_client(client: Any) -> str:
    instruction = _clean(getattr(client, "governance_operating_instruction", ""))
    return instruction


def resolve_governed_context_page_id(client: Any, requested: str = "") -> str:
    authority = _clean(getattr(client, "governance_authority_page_id", ""))
    fallback = _clean(getattr(client, "context_page_id", ""))
    canonical = authority or fallback
    requested_clean = _clean(requested)
    if (
        requested_clean
        and canonical
        and _normalized_notion_id(requested_clean) != _normalized_notion_id(canonical)
    ):
        raise ValueError(
            "Requested context_page_id conflicts with the canonical SanityCloud governance "
            f"authority page {canonical}."
        )
    return canonical or requested_clean


def combine_governance_instructions(client: Any, requested: str | None) -> str:
    governance = governance_instruction_from_client(client)
    caller = _clean(requested)
    return "\n".join(part for part in (governance, caller) if part)
