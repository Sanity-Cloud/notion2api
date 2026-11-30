# StCloud / SternCounty workspace registration

Status: **source recognition tested, not enabled or deployed** (2026-11-29).

## Exact, independently corroborated destination

- Workspace selector: `stcloud-sterncounty` (also `sterncounty`, `stcloud`)
- Workspace ID: `bfbe8db4-6926-81f1-838f-0003e37dae19`
- Teamspace ID: `427e8db4-6926-8161-8562-0042633e6187`
- Teamspace landing page (not an adopted governance root): `934e8db4-6926-82e5-b457-8137c5f1e992`

Evidence: Owner-uploaded `notion.har` had a first-party `recordMap.team` membership record and matching workspace ID. The `NotionCloud Stern` official API credential independently returned the same workspace ID and could read the exact teamspace landing page. In a separate read-only preflight, each of three existing browser-session profiles in the current local Notion2API account source returned the workspace under its own account context through Notion's `getSpaces` endpoint. All three user IDs were listed in the captured SternCounty teamspace membership. Session contents, cookies and token values were not added to this branch.

## Fail-closed activation requirements

The code recognizes the new workspace ID and teamspace ID only when explicitly configured. The following environment values are **mandatory and must come from adopted Notion decisions**, not from the landing page by assumption:

- `SANITYCLOUD_STERNCOUNTY_CONTRACT_VERSION`
- `SANITYCLOUD_STERNCOUNTY_AUTHORITY_PAGE_ID`
- `SANITYCLOUD_STERNCOUNTY_OUTPUT_PARENT_PAGE_ID`
- `SANITYCLOUD_STERNCOUNTY_FEEDBACK_PARENT_PAGE_ID`

Once these are adopted and verified in the target workspace, a reviewed service-specific deployment can set `SANITYCLOUD_ENABLED_WORKSPACES=sanity-monkey,stcloud-sterncounty`. Preserve `SANITYCLOUD_DEFAULT_WORKSPACE=sanity-monkey` until explicit primary-destination cutover acceptance.

**Do not copy or re-import HAR session cookies.** Reuse an existing locally managed Notion2API browser profile only after verifying its still-current provider-native account identity, workspace and teamspace membership. Scope that exact account by setting `workspace_keys` explicitly to its approved destinations. Unscoped existing accounts will not be projected into SternCounty by this patch. Do not move unrelated provider profiles or Notion credentials across account identities.

Acceptance after controlled activation: one correctly bound SternCounty account in `list_accounts`, provider-native harmless account-scoped read, a fresh `mode=ask` email prompt with immutable request ID and matching account/workspace receipt, no loss of any Sanity Monkey accounts and rollback-tested service release. An HTTP 200 alone or a selected workspace name is not native response acceptance.

This document describes a **staged feature**, not an enabled runtime route. The source branch must be reconciled with other in-flight Notion2API work before merge or deployment.

## Bounded read-only recovery (owner-authorized 2026-11-29)

The first source release registered the exact StCloud/SternCounty IDs and ran successfully with the four original Sanity Monkey accounts plus two explicitly scoped StCloud accounts. A native workspace switch then returned HTTP 409: the integration-created authority page is not accessible through either Notion2API browser profile, although public Notion API readback succeeds. Both scoped browser profiles can access the original teamspace home `934e8db4-6926-82e5-b457-8137c5f1e992`. The original teamspace home rejected public API page creation with a provider 400 teamspace-sync error. A separate native child-page creation attempt returned an upstream error without a page ID; do not repeat that unknown-outcome request.

Per the owner's bounded deployment directive and the existing Notion task receipt `N2API-STERNCOUNTY-READONLY-RECOVERY-013`, the original teamspace home may serve **only as an explicitly adopted temporary read-only chat authority**. It is not an adopted durable output or feedback root. The distinct integration-created output/feedback pages remain recorded but are not independently accepted for browser-based writes.

The SternCounty branch enforces an HTTP 403 rejection for any chat request whose actual bound client is `stcloud-sterncounty` unless `notion_mode=ask` and `notion_task` is absent. This is enforced at transcript preparation, not merely in an advisory prompt. Normal Sanity Monkey modes are unaffected. Other direct Notion mutation interfaces are not included in this read-only chat acceptance and must not be used for SternCounty until independently tested. Any future write enablement requires a separately reviewed source release, authenticated destination permissions and a new acceptance receipt.

**Acceptance:** preserve all four Sanity Monkey profiles, verify the exact two StCloud profiles, switch to SternCounty, confirm at least one provider-native read-only Ask completion with matching request/response/account/workspace, reject an unsafe mode, and restore Sanity Monkey selection. Never equate public API integration visibility with browser-session page visibility.
