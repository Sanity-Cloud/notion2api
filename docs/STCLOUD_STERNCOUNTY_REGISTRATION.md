# StCloud / SternCounty Workspace-First Registration

**Status:** Owner-approved candidate implementation. Production remains unchanged and deployment is held pending the remaining account-membership and release gates.

## Canonical identity

- Canonical workspace key: `stcloud`
- Workspace name: StCloud
- Workspace ID: `bfbe8db4-6926-81f1-838f-0003e37dae19`
- Default teamspace key: `sterncounty`
- Teamspace name: SternCounty
- Teamspace ID: `427e8db4-6926-8161-8562-0042633e6187`
- Legacy workspace selector: `stcloud-sterncounty` (accepted as a migration alias; never emitted for new bindings)
- Teamspace-only selectors are not accepted as workspace selectors.
- Candidate default: `stcloud`; default teamspace: `sterncounty`.
- Candidate enabled workspaces: `sanity-monkey,stcloud`, preserving the existing authorized Sanity Monkey override.

## Canonical governance destinations

- Authority: `429e8db4-6926-81a1-8d29-e0248a2244cd`
- Documented outputs: `429e8db4-6926-814f-80d0-f0525ed621dd`
- Procedural feedback: `429e8db4-6926-8146-8242-c9959bc49ae6`
- Contract version: `stcloud-sterncounty-workspace-first-v1-20261201`

## Provider-record verification

A direct read-only Notion `loadPageChunk` inspection established for all three governance pages:

- Actual page `space_id` is the StCloud workspace ID above.
- Actual page `parent_id` is the SternCounty teamspace ID above.
- Actual `parent_table` is `team`.
- The returned SternCounty team record names the teamspace and reports `is_default=true`.

This is stronger than the old check, which returned the configured account workspace ID rather than the actual page workspace ID.

## Account membership and eligibility

Four configured Notion account profiles were checked against all three governance pages. All four could read all three pages. The teamspace membership record, however, showed only three of the four account user IDs as SternCounty members.

- Eligible StCloud profiles: `sanity-management-account-3`, `sanity-management-math`, `sanity-management-account-4`.
- `sanity-management-personaltouch`: can read the three governance pages but is not present in the SternCounty teamspace membership list.
- The Personal Touch profile has an explicit empty workspace-scope list and is excluded from **all** candidate workspace pools until it becomes an actual SternCounty member. Direct page access is not treated as teamspace membership or as permission to fall back into another workspace.
- Candidate account expansion is verified as five routes total: three StCloud/SternCounty routes and two explicit Sanity Monkey routes (Math and Account 4). The Personal Touch profile is in neither pool.
- Candidate account configuration is a separate file in the local Notion2API secrets directory. It preserves each profile's own credential and grants StCloud routing only to the three verified teamspace members.
- Candidate file ACL is protected and contains only SYSTEM and the current Windows user with FullControl. The original production accounts file remains untouched.

## Candidate implementation

- Canonicalized the workspace key to `stcloud`; retained `stcloud-sterncounty` as a legacy alias.
- Added separate `teamspace_key=sterncounty` fields to workspace/account descriptors and governance receipts.
- Added teamspace resolution scoped to an already selected workspace. Teamspace names and IDs cannot select an authentication workspace.
- Set the candidate global default to StCloud and default destination to SternCounty; explicit authorized workspace overrides remain available.
- Removed the obsolete blanket `sterncounty_read_only` chat guard that returned HTTP 403 for default/research modes and tasks. This does not bypass Notion permissions or the application `MutationPolicy`.
- `NotionOpusAPI.check_page_access` now returns the actual page workspace, parent/teamspace, and authenticated user's teamspace-membership status from Notion's recordMap.
- Workspace/account switching verifies all three governance roots against actual workspace and teamspace IDs and requires actual membership.
- An explicitly empty `workspace_keys` list now means no workspace access. It cannot inherit a legacy default or be silently routed into another enabled workspace.
- Page create, append, upload, and delete-child targets are checked against the selected workspace.
- Direct API mutations remain subject to the separate application `MutationPolicy`; delete-child and personalization capabilities are not granted by the chat-guard change.

## Acceptance evidence

- Candidate backend was tested on loopback port 8121.
- Candidate MCP server was tested on loopback port 8131, pointed at 8121. Both candidate processes were stopped after acceptance testing; production listeners were not affected.
- MCP initialization negotiated protocol `2025-03-26`.
- MCP `tools/list` returned 58 tools.
- MCP `tools/call` for `health` returned HTTP 200 and the candidate StCloud/SternCounty routing summary.
- MCP `tools/call` for `chat_completion` completed a read-only paternity research job; `get_chat_job` returned `completed`.
- The final MCP research response returned the canonical paternity dashboard and October 27, 2026 custody ORDER (ROA #34) with exact Notion URLs. No Notion pages were modified.
- Candidate account-switch checks passed for all three eligible StCloud profiles; the non-member Personal Touch profile was correctly excluded. Account selection was restored to automatic mode.
- The initial post-scope full suite exposed one stale mock in `test_switch_route_pin_auto_and_rollback`. The mock was updated to return actual workspace/teamspace/membership fields; focused account-switch and scope tests passed 12/12.
- Final full regression suite after the empty-scope isolation fix: **946 passed, 6 subtests passed in 212.69 seconds under the production Python 3.10.11 virtual environment**. The same suite also passed under Python 3.13.5 (946 passed in 123.44 seconds). `git diff --check` passed.

## Production state

- Production backend: port 8120, health previously returned HTTP 200.
- Production MCP listener: port 8130, still points to production backend 8120.
- Production release: `20261130-5da5595`.
- Production environment currently uses legacy alias `stcloud-sterncounty` as the default and enables only that workspace.
- Production runner, release directory, environment, account file, and services have not been modified or restarted.
- Candidate environment is `.env.stcloud-candidate`; candidate account file and databases are separate from production.
- The older `X:\\Code\\notion2api` checkout remains untouched because it is 57 commits behind and has pre-existing uncommitted changes.

## Remaining gates

1. Resolve Personal Touch's missing SternCounty teamspace membership through an authorized Notion teamspace invitation or self-join, then re-run its actual membership check. The available Notion connector does not expose a teamspace-invite action; the account remains excluded from all workspace pools.
2. Build a new immutable production release from the tested candidate commits.
3. Prepare and verify rollback before updating production environment/account configuration.
4. Deploy by restarting only the Notion2API backend, preserving the MCP listener where possible.
5. Verify production Gemini web app discovery and actual tool invocation through port 8130. Candidate MCP protocol success does not itself prove Google's web client completed its own test.

All legal case artifacts and filing HOLD controls remain unchanged.
