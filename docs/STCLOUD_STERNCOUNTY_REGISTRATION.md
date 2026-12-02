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

## Direct source review and bounded corrections — 2026-12-02 (PR #23)

Direct author review identified and corrected seven source-level risks, with regression cases:

1. **Fail-open workspace identity on mutation targets.** `_verify_page_in_workspace` formerly let a readable target pass if the selected client had neither a verified governance workspace ID nor `space_id`. It now rejects missing workspace identity with HTTP 409.
2. **Silent legacy output-parent fallback.** An unconfigured StCloud output root previously fell back to `resolve_repo_ai_parent_page_id()`. StCloud now refuses that fallback; unrelated legacy RepoAI routes retain their original behavior.
3. **Incomplete teamspace ancestry check.** Page-access inspection previously handled only a direct `parent_table=team` relationship. It now follows available block ancestors, enforces same-workspace ancestry, detects loops, and fails closed when membership or ancestry cannot be proven.
4. **False membership attestation.** Account expansion previously labeled configured workspace-key declarations as `workspace_membership_verified=True`. This is now false until separately proven by authenticated provider reads; `workspace_membership_declared` records routing intent.
5. **Legacy workspace switching regression.** The new three-root SternCounty teamspace gate would have applied to unrelated existing workspaces. The strict three-root/teamspace verification now applies only to canonical StCloud; legacy workspaces preserve authority-only switching while still requiring correct workspace ID.
6. **Legacy-alias bypass risk.** The strict teamspace gate is selected by immutable canonical StCloud workspace ID rather than a mutable workspace-key string; the legacy combined alias cannot bypass membership verification.
7. **Pre-admission routing race / incomplete rotation verification.** A workspace switch previously mutated global routing before awaiting provider verification of one account, allowing concurrent requests to use a potentially unauthorized workspace. It now preflights without mutation and validates all eligible StCloud accounts before enabling automatic rotation. A failed preflight leaves the original global selection intact.

The canonical roots were previously observed by candidate-specific provider `loadPageChunk` as direct SternCounty team children. Separate Notion API parent representations need not match v3 internal parent tables. This source work does not establish current live credentials, effective audiences, or production acceptance.

The PR remains DRAFT / HOLD after author correction. Independent reviewer approval, full regression evidence, release ownership, account scope, rollback, service-only cutover, and post-deployment user acceptance are distinct gates. No source changes were made to the dirty primary checkout.

### Scoped authenticated read-only canary (2026-12-02)

- Executed candidate environment on the authorized Windows host without changing the production service, selecting accounts, or writing Notion data.
- All **3** configured eligible StCloud profiles passed read-only access, actual StCloud workspace ID, exact SternCounty parent ancestry and direct teamspace membership checks for **all 3** adopted roots (**9/9 verified**).
- Result file (non-secret): `X:/CodeArchives/2026-12-02/SternCounty-reconciliation/PR23-live-readonly-membership.json`.
- The test proves these specific page/membership reads at execution time, not effective human ACL parity, mutation authority, future membership or live runtime cutover.
- Account permissions can change after the preflight. The selected account's provider authorization remains authoritative at operation time; do not treat the preflight as a durable authorization lease or permission equivalence proof.

### Post-correction regression receipt

- Focused workspace/scope/account regression: **70 passed**, native exit 0.
- Full repository regression: **957 passed in 126.27 seconds**, native exit 0, using the candidate worktree.
- `git diff --check` passed; candidate-only changes retained in PR #23 branch and primary checkout left untouched.
- These results establish local source acceptance only. Independent review, rollback rehearsal, production activation and end-user MCP behavior are not certified by tests.
