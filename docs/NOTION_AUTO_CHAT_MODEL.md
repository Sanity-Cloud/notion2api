# Notion Auto chat-model policy (candidate, not released)

## Selection contract

- Omitted `model` on new MCP chat, chat_completion, or responses requests
  defaults to the logical `auto` policy, not the concrete `terra` route.
- Explicit `model: "auto"` has the same logical policy. Explicit
  `model: "terra"` and other concrete models retain model-catalog validation.
- `app/model_registry.py::DEFAULT_MODEL` remains `terra` for legacy internal
  concrete model resolution. It is **not** the public chat default.
- Auto inference transcripts omit the configuration `model` property and
  set `modelFromUser=false`; explicit models retain their concrete mapping.
- Auto with a model-specific `reasoning_effort` is rejected rather than
  silently pinning a concrete model.
- Model selection must not change workspace/account selection, persistent
  thread binding, transcript replay protections, approvals or retry policy.
- A bound thread whose stored policy is concrete cannot silently transition
  to Auto (or vice versa); an unknown legacy policy also rejects Auto with
  HTTP 409. Resume an explicit-model thread using its original concrete model.
- Auto on attachments, computer-use review, non-default modes, or special
  tasks is rejected before upstream dispatch until that surface is verified.
  Explicit concrete-model paths retain their established capabilities.

## Evidence boundaries

Locally inspected HAR requests from a UI showing Auto (sanitized facts only):

- `POST /api/v3/createAgentThread`: HTTP 200, new `personal_agent`;
  request body has no model field.
- `POST /api/v3/sendEventToAgentThread`: HTTP 200, continuation
  `user.message`; request body has no model field.
- A turn-level concrete model in telemetry is not evidence that Auto
  selects a fixed model or establishes a pinned thread.
- **Unresolved compatibility gap:** Notion2API actually dispatches chat via
  `/api/v3/runInferenceTranscript`, which is **not** either verified endpoint.
  Existing source already documents omission of model with
  `modelFromUser=false` for a computer-use workflow, but that is not
  independent acceptance of ordinary Auto chats for both accounts.
- No HAR credentials, cookies, prompts or captured identifiers are retained
  in this document or test fixtures.

## Release HOLD

Source-level synthetic tests establish serialization and preservation of
existing request policy, NOT native provider acceptance. Do not merge,
deploy, restart or alter production account state based solely on those tests.
A separately authorized, account-partitioned canary must establish:

1. Authenticated Alpha and Beta new Auto chat completion and continuation.
2. Wire-level Auto behavior on the **actual** runtime inference endpoint,
   or an approved native agent-thread adapter with correlated final replies.
3. Explicit Terra and another available model, including existing bound threads.
4. No replay, fallback, model substitution, cross-account leakage or
   duplicate delivery on authentication, timeout or upstream rejection.
5. Native reply/stream correlation, persisted readback, rollback and an
   independent review acceptance on the exact tested commit.

The test suite uses synthetic account labels and no live provider credentials.
