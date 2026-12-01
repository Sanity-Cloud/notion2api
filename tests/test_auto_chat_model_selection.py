"""Synthetic Auto-model contract tests. No real Notion accounts or HAR payloads."""
import asyncio
import ast
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import BackgroundTasks, Response

import app.api.chat as chat_api
import app.api.responses as responses_api
import app.notion_client as notion_client
from app.conversation import build_lite_transcript, build_standard_transcript
from app.model_registry import (
    DEFAULT_CHAT_REQUEST_MODEL,
    DEFAULT_MODEL,
    get_notion_model,
    is_auto_model_selection,
)
from app.schemas import ChatCompletionRequest, ChatMessage


def test_default_policy_does_not_redefine_legacy_concrete_model():
    request = ChatCompletionRequest(messages=[ChatMessage(role="user", content="synthetic")])
    assert request.model == DEFAULT_CHAT_REQUEST_MODEL == "auto"
    assert DEFAULT_MODEL == "terra"
    assert is_auto_model_selection("AUTO")
    assert not is_auto_model_selection("terra")


@pytest.mark.parametrize("model", ["auto", "terra"])
def test_lite_and_standard_transcripts_preserve_model_intent(model):
    account = {"user_id": "synthetic-user", "space_id": "synthetic-space"}
    for transcript in (
        build_lite_transcript("synthetic", model),
        build_standard_transcript([{"role": "user", "content": "synthetic"}], model, account),
    ):
        config = next(step["value"] for step in transcript if step["type"] == "config")
        if model == "auto":
            assert "model" not in config
            assert config["modelFromUser"] is False
        else:
            assert config["model"] == get_notion_model("terra")
            assert config["modelFromUser"] is True


def test_auto_skips_concrete_catalog_and_rejects_pinned_reasoning(monkeypatch):
    monkeypatch.setattr(chat_api, "resolve_model_selection", lambda *a, **kw: pytest.fail("catalog accessed for Auto"))
    request = ChatCompletionRequest(messages=[ChatMessage(role="user", content="synthetic")])
    result = chat_api._validate_request_model_selection(request, SimpleNamespace(account_key="Alpha"))
    assert result["selection_policy"] == "notion_auto"
    assert result["wire_model_field"] == "omitted"
    assert request.metadata["model_selection"]["requested_model"] == "auto"
    request.reasoning_effort = "high"
    with pytest.raises(Exception):
        chat_api._validate_request_model_selection(request, SimpleNamespace(account_key="Alpha"))


class _FakeResponse:
    status_code = 200
    headers = {}
    text = ""

    def close(self):
        pass


class _FakeSession:
    def __init__(self):
        self.cookies = SimpleNamespace(clear=lambda: None)
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return _FakeResponse()

    def close(self):
        pass


@pytest.mark.parametrize("account", ["Alpha", "Beta"])
@pytest.mark.parametrize("model", ["auto", "terra"])
@pytest.mark.parametrize("continuation", [False, True])
def test_existing_inference_transport_wire_model_and_account_scope(
    monkeypatch, account, model, continuation
):
    fake = _FakeSession()
    monkeypatch.setattr(notion_client, "_create_notion_http_session", lambda: fake)
    monkeypatch.setattr(notion_client, "admitted_session", lambda session, owner: session)
    monkeypatch.setattr(notion_client, "get_model_catalog_source",
                        lambda: "accepted_cache" if model == "auto" else "static")
    monkeypatch.setattr(notion_client, "parse_stream",
                        lambda response: iter([{"type": "text", "text": "synthetic"},
                                               {"type": "stream_complete"}]))
    monkeypatch.setattr(notion_client, "_resolve_thread_persistence", lambda: {
        "persist": True, "generate_title": False,
        "save_all_thread_operations": True, "set_unread_state": False,
        "delete_after_stream": False,
    })
    client = object.__new__(notion_client.NotionOpusAPI)
    client.account_key = account
    client.space_id = f"synthetic-{account}"
    client.url = "https://example.invalid/api/v3/runInferenceTranscript"
    client._build_browser_headers = lambda *args, **kwargs: {}
    transcript = build_lite_transcript("synthetic", model)
    bound_id = f"synthetic-thread-{account}" if continuation else None
    chunks = list(client.stream_response(
        transcript, thread_id=bound_id, persist_remote_chat=True
    ))
    assert chunks and len(fake.calls) == 1
    endpoint, call = fake.calls[0]
    assert endpoint.endswith("/runInferenceTranscript")
    payload = call["json"]
    assert payload["spaceId"] == f"synthetic-{account}"
    assert payload["createThread"] is (not continuation)
    assert payload["threadId"] == (bound_id or client.current_thread_id)
    config = next(step["value"] for step in payload["transcript"]
                  if step["type"] == "config")
    if model == "auto":
        assert "model" not in config
        assert config["modelFromUser"] is False
    else:
        assert config["model"] == get_notion_model(model)
        assert config["modelFromUser"] is True


@pytest.mark.parametrize("model", [None, "auto", "terra"])
def test_responses_endpoint_defaults_to_auto_without_erasing_explicit(monkeypatch, model):
    seen = []

    async def fake_chat(request, chat_req, background_tasks, response):
        seen.append(chat_req.model)
        return {"choices": [{"message": {"content": "synthetic reply"}}],
                "model": chat_req.model}

    monkeypatch.setattr(responses_api, "create_chat_completion", fake_chat)
    body = {"input": "synthetic"}
    if model is not None:
        body["model"] = model
    result = asyncio.run(responses_api.create_response(
        SimpleNamespace(state=SimpleNamespace()), body, BackgroundTasks(), Response()
    ))
    assert seen == [model or "auto"]
    assert result["model"] == (model or "auto")


@pytest.mark.parametrize("invalid", ["", None, 7])
def test_responses_explicit_invalid_model_does_not_become_auto(invalid):
    with pytest.raises(Exception):
        asyncio.run(responses_api.create_response(
            SimpleNamespace(state=SimpleNamespace()),
            {"input": "synthetic", "model": invalid},
            BackgroundTasks(), Response(),
        ))


def test_mcp_entrypoints_default_to_auto_without_changing_legacy_internal_default():
    source = (Path(__file__).resolve().parents[1] / "app" / "mcp_server.py").read_text(
        encoding="utf-8"
    )
    module = ast.parse(source)
    names = {
        "notion2api_chat", "notion2api_chat_with_file",
        "notion2api_chat_completion", "notion2api_responses",
    }
    found = set()
    for node in ast.walk(module):
        if not isinstance(node, ast.AsyncFunctionDef) or node.name not in names:
            continue
        found.add(node.name)
        positional = node.args.args
        defaults = node.args.defaults
        mapped = dict(zip(
            (argument.arg for argument in positional[-len(defaults):]),
            defaults,
        ))
        assert isinstance(mapped["model"], ast.Name)
        assert mapped["model"].id == "DEFAULT_CHAT_MODEL"
    assert found == names


class _FakeRejectedResponse(_FakeResponse):
    status_code = 422
    text = "synthetic upstream validation failure"


@pytest.mark.parametrize("account", ["Alpha", "Beta"])
@pytest.mark.parametrize("model", ["auto", "terra"])
@pytest.mark.parametrize("continuation", [False, True])
def test_upstream_rejection_never_falls_back_to_another_model_or_account(
    monkeypatch, account, model, continuation
):
    fake = _FakeSession()
    fake.post = lambda url, **kwargs: (
        fake.calls.append((url, kwargs)) or _FakeRejectedResponse()
    )
    monkeypatch.setattr(notion_client, "_create_notion_http_session", lambda: fake)
    monkeypatch.setattr(notion_client, "admitted_session", lambda session, owner: session)
    monkeypatch.setattr(notion_client, "get_model_catalog_source",
                        lambda: "accepted_cache" if model == "auto" else "static")
    client = object.__new__(notion_client.NotionOpusAPI)
    client.account_key = account
    client.space_id = f"synthetic-{account}"
    client.url = "https://example.invalid/api/v3/runInferenceTranscript"
    client._build_browser_headers = lambda *args, **kwargs: {}
    with pytest.raises(notion_client.NotionUpstreamError) as exc:
        list(client.stream_response(
            build_lite_transcript("synthetic", model),
            thread_id=f"synthetic-thread-{account}" if continuation else None,
            persist_remote_chat=True,
        ))
    assert exc.value.status_code == 422
    assert not exc.value.retriable
    assert len(fake.calls) == 1
    payload = fake.calls[0][1]["json"]
    assert payload["spaceId"] == f"synthetic-{account}"
    config = next(step["value"] for step in payload["transcript"]
                  if step["type"] == "config")
    assert ("model" in config) is (model != "auto")


def test_bound_thread_history_replay_fails_before_any_upstream_send(monkeypatch):
    monkeypatch.setattr(notion_client, "_create_notion_http_session",
                        lambda: pytest.fail("upstream session must not be created"))
    client = object.__new__(notion_client.NotionOpusAPI)
    with pytest.raises(notion_client.NotionUpstreamError) as exc:
        list(client.stream_response(
            build_lite_transcript("synthetic", "auto")
            + [{"type": "assistant", "value": [["historical assistant"]]}],
            thread_id="bound-synthetic-thread",
        ))
    assert exc.value.status_code == 409


def test_auto_model_metadata_never_infers_terra_from_registry(monkeypatch):
    from app.api.chat import _response_model_metadata
    from app.model_registry import get_model_route_resolution
    from app import mcp_server

    auto_route = get_model_route_resolution("auto")
    assert auto_route["resolution_kind"] == "provider_auto"
    assert auto_route["resolved_model"] == ""
    assert get_model_route_resolution("terra")["resolved_model"] == get_notion_model("terra")

    metadata = _response_model_metadata(
        "auto",
        {"resolved_model": "orchid-muffin",
         "notion_requested_model": "orchid-muffin",
         "actual_model": "synthetic-turn-observed"},
    )
    assert metadata["requested_model"] == "auto"
    assert metadata["model_route_disposition"] == "provider_auto"
    assert metadata["wire_model_field"] == "omitted"
    assert "resolved_model" not in metadata
    assert "notion_requested_model" not in metadata
    monkeypatch.setattr(mcp_server, "_extract_actual_model",
                        lambda data: "synthetic-observed-concrete-model")
    identity = mcp_server._model_identity_trace(
        {"model_metadata": {"requested_model": "auto",
                            "actual_model_verified": True,
                            "actual_model_source": "authoritative_upstream_metadata"}},
        "auto",
    )
    assert identity["requested_model"] == "auto"
    assert identity["resolved_model"] == ""
    assert identity["verified_model"] == "synthetic-observed-concrete-model"
    assert identity["model_substitution"] is None
    assert identity["model_route_disposition"] == "provider_auto"


def test_auto_selection_does_not_depend_on_account_concrete_catalog(monkeypatch):
    def reject(*args, **kwargs):
        pytest.fail("Concrete catalog must not be invoked for Auto")
    monkeypatch.setattr(chat_api, "resolve_model_selection", reject)
    for account in ("Alpha", "Beta"):
        request = ChatCompletionRequest(messages=[ChatMessage(role="user", content="synthetic")])
        model = chat_api._validate_request_model_selection(
            request, SimpleNamespace(account_key=account)
        )
        assert model["requested_model"] == "auto"
        assert request.model == "auto"


@pytest.mark.parametrize("variation", [
    "attachment", "computer_use", "image", "research",
])
def test_auto_rejects_unverified_final_surfaces_before_upstream(monkeypatch, variation):
    monkeypatch.setattr(chat_api, "_request_computer_use_review",
                        lambda request: variation == "computer_use")
    options = {"messages": [ChatMessage(role="user", content="synthetic")]}
    if variation == "image":
        options["notion_task"] = "generate_image"
    if variation == "research":
        options["notion_mode"] = "research"
    req = ChatCompletionRequest(**options)
    attachments = [SimpleNamespace(name="synthetic.png")] if variation == "attachment" else None
    with pytest.raises(Exception) as exc:
        chat_api._validate_final_model_surface(req, SimpleNamespace(account_key="Alpha"),
                                               attachments)
    assert "auto_model_surface_not_verified" in str(exc.value)
    assert req.model == "auto"


def test_auto_accepts_only_ordinary_unattached_workflow(monkeypatch):
    monkeypatch.setattr(chat_api, "_request_computer_use_review", lambda request: False)
    req = ChatCompletionRequest(messages=[ChatMessage(role="user", content="synthetic")])
    assert chat_api._validate_final_model_surface(
        req, SimpleNamespace(account_key="Beta"), None
    ) is None


def test_forged_model_identity_provenance_not_verified(monkeypatch):
    from app import mcp_server

    monkeypatch.setattr(mcp_server, "_extract_actual_model",
                        lambda data: "synthetic-observed-concrete-model")
    trace = mcp_server._model_identity_trace(
        {"model_metadata": {
            "requested_model": "auto",
            "actual_model_verified": True,
            "actual_model_source": "caller_controlled_metadata",
        }},
        "auto",
    )
    assert trace["model_identity_verified"] is False
    assert trace["verified_model"] == ""
    assert trace["model_identity_confidence"] == "observed"
    assert trace["model_substitution"] is None


@pytest.mark.parametrize("previous,new_model,rejected", [
    ("terra", "auto", True),
    ("auto", "terra", True),
    (None, "auto", True),
    ("auto", "auto", False),
    ("terra", "terra", False),
    ("terra", "gpt-5.6", False),
])
def test_bound_thread_policy_does_not_silently_migrate(previous, new_model, rejected):
    manager = SimpleNamespace(
        get_conversation_thread_model=lambda conversation_id: previous
    )
    def perform():
        return chat_api._enforce_bound_thread_auto_policy(
            manager, "synthetic-conversation", "synthetic-bound-thread", new_model
        )
    if rejected:
        with pytest.raises(Exception) as exc:
            perform()
        assert "bound_thread_model_policy_conflict" in str(exc.value)
    else:
        assert perform() is None
    assert chat_api._enforce_bound_thread_auto_policy(
        manager, "synthetic-conversation", "", new_model
    ) is None
