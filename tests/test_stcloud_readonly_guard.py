from types import SimpleNamespace

import pytest

import app.api.chat as chat


@pytest.mark.parametrize(
    ("mode", "task"),
    [
        ("default", None),
        ("research", None),
        ("ask", None),
        ("default", "create_slides"),
        ("ask", "spreadsheet"),
    ],
)
def test_stcloud_chat_modes_are_not_blocked_by_legacy_read_only_guard(
    monkeypatch: pytest.MonkeyPatch, mode: str, task: str | None
) -> None:
    request = SimpleNamespace(
        notion_mode=mode,
        notion_task=task,
        notion_instructions="",
        notion_sources=["notion"],
        web_access=False,
        notion_persona="analyst",
        reasoning_effort=None,
        model="test-model",
    )
    client = SimpleNamespace(workspace_key="stcloud", teamspace_key="sterncounty")
    monkeypatch.setattr(chat, "combine_governance_instructions", lambda *_: "")
    monkeypatch.setattr(
        chat, "apply_notion_ai_options",
        lambda transcript, **kwargs: [{"type": "config", "value": {"model": "test-model"}}],
    )
    monkeypatch.setattr(chat, "get_model_catalog_source", lambda: "live")

    result = chat._apply_notion_request_options([], request, client)

    assert result[0]["value"]["model"] == "test-model"
