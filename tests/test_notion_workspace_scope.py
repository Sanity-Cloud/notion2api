import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from app.api.notion import (
    _verify_governance_destinations,
    _verify_page_in_workspace,
)
from app.notion_client import NotionOpusAPI


WORKSPACE_ID = "bfbe8db4-6926-81f1-838f-0003e37dae19"
TEAMSPACE_ID = "427e8db4-6926-8161-8562-0042633e6187"
AUTHORITY_ID = "429e8db4-6926-81a1-8d29-e0248a2244cd"
OUTPUT_ID = "429e8db4-6926-814f-80d0-f0525ed621dd"
FEEDBACK_ID = "429e8db4-6926-8146-8242-c9959bc49ae6"


def _governance():
    return {
        "workspace_id": WORKSPACE_ID,
        "teamspace_id": TEAMSPACE_ID,
        "authority_page_id": AUTHORITY_ID,
        "documented_output_parent_page_id": OUTPUT_ID,
        "procedural_feedback_parent_page_id": FEEDBACK_ID,
    }


def _teamspace_access(*, accessible=True, workspace=WORKSPACE_ID,
                      teamspace=TEAMSPACE_ID, member=True):
    return {
        "accessible": accessible,
        "space_id": workspace,
        "parent_id": teamspace,
        "parent_table": "team",
        "teamspace_id": teamspace,
        "teamspace_member": member,
    }


def test_governance_switch_checks_all_three_roots():
    calls = []

    def check(page_id):
        calls.append(page_id)
        return _teamspace_access()

    asyncio.run(
        _verify_governance_destinations(
            SimpleNamespace(check_page_access=check), _governance()
        )
    )

    assert calls == [AUTHORITY_ID, OUTPUT_ID, FEEDBACK_ID]


def test_governance_switch_fails_if_any_root_is_unavailable():
    def check(page_id):
        return _teamspace_access(accessible=page_id != FEEDBACK_ID)

    with pytest.raises(RuntimeError, match="procedural-feedback"):
        asyncio.run(
            _verify_governance_destinations(
                SimpleNamespace(check_page_access=check), _governance()
            )
        )


def test_governance_switch_rejects_root_from_another_workspace():
    def check(page_id):
        return _teamspace_access(workspace="another-workspace")

    with pytest.raises(RuntimeError, match="does not belong"):
        asyncio.run(
            _verify_governance_destinations(
                SimpleNamespace(check_page_access=check), _governance()
            )
        )


def test_governance_switch_rejects_root_from_another_teamspace():
    def check(page_id):
        return _teamspace_access(teamspace="another-teamspace")

    with pytest.raises(RuntimeError, match="selected teamspace"):
        asyncio.run(
            _verify_governance_destinations(
                SimpleNamespace(check_page_access=check), _governance()
            )
        )


def test_governance_switch_rejects_user_without_teamspace_membership():
    def check(page_id):
        return _teamspace_access(member=False)

    with pytest.raises(RuntimeError, match="not a member"):
        asyncio.run(
            _verify_governance_destinations(
                SimpleNamespace(check_page_access=check), _governance()
            )
        )


def test_write_target_must_be_accessible_in_selected_workspace():
    client = SimpleNamespace(
        governance_workspace_id=WORKSPACE_ID,
        check_page_access=lambda page_id: _teamspace_access(),
    )
    asyncio.run(_verify_page_in_workspace(client, OUTPUT_ID))


def test_write_target_outside_workspace_is_rejected():
    client = SimpleNamespace(
        governance_workspace_id=WORKSPACE_ID,
        check_page_access=lambda page_id: _teamspace_access(workspace="another-workspace"),
    )
    with pytest.raises(HTTPException) as error:
        asyncio.run(_verify_page_in_workspace(client, OUTPUT_ID))
    assert error.value.status_code == 409


def test_write_target_without_access_is_rejected():
    client = SimpleNamespace(
        governance_workspace_id=WORKSPACE_ID,
        check_page_access=lambda page_id: _teamspace_access(accessible=False),
    )
    with pytest.raises(HTTPException) as error:
        asyncio.run(_verify_page_in_workspace(client, OUTPUT_ID))
    assert error.value.status_code == 403


def test_governance_switch_fails_closed_when_workspace_identity_is_missing():
    def check(page_id):
        return _teamspace_access(workspace="")

    with pytest.raises(RuntimeError, match="does not belong"):
        asyncio.run(
            _verify_governance_destinations(
                SimpleNamespace(check_page_access=check), _governance()
            )
        )


class _FakeResponse:
    status_code = 200
    text = ""

    def __init__(self, payload):
        self.payload = payload

    def json(self):
        return self.payload


class _FakeSession:
    def __init__(self, payload):
        self.payload = payload

    def post(self, *args, **kwargs):
        return _FakeResponse(self.payload)


def _page_chunk(*, user_id="user-a", space_id=WORKSPACE_ID):
    return {
        "recordMap": {
            "block": {
                AUTHORITY_ID: {
                    "spaceId": space_id,
                    "value": {
                        "value": {
                            "id": AUTHORITY_ID,
                            "type": "page",
                            "space_id": space_id,
                            "parent_id": TEAMSPACE_ID,
                            "parent_table": "team",
                        }
                    },
                }
            },
            "team": {
                TEAMSPACE_ID: {
                    "value": {
                        "value": {
                            "id": TEAMSPACE_ID,
                            "name": "SternCounty",
                            "membership": [
                                {"user_id": user_id, "entity_type": "user"}
                            ],
                        }
                    }
                }
            },
        }
    }


def test_check_page_access_returns_actual_page_scope_and_membership(
    monkeypatch: pytest.MonkeyPatch,
):
    client = NotionOpusAPI(
        {"token_v2": "test-token", "space_id": "configured-other-space", "user_id": "user-a"}
    )
    client._scraper = _FakeSession(_page_chunk())
    monkeypatch.setattr(client, "_build_chat_history_headers", lambda _endpoint: {})

    result = client.check_page_access(AUTHORITY_ID)

    assert result["accessible"] is True
    assert result["space_id"] == WORKSPACE_ID
    assert result["parent_id"] == TEAMSPACE_ID
    assert result["parent_table"] == "team"
    assert result["teamspace_id"] == TEAMSPACE_ID
    assert result["teamspace_name"] == "SternCounty"
    assert result["teamspace_member"] is True


def test_check_page_access_does_not_infer_membership_from_page_read_access(
    monkeypatch: pytest.MonkeyPatch,
):
    client = NotionOpusAPI(
        {"token_v2": "test-token", "space_id": WORKSPACE_ID, "user_id": "user-a"}
    )
    client._scraper = _FakeSession(_page_chunk(user_id="different-user"))
    monkeypatch.setattr(client, "_build_chat_history_headers", lambda _endpoint: {})

    result = client.check_page_access(AUTHORITY_ID)

    assert result["accessible"] is True
    assert result["teamspace_member"] is False
