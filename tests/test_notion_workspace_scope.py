import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from app.api.notion import (
    WorkspaceSwitchRequest,
    _resolve_create_parent_page_id,
    _verify_governance_destinations,
    _verify_page_in_workspace,
    switch_workspace,
)
from app.notion_client import NotionOpusAPI


WORKSPACE_ID = "bfbe8db4-6926-81f1-838f-0003e37dae19"
TEAMSPACE_ID = "427e8db4-6926-8161-8562-0042633e6187"
AUTHORITY_ID = "429e8db4-6926-81a1-8d29-e0248a2244cd"
OUTPUT_ID = "429e8db4-6926-814f-80d0-f0525ed621dd"
FEEDBACK_ID = "429e8db4-6926-8146-8242-c9959bc49ae6"


def _governance():
    return {
        "workspace_key": "stcloud",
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


def test_legacy_workspace_switch_preserves_authority_only_contract():
    governance = _governance()
    governance["workspace_key"] = "sanity-monkey"
    governance["workspace_id"] = "d6b4f527-e627-8130-9f4b-0003742d8be6"
    calls = []

    def check(page_id):
        calls.append(page_id)
        return {"accessible": True, "space_id": governance["workspace_id"],
                "parent_table": "space", "teamspace_id": "",
                "teamspace_member": False}

    asyncio.run(_verify_governance_destinations(
        SimpleNamespace(check_page_access=check), governance))
    assert calls == [AUTHORITY_ID]


def test_target_write_fails_closed_without_verified_workspace():
    client = SimpleNamespace(check_page_access=lambda page_id: _teamspace_access())
    with pytest.raises(HTTPException) as error:
        asyncio.run(_verify_page_in_workspace(client, OUTPUT_ID))
    assert error.value.status_code == 409
    assert error.value.detail["error"]["code"] == "notion_workspace_identity_unverified"


def test_stcloud_missing_output_never_uses_legacy_parent():
    client = SimpleNamespace(
        workspace_key="stcloud",
        documented_output_parent_page_id="",
        resolve_repo_ai_parent_page_id=lambda: "legacy-destination",
    )
    with pytest.raises(ValueError, match="No canonical documented-output"):
        _resolve_create_parent_page_id(client, "")
    assert _resolve_create_parent_page_id(
        SimpleNamespace(
            workspace_key="stcloud",
            documented_output_parent_page_id=OUTPUT_ID,
        ), ""
    ) == OUTPUT_ID


def test_legacy_repo_ai_output_parent_still_works():
    client = SimpleNamespace(
        workspace_key="sanity-monkey",
        documented_output_parent_page_id="",
        resolve_repo_ai_parent_page_id=lambda: "legacy-parent",
    )
    assert _resolve_create_parent_page_id(client, "") == "legacy-parent"


def test_page_access_resolves_nested_teamspace_ancestry(monkeypatch):
    payload = _page_chunk()
    parent = "fa4e8db4-6926-82ce-9545-01e3aa1ac411"
    leaf = payload["recordMap"]["block"][AUTHORITY_ID]["value"]["value"]
    leaf.update(parent_id=parent, parent_table="block")
    payload["recordMap"]["block"][parent] = {
        "value": {"value": {"id": parent, "type": "page",
                            "space_id": WORKSPACE_ID,
                            "parent_id": TEAMSPACE_ID, "parent_table": "team"}}
    }
    client = NotionOpusAPI(
        {"token_v2": "test-token", "space_id": WORKSPACE_ID, "user_id": "user-a"}
    )
    client._scraper = _FakeSession(payload)
    monkeypatch.setattr(client, "_build_chat_history_headers", lambda _: {})
    actual = client.check_page_access(AUTHORITY_ID)
    assert actual["accessible"] is True
    assert actual["parent_table"] == "block"
    assert actual["teamspace_id"] == TEAMSPACE_ID
    assert actual["teamspace_member"] is True


def test_page_access_does_not_infer_teamspace_for_workspace_root(monkeypatch):
    payload = _page_chunk()
    leaf = payload["recordMap"]["block"][AUTHORITY_ID]["value"]["value"]
    leaf.update(parent_id=WORKSPACE_ID, parent_table="space")
    client = NotionOpusAPI(
        {"token_v2": "test-token", "space_id": WORKSPACE_ID, "user_id": "user-a"}
    )
    client._scraper = _FakeSession(payload)
    monkeypatch.setattr(client, "_build_chat_history_headers", lambda _: {})
    actual = client.check_page_access(AUTHORITY_ID)
    assert actual["accessible"] is True
    assert actual["teamspace_id"] == ""
    assert actual["teamspace_member"] is False
    with pytest.raises(RuntimeError, match="no verified ancestry"):
        asyncio.run(_verify_governance_destinations(
            SimpleNamespace(check_page_access=lambda _: actual), _governance()
        ))


def test_legacy_stcloud_alias_cannot_bypass_teamspace_verification():
    governance = _governance()
    governance["workspace_key"] = "stcloud-sterncounty"
    def check(page_id):
        return {"accessible": True, "space_id": WORKSPACE_ID,
                "parent_table": "space", "teamspace_id": "",
                "teamspace_member": False}
    with pytest.raises(RuntimeError, match="no verified ancestry"):
        asyncio.run(_verify_governance_destinations(
            SimpleNamespace(check_page_access=check), governance))


class _PreflightSwitchPool:
    def __init__(self, accounts):
        self.accounts = accounts
        self.switched = False
        self.rolled_back = False

    def get_metadata_client_for_workspace(self, selector):
        return self.accounts[0]

    def get_metadata_clients_for_workspace(self, selector):
        return self.accounts

    def switch_workspace(self, selector):
        self.switched = True

    def rollback_account_switch(self):
        self.rolled_back = True


def _preflight_request(pool):
    return SimpleNamespace(app=SimpleNamespace(
        state=SimpleNamespace(account_pool=pool)))


def test_switch_does_not_change_global_selection_before_all_accounts_pass(
    monkeypatch: pytest.MonkeyPatch,
):
    import app.api.notion as routes

    monkeypatch.setattr(routes, "governance_receipt_from_client",
                        lambda _: {**_governance(), "aligned": True})
    calls = []
    def make_client(ok):
        def check(page_id):
            calls.append((ok, page_id))
            return _teamspace_access(accessible=ok)
        return SimpleNamespace(check_page_access=check)

    pool = _PreflightSwitchPool([make_client(True), make_client(False)])
    with pytest.raises(HTTPException) as exc:
        asyncio.run(switch_workspace(
            _preflight_request(pool), WorkspaceSwitchRequest(selector="stcloud")))
    assert exc.value.status_code == 409
    assert pool.switched is False
    assert pool.rolled_back is False
    assert len(calls) == 4


def test_switch_validates_all_rotating_stcloud_accounts_before_commit(
    monkeypatch: pytest.MonkeyPatch,
):
    import app.api.notion as routes
    monkeypatch.setattr(routes, "governance_receipt_from_client",
                        lambda _: {**_governance(), "aligned": True})
    monkeypatch.setattr(routes, "_account_selection_response",
                        lambda pool: {"switched": pool.switched})
    calls = []
    def make_client(label):
        def check(page_id):
            calls.append((label, page_id))
            return _teamspace_access()
        return SimpleNamespace(check_page_access=check)

    pool = _PreflightSwitchPool([make_client("A"), make_client("B")])
    result = asyncio.run(switch_workspace(
        _preflight_request(pool), WorkspaceSwitchRequest(selector="stcloud")))
    assert result == {"switched": True}
    assert len(calls) == 6
    assert pool.switched is True
