from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from app.api.chat import _enforce_sterncounty_read_only


def _req(mode, task=None):
    return SimpleNamespace(notion_mode=mode, notion_task=task)


@pytest.mark.parametrize(
    ("mode", "task"),
    [
        ("default", None),
        ("research", None),
        ("ask", "create_slides"),
        ("ask", "spreadsheet"),
    ],
)
def test_sterncounty_rejects_mutating_modes(mode, task):
    client = SimpleNamespace(workspace_key="stcloud-sterncounty")
    with pytest.raises(HTTPException) as error:
        _enforce_sterncounty_read_only(client, _req(mode, task))
    assert error.value.status_code == 403
    assert error.value.detail["error"]["code"] == "sterncounty_read_only"


def test_sterncounty_accepts_read_only_ask():
    _enforce_sterncounty_read_only(
        SimpleNamespace(workspace_key="stcloud-sterncounty"), _req("ask")
    )


def test_sanity_monkey_unaffected():
    _enforce_sterncounty_read_only(
        SimpleNamespace(workspace_key="sanity-monkey"), _req("default", "create_slides")
    )
