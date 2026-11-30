from concurrent.futures import ThreadPoolExecutor

import pytest


def test_persist_round_allocates_unique_indices_across_connections(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "conversations.db"))

    from app.conversation import ConversationManager

    manager = ConversationManager()
    conversation_id = manager.new_conversation(
        title="Concurrent round allocation",
        conversation_id="conversation-concurrent-rounds",
    )

    def persist(index: int) -> int:
        return manager.persist_round(
            conversation_id,
            f"user-{index}",
            f"assistant-{index}",
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        round_indices = list(pool.map(persist, [1, 2]))

    assert sorted(round_indices) == [0, 1]
    with manager._get_conn() as conn:
        next_round = conn.execute(
            "SELECT next_round_index FROM conversations WHERE id = ?",
            (conversation_id,),
        ).fetchone()["next_round_index"]
        stored_rounds = [
            row["round_number"]
            for row in conn.execute(
                "SELECT round_number FROM sliding_window "
                "WHERE conversation_id = ? ORDER BY round_number",
                (conversation_id,),
            ).fetchall()
        ]
        message_count = conn.execute(
            "SELECT COUNT(*) AS count FROM messages WHERE conversation_id = ?",
            (conversation_id,),
        ).fetchone()["count"]

    assert next_round == 2
    assert stored_rounds == [0, 1]
    assert message_count == 4


def test_conversation_manager_creates_message_lookup_indexes(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "conversations.db"))

    from app.conversation import ConversationManager

    manager = ConversationManager()
    with manager._get_conn() as conn:
        indexes = {
            row["name"] for row in conn.execute("PRAGMA index_list(messages)").fetchall()
        }

    assert "idx_messages_conversation_id" in indexes
    assert "idx_messages_conversation_role_created" in indexes


def test_request_correlated_sqlite_turn_is_atomic_and_idempotent(tmp_path):
    from app.conversation import ConversationManager

    manager = ConversationManager(db_path=str(tmp_path / "turns.db"))
    conversation = manager.new_conversation(conversation_id="account-a-conversation")

    def persist_same_request():
        return manager.persist_round(
            conversation,
            "User question",
            "Native response",
            request_id="request-owned-by-account-a",
        )

    with ThreadPoolExecutor(max_workers=3) as pool:
        rounds = list(pool.map(lambda _: persist_same_request(), range(3)))
    assert rounds == [0, 0, 0]

    with manager._get_conn() as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE conversation_id=?", (conversation,)
        ).fetchone()[0]
        receipts = conn.execute(
            "SELECT COUNT(*) FROM mcp_chat_turn_receipts WHERE conversation_id=?",
            (conversation,),
        ).fetchone()[0]
    assert count == 2
    assert receipts == 1

    with pytest.raises(ValueError, match="different turn"):
        manager.persist_round(
            conversation,
            "User question",
            "Different response",
            request_id="request-owned-by-account-a",
        )
    another = manager.new_conversation(conversation_id="account-b-conversation")
    with pytest.raises(ValueError, match="different turn"):
        manager.persist_round(
            another,
            "User question",
            "Native response",
            request_id="request-owned-by-account-a",
        )
    with manager._get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM messages WHERE conversation_id=?", (another,)
        ).fetchone()[0] == 0
