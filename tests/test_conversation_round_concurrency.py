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


def test_atomic_mcp_checkpoint_blocks_two_distinct_request_writes(tmp_path):
    from app.conversation import ConversationManager

    manager = ConversationManager(db_path=str(tmp_path / "checkpoint.db"))
    conversation = manager.new_conversation(
        conversation_id="scoped-checkpoint",
        workspace_id="test-space",
        user_id="test-user",
    )
    with manager._get_conn() as conn:
        conn.execute(
            "UPDATE conversations SET thread_id=? WHERE id=?",
            ("test-native-thread", conversation),
        )
        conn.commit()

    def write(index):
        try:
            round_index = manager.persist_round(
                conversation,
                f"question-{index}",
                f"answer-{index}",
                request_id=f"distinct-request-{index}",
                expected_baseline_message_id=0,
                expected_remote_thread_id="test-native-thread",
                require_bound_scope=True,
            )
            return ("committed", round_index)
        except ValueError as exc:
            return ("blocked", str(exc))

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(write, (0, 1)))

    assert [item[0] for item in results].count("committed") == 1
    assert [item[0] for item in results].count("blocked") == 1
    assert "checkpoint conflict" in str(next(
        item[1] for item in results if item[0] == "blocked"
    ))

    with manager._get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM messages WHERE conversation_id=?", (conversation,)
        ).fetchone()[0] == 2
        assert conn.execute(
            "SELECT next_round_index FROM conversations WHERE id=?", (conversation,)
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM mcp_chat_turn_receipts WHERE conversation_id=?",
            (conversation,),
        ).fetchone()[0] == 1


def test_atomic_mcp_checkpoint_rejects_missing_account_or_remote_scope(tmp_path):
    from app.conversation import ConversationManager

    manager = ConversationManager(db_path=str(tmp_path / "scopes.db"))
    unbound = manager.new_conversation(conversation_id="legacy-unbound")
    with pytest.raises(ValueError, match="account binding"):
        manager.persist_round(
            unbound, "prompt", "reply", request_id="scope-test",
            expected_baseline_message_id=0, require_bound_scope=True,
        )
    bound = manager.new_conversation(
        conversation_id="native-bound",
        workspace_id="test-space", user_id="test-user",
    )
    with manager._get_conn() as conn:
        conn.execute(
            "UPDATE conversations SET thread_id=? WHERE id=?",
            ("stored-thread", bound),
        )
        conn.commit()
    with pytest.raises(ValueError, match="remote thread"):
        manager.persist_round(
            bound, "prompt", "reply", request_id="missing-thread",
            expected_baseline_message_id=0,
            expected_remote_thread_id="", require_bound_scope=True,
        )
    with manager._get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM messages WHERE conversation_id IN (?, ?)",
            (unbound, bound),
        ).fetchone()[0] == 0


def test_matching_request_receipt_must_still_pass_account_and_thread_gates(tmp_path):
    from app.conversation import ConversationManager

    manager = ConversationManager(db_path=str(tmp_path / "receipt-auth.db"))
    cid = manager.new_conversation(
        conversation_id="receipt-current-authorization",
        workspace_id="test-space", user_id="test-user",
    )
    prompt, reply, request_id, remote = "prompt", "reply", "stable-request-id", "native-thread"
    original = manager.persist_round(
        cid, prompt, reply, request_id=request_id,
        expected_baseline_message_id=0,
        expected_remote_thread_id=remote,
        require_bound_scope=True,
    )
    assert original == 0
    assert manager.persist_round(
        cid, prompt, reply, request_id=request_id,
        expected_baseline_message_id=0,
        expected_remote_thread_id=remote,
        require_bound_scope=True,
    ) == original

    with pytest.raises(ValueError, match="remote thread"):
        manager.persist_round(
            cid, prompt, reply, request_id=request_id,
            expected_baseline_message_id=0,
            expected_remote_thread_id="foreign-native-thread",
            require_bound_scope=True,
        )
    with manager._get_conn() as conn:
        conn.execute(
            "UPDATE conversations SET account_key='foreign:account' WHERE id=?",
            (cid,),
        )
        conn.commit()
    with pytest.raises(ValueError, match="account binding"):
        manager.persist_round(
            cid, prompt, reply, request_id=request_id,
            expected_baseline_message_id=0,
            expected_remote_thread_id=remote,
            require_bound_scope=True,
        )
    with manager._get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM messages WHERE conversation_id=?", (cid,)
        ).fetchone()[0] == 2
        assert conn.execute(
            "SELECT COUNT(*) FROM mcp_chat_turn_receipts WHERE conversation_id=?", (cid,)
        ).fetchone()[0] == 1


def test_replay_with_orphaned_receipt_refuses_unknown_remote_thread(tmp_path):
    from app.conversation import ConversationManager

    manager = ConversationManager(db_path=str(tmp_path / "orphan-receipt.db"))
    cid = manager.new_conversation(
        conversation_id="orphan-receipt", workspace_id="test-space", user_id="test-user",
    )
    manager.persist_round(
        cid, "prompt", "reply", request_id="receipt-existing",
        expected_baseline_message_id=0, expected_remote_thread_id="known-thread",
        require_bound_scope=True,
    )
    with manager._get_conn() as conn:
        conn.execute(
            "UPDATE conversations SET thread_id='' WHERE id=?", (cid,),
        )
        conn.commit()
    with pytest.raises(ValueError, match="receipt lacks native thread binding"):
        manager.persist_round(
            cid, "prompt", "reply", request_id="receipt-existing",
            expected_baseline_message_id=0,
            expected_remote_thread_id="foreign-thread",
            require_bound_scope=True,
        )
    with manager._get_conn() as conn:
        assert conn.execute(
            "SELECT COALESCE(thread_id, '') FROM conversations WHERE id=?", (cid,),
        ).fetchone()[0] == ""
        assert conn.execute(
            "SELECT COUNT(*) FROM messages WHERE conversation_id=?", (cid,),
        ).fetchone()[0] == 2


def test_first_thread_binding_rolls_back_with_stale_checkpoint(tmp_path):
    from app.conversation import ConversationManager

    manager = ConversationManager(db_path=str(tmp_path / "first-binding-rollback.db"))
    conversation = manager.new_conversation(
        conversation_id="first-thread-rollback",
        workspace_id="test-space", user_id="test-user",
    )
    manager.persist_round(conversation, "prior user", "prior assistant")
    with pytest.raises(ValueError, match="checkpoint conflict"):
        manager.persist_round(
            conversation, "new user", "new assistant",
            request_id="stale-native-completion",
            expected_baseline_message_id=0,
            expected_remote_thread_id="native-thread-received-late",
            require_bound_scope=True,
        )
    with manager._get_conn() as conn:
        conv = conn.execute(
            "SELECT COALESCE(thread_id, ''), next_round_index "
            "FROM conversations WHERE id=?", (conversation,),
        ).fetchone()
        assert tuple(conv) == ("", 1)
        assert conn.execute(
            "SELECT COUNT(*) FROM messages WHERE conversation_id=?", (conversation,)
        ).fetchone()[0] == 2
        assert conn.execute(
            "SELECT COUNT(*) FROM mcp_chat_turn_receipts WHERE conversation_id=?",
            (conversation,),
        ).fetchone()[0] == 0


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
