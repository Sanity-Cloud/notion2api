import datetime
import hashlib
import os
import re
import sqlite3
import uuid
from typing import Any, Dict, List, Optional

from app.account_scope import account_key_matches, canonical_account_key
from app.compression_observability import (
    log_compression_warning,
    record_compression_event,
)
from app.logger import logger
from app.model_registry import get_thread_type, is_gemini_model


class ConversationManager:
    """SQLite-backed conversation history manager with layered memory."""

    WINDOW_SIZE = 16  # 16 text = 8 text
    WINDOW_ROUNDS = 8  # 8 text
    SUMMARY_INJECT_LIMIT = 15
    RECALL_LIMIT = 5
    ASSISTANT_EMPTY_PLACEHOLDER = "[assistant_no_visible_content]"

    def __init__(self, db_path: str | None = None):
        self.db_path = str(db_path or os.getenv("DB_PATH", "./data/conversations.db"))
        os.makedirs(os.path.dirname(os.path.abspath(self.db_path)), exist_ok=True)
        self._init_db()

    def _env_flag(self, name: str, default: bool = False) -> bool:
        raw = os.getenv(name)
        if raw is None:
            return default
        return raw.strip().lower() in {"1", "true", "yes", "on"}

    def _get_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        return conn

    def _ensure_column(self, conn: sqlite3.Connection, table: str, column_sql: str) -> None:
        """Ensure column exists while prioritizing SQLite IF NOT EXISTS syntax."""
        try:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column_sql}")
            return
        except sqlite3.OperationalError:
            # Fallback for old SQLite builds without IF NOT EXISTS support.
            column_name = column_sql.split()[0]
            columns = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
            if column_name not in columns:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {column_sql}")

    def _init_db(self) -> None:
        with self._get_conn() as conn:
            cursor = conn.cursor()
            cursor.execute("PRAGMA journal_mode = WAL")
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS conversations (
                    id TEXT PRIMARY KEY,
                    title TEXT,
                    created_at INTEGER,
                    summary TEXT
                )
                """
            )
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    conversation_id TEXT,
                    role TEXT,
                    content TEXT,
                    created_at INTEGER,
                    FOREIGN KEY(conversation_id) REFERENCES conversations(id) ON DELETE CASCADE
                )
                """
            )
            cursor.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_messages_conversation_id
                ON messages(conversation_id, id)
                """
            )
            cursor.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_messages_conversation_role_created
                ON messages(conversation_id, role, created_at DESC, id DESC)
                """
            )
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS compressed_summaries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    conversation_id TEXT NOT NULL,
                    round_index INTEGER NOT NULL,
                    user_content TEXT NOT NULL,
                    assistant_content TEXT NOT NULL,
                    summary TEXT,
                    compress_status TEXT DEFAULT 'pending',
                    created_at INTEGER NOT NULL,
                    FOREIGN KEY(conversation_id) REFERENCES conversations(id) ON DELETE CASCADE
                )
                """
            )
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS full_archive (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    conversation_id TEXT NOT NULL,
                    role TEXT NOT NULL,
                    content TEXT NOT NULL,
                    round_index INTEGER NOT NULL,
                    created_at INTEGER NOT NULL,
                    FOREIGN KEY(conversation_id) REFERENCES conversations(id) ON DELETE CASCADE
                )
                """
            )
            cursor.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_full_archive_unique
                ON full_archive(conversation_id, round_index, role, content)
                """
            )

            # text
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS sliding_window (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    conversation_id TEXT NOT NULL,
                    round_number INTEGER NOT NULL,
                    user_content TEXT NOT NULL,
                    assistant_content TEXT NOT NULL,
                    assistant_thinking TEXT DEFAULT '',
                    compress_status TEXT DEFAULT 'active',
                    created_at INTEGER NOT NULL,
                    FOREIGN KEY(conversation_id) REFERENCES conversations(id) ON DELETE CASCADE
                )
                """
            )
            cursor.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_sliding_window_conv_round
                ON sliding_window(conversation_id, round_number DESC)
                """
            )
            cursor.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_sliding_window_unique
                ON sliding_window(conversation_id, round_number)
                """
            )

            # Keep legacy summary for compatibility but do not write to it anymore.
            self._ensure_column(conn, "conversations", "summary TEXT")
            self._ensure_column(conn, "conversations", "next_round_index INTEGER DEFAULT 0")
            self._ensure_column(conn, "conversations", "compress_failed_at INTEGER")
            self._ensure_column(conn, "conversations", "thread_id TEXT")
            # text thread textNotion text thread text
            # text thread text model text transcripttext thread text
            # text threadtext
            self._ensure_column(conn, "conversations", "thread_model TEXT")
            self._ensure_column(conn, "conversations", "workspace_id TEXT")
            self._ensure_column(conn, "conversations", "teamspace_id TEXT")
            self._ensure_column(conn, "conversations", "user_id TEXT")
            self._ensure_column(conn, "conversations", "profile_name TEXT")
            self._ensure_column(conn, "conversations", "publication_parent_page_id TEXT")
            self._ensure_column(conn, "conversations", "governance_contract_version TEXT")
            # Additive ownership columns observed on some runtime DBs; keep code/schema aligned.
            self._ensure_column(conn, "conversations", "account_key TEXT")
            self._ensure_column(conn, "conversations", "notion_user_id TEXT")
            self._ensure_column(conn, "conversations", "notion_space_id TEXT")
            self._ensure_column(conn, "conversations", "notion_thread_id TEXT")
            self._ensure_column(conn, "conversations", "account_scope TEXT")
            self._ensure_column(conn, "conversations", "account_binding_status TEXT")
            self._ensure_column(conn, "messages", "thinking TEXT")
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS conversation_bindings (
                    binding_id TEXT PRIMARY KEY,
                    bee_id TEXT,
                    hive_id TEXT,
                    lane_id TEXT,
                    assignment_id TEXT,
                    conversation_id TEXT NOT NULL,
                    account_key TEXT NOT NULL,
                    workspace_id TEXT NOT NULL,
                    notion_user_id TEXT,
                    remote_thread_id TEXT NOT NULL,
                    binding_generation INTEGER NOT NULL DEFAULT 1,
                    status TEXT NOT NULL DEFAULT 'active',
                    predecessor_binding_id TEXT,
                    successor_binding_id TEXT,
                    created_at INTEGER NOT NULL,
                    retired_at INTEGER,
                    UNIQUE(account_key, workspace_id, conversation_id, binding_generation),
                    UNIQUE(account_key, workspace_id, remote_thread_id, binding_generation)
                )
                """
            )
            cursor.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_conversation_bindings_active
                ON conversation_bindings(account_key, workspace_id, conversation_id, status, binding_generation DESC)
                """
            )
            cursor.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_conversation_bindings_remote
                ON conversation_bindings(account_key, workspace_id, remote_thread_id, status)
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_conversations_chat_scope
                ON conversations(workspace_id, user_id, created_at DESC)
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_conversations_page_scope
                ON conversations(workspace_id, teamspace_id, created_at DESC)
                """
            )

            # Keep the older workspace/user/thread columns and the newer explicit
            # ownership aliases coherent.  This is additive and never guesses an
            # account when either workspace or user identity is absent.
            conn.execute(
                """
                UPDATE conversations
                SET account_key = COALESCE(
                        NULLIF(account_key, ''),
                        CASE
                          WHEN TRIM(COALESCE(workspace_id,'')) != ''
                           AND TRIM(COALESCE(user_id,'')) != ''
                          THEN workspace_id || ':' || user_id
                          ELSE NULL
                        END
                    ),
                    notion_user_id = COALESCE(NULLIF(notion_user_id,''), NULLIF(user_id,'')),
                    notion_space_id = COALESCE(NULLIF(notion_space_id,''), NULLIF(workspace_id,'')),
                    notion_thread_id = COALESCE(NULLIF(notion_thread_id,''), NULLIF(thread_id,'')),
                    account_scope = COALESCE(
                        NULLIF(account_scope,''),
                        CASE
                          WHEN TRIM(COALESCE(workspace_id,'')) != ''
                           AND TRIM(COALESCE(user_id,'')) != ''
                          THEN workspace_id || ':' || user_id
                          ELSE NULL
                        END
                    ),
                    account_binding_status = CASE
                        WHEN TRIM(COALESCE(workspace_id,'')) != ''
                         AND TRIM(COALESCE(user_id,'')) != ''
                         AND TRIM(COALESCE(thread_id,'')) != '' THEN 'thread_bound'
                        WHEN TRIM(COALESCE(workspace_id,'')) != ''
                         AND TRIM(COALESCE(user_id,'')) != ''
                         AND TRIM(COALESCE(account_binding_status,'')) = '' THEN 'account_bound'
                        ELSE account_binding_status
                    END
                WHERE TRIM(COALESCE(workspace_id,'')) != ''
                   OR TRIM(COALESCE(user_id,'')) != ''
                   OR TRIM(COALESCE(thread_id,'')) != ''
                """
            )

            # Backfill next_round_index for pre-migration conversations that already had history.
            conn.execute(
                """
                UPDATE conversations
                SET next_round_index = (
                    SELECT CAST(COUNT(*) / 2 AS INTEGER)
                    FROM messages
                    WHERE messages.conversation_id = conversations.id
                )
                WHERE COALESCE(next_round_index, 0) = 0
                  AND EXISTS (
                    SELECT 1 FROM messages WHERE messages.conversation_id = conversations.id
                  )
                """
            )
            # Additive migration; older release code safely ignores this table.
            conn.execute(
                """CREATE TABLE IF NOT EXISTS mcp_chat_turn_receipts (
                    request_id TEXT PRIMARY KEY,
                    conversation_id TEXT NOT NULL,
                    prompt_sha256 TEXT NOT NULL,
                    reply_sha256 TEXT NOT NULL,
                    round_index INTEGER NOT NULL,
                    created_at INTEGER NOT NULL,
                    FOREIGN KEY(conversation_id) REFERENCES conversations(id) ON DELETE CASCADE
                )"""
            )
            conn.execute(
                """CREATE INDEX IF NOT EXISTS idx_mcp_chat_turn_receipts_conversation
                   ON mcp_chat_turn_receipts(conversation_id, round_index)"""
            )
            conn.commit()

    def _count_messages(self, conn: sqlite3.Connection, conversation_id: str) -> int:
        row = conn.execute(
            "SELECT COUNT(1) AS cnt FROM messages WHERE conversation_id = ?",
            (conversation_id,),
        ).fetchone()
        return int(row["cnt"]) if row else 0

    def _fetch_recent_messages(
        self,
        conn: sqlite3.Connection,
        conversation_id: str,
        limit: int,
    ) -> List[Dict[str, str]]:
        rows = conn.execute(
            """
            SELECT role, content, COALESCE(thinking, '') AS thinking
            FROM messages
            WHERE conversation_id = ?
            ORDER BY created_at DESC, id DESC
            LIMIT ?
            """,
            (conversation_id, limit),
        ).fetchall()
        messages = [
            {
                "role": str(r["role"] or ""),
                "content": str(r["content"] or ""),
                "thinking": str(r["thinking"] or ""),
            }
            for r in rows
        ]
        messages.reverse()
        return messages

    def _build_assistant_memory_text(self, content: str, thinking: str) -> str:
        """Build a stable assistant text for memory pairing/compression."""
        content_text = str(content or "")
        if content_text.strip():
            return content_text

        thinking_text = str(thinking or "").strip()
        if not thinking_text:
            return self.ASSISTANT_EMPTY_PLACEHOLDER

        compact = re.sub(r"\s+", " ", thinking_text)
        if len(compact) > 180:
            compact = compact[:180].rstrip() + "..."
        return f"[assistant_thinking_only] {compact}"

    def _normalize_window_messages(self, messages: List[Dict[str, str]]) -> List[Dict[str, str]]:
        """
        text user → assistant text

        text
        text AI text

        text
        1. text user/assistant text
        2. text user → assistant text
        3. text user text assistant text
        """
        # text
        normalized: List[Dict[str, str]] = []
        for msg in messages:
            role = msg.get("role", "")
            content = str(msg.get("content", "") or "")
            thinking = str(msg.get("thinking", "") or "")
            if role not in {"user", "assistant"}:
                continue

            if role == "user":
                if not content.strip():
                    continue
                normalized.append({"role": role, "content": content, "thinking": ""})
                continue

            # assistant: keep pair continuity even if visible content is empty.
            normalized.append(
                {
                    "role": role,
                    "content": self._build_assistant_memory_text(content, thinking),
                    "thinking": thinking,
                }
            )

        # text user → assistant
        paired: List[Dict[str, str]] = []
        i = 0
        while i < len(normalized):
            # text user → assistant text
            if i + 1 < len(normalized):
                current = normalized[i]
                next_msg = normalized[i + 1]
                if current["role"] == "user" and next_msg["role"] == "assistant":
                    paired.extend([current, next_msg])
                    i += 2
                    continue

            # text
            i += 1

        # text transcript text assistant text user prompttext
        while paired and paired[-1]["role"] != "assistant":
            paired.pop()

        return paired

    def _archive_message(
        self,
        conn: sqlite3.Connection,
        conversation_id: str,
        role: str,
        content: str,
        round_index: int,
        created_at: int,
    ) -> None:
        conn.execute(
            """
            INSERT OR IGNORE INTO full_archive (
                conversation_id, role, content, round_index, created_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (conversation_id, role, content, round_index, created_at),
        )

    def _build_dialog_block(
        self,
        role: str,
        content: str,
        notion_client: Any,
        *,
        gemini_mode: bool = False,
    ) -> Dict[str, Any]:
        if role == "assistant" and gemini_mode:
            return {
                "id": str(uuid.uuid4()),
                "type": "agent-inference",
                "value": [{"type": "text", "content": content}],
            }

        block: Dict[str, Any] = {
            "id": str(uuid.uuid4()),
            "type": role,
            "value": [[content]],
        }
        if role == "user":
            block["userId"] = notion_client.user_id
        return block

    def _build_config_block(self, model_name: str, *, gemini_mode: bool = False) -> Dict[str, Any]:
        thread_type = get_thread_type(model_name)
        if gemini_mode:
            return {
                "id": str(uuid.uuid4()),
                "type": "config",
                "value": {
                    "type": thread_type,
                    "model": model_name,
                    "modelFromUser": True,
                    "useWebSearch": True,
                    "isCustomAgent": False,
                    "enableAgentAutomations": False,
                    "enableAgentIntegrations": False,
                    "enableBackgroundAgents": False,
                    "enableCodegenIntegration": False,
                    "enableCustomAgents": False,
                    "enableExperimentalIntegrations": False,
                    "enableLinkedDatabases": False,
                    "enableAgentViewVersionHistoryTool": False,
                    "enableDatabaseAgents": False,
                    "enableAgentComments": False,
                    "enableAgentForms": False,
                    "enableAgentMakesFormulas": False,
                    "enableUserSessionContext": False,
                    "searchScopes": [{"type": "everything"}],
                },
            }
        return {
            "id": str(uuid.uuid4()),
            "type": "config",
            "value": {
                "type": thread_type,
                "model": model_name,
                "modelFromUser": True,
                "useWebSearch": True,
                "useReadOnlyMode": False,
                "writerMode": False,
                "isCustomAgent": False,
                "isCustomAgentBuilder": False,
                "useCustomAgentDraft": False,
                "use_draft_actor_pointer": False,
                "enableAgentAutomations": True,
                "enableAgentIntegrations": True,
                "enableCustomAgents": True,
                "enableAgentDiffs": True,
                "enableAgentCreateDbTemplate": True,
                "enableCsvAttachmentSupport": True,
                "enableDatabaseAgents": self._env_flag("NOTION_ENABLE_DATABASE_AGENTS", default=True),
                "enableAgentThreadTools": self._env_flag("NOTION_ENABLE_DATABASE_AGENTS", default=True),
                "enableRunAgentTool": self._env_flag("NOTION_ENABLE_DATABASE_AGENTS", default=True),
                "enableAgentDashboards": False,
                "enableAgentCardCustomization": True,
                "enableSystemPromptAsPage": False,
                "enableUserSessionContext": False,
                "enableCreateAndRunThread": True,
                "enableAgentGenerateImage": False,
                "enableSpeculativeSearch": False,
                "enableUpdatePageV2Tool": True,
                "enableUpdatePageAutofixer": True,
                "enableUpdatePageMarkdownTree": False,
                "enableUpdatePageOrderUpdates": True,
                "enableAgentSupportPropertyReorder": True,
                "enableAgentVerification": False,
                "useServerUndo": True,
                "databaseAgentConfigMode": False,
                "isOnboardingAgent": False,
                "availableConnectors": [],
                "customConnectorNames": [],
                "searchScopes": [{"type": "everything"}],
                "useSearchToolV2": False,
                "useRulePrioritization": False,
                "enableExperimentalIntegrations": False,
                "enableAgentViewNotificationsTool": False,
                "enableScriptAgent": self._env_flag("NOTION_ENABLE_SCRIPT_AGENT", default=True),
                "enableScriptAgentAdvanced": self._env_flag("NOTION_ENABLE_SCRIPT_AGENT", default=True),
                "enableScriptAgentSlack": self._env_flag("NOTION_ENABLE_SCRIPT_AGENT", default=True),
                "enableScriptAgentMcpServers": self._env_flag("NOTION_ENABLE_SCRIPT_AGENT", default=True),
                "enableScriptAgentMail": self._env_flag("NOTION_ENABLE_SCRIPT_AGENT", default=True),
                "enableScriptAgentCalendar": self._env_flag("NOTION_ENABLE_SCRIPT_AGENT", default=True),
                "enableScriptAgentCustomAgentTools": self._env_flag("NOTION_ENABLE_SCRIPT_AGENT", default=True),
                "enableScriptAgentSearchConnectorsInCustomAgent": self._env_flag("NOTION_ENABLE_SCRIPT_AGENT", default=True),
                "enableScriptAgentGoogleDriveInCustomAgent": self._env_flag("NOTION_ENABLE_SCRIPT_AGENT", default=True),
                "enableQueryCalendar": False,
                "enableQueryMail": False,
                "enableMailExplicitToolCalls": True,
            },
        }

    def _build_context_block(
        self,
        notion_client: Any,
        *,
        gemini_mode: bool = False,
        context_page_id: str = "",
    ) -> Dict[str, Any]:
        surface = "ai_module" if gemini_mode else "workflows"
        context_value = {
            "timezone": getattr(notion_client, "timezone", "America/Chicago"),
            "userName": notion_client.user_name,
            "userId": notion_client.user_id,
            "userEmail": notion_client.user_email,
            "spaceName": "Notion",
            "spaceId": notion_client.space_id,
            "spaceViewId": notion_client.space_view_id,
            "currentDatetime": datetime.datetime.now().astimezone().isoformat(),
            "surface": surface,
            "agentName": notion_client.user_name,
        }
        resolved_page_id = str(
            context_page_id or getattr(notion_client, "context_page_id", "") or ""
        ).strip()
        if resolved_page_id:
            context_value["contextPageId"] = resolved_page_id
            context_value["context_page_id"] = resolved_page_id
        return {
            "id": str(uuid.uuid4()),
            "type": "context",
            "value": context_value,
        }

    def _fetch_recent_done_summaries(self, conn: sqlite3.Connection, conversation_id: str) -> List[str]:
        rows = conn.execute(
            """
            SELECT summary
            FROM compressed_summaries
            WHERE conversation_id = ?
              AND compress_status = 'done'
              AND COALESCE(summary, '') <> ''
            ORDER BY round_index DESC
            LIMIT ?
            """,
            (conversation_id, self.SUMMARY_INJECT_LIMIT),
        ).fetchall()
        logger.info(
            "Loaded done compressed summaries for transcript injection",
            extra={
                "request_info": {
                    "event": "memory_summary_query_done",
                    "conversation_id": conversation_id,
                    "compress_status": "done",
                    "row_count": len(rows),
                }
            },
        )

        summaries: List[str] = []
        for row in rows:
            summary = str(row["summary"] or "").strip()
            if summary:
                summaries.append(summary)

        summaries.reverse()
        logger.info(
            "Prepared summary injection payload",
            extra={
                "request_info": {
                    "event": "memory_summary_payload_ready",
                    "conversation_id": conversation_id,
                    "summary_count": len(summaries),
                }
            },
        )
        return summaries

    def _has_failed_compression(self, conn: sqlite3.Connection, conversation_id: str) -> bool:
        row = conn.execute(
            """
            SELECT 1
            FROM compressed_summaries
            WHERE conversation_id = ?
              AND compress_status = 'failed'
            LIMIT 1
            """,
            (conversation_id,),
        ).fetchone()
        return row is not None

    def _search_recall_round_indices(
        self,
        conn: sqlite3.Connection,
        conversation_id: str,
        query: str,
    ) -> List[int]:
        keyword = (query or "").strip()
        if not keyword:
            return []

        like_pattern = f"%{keyword}%"
        rows = conn.execute(
            """
            SELECT round_index
            FROM compressed_summaries
            WHERE conversation_id = ?
              AND (
                  user_content LIKE ?
                  OR assistant_content LIKE ?
                  OR COALESCE(summary, '') LIKE ?
              )
            ORDER BY
              CASE
                WHEN COALESCE(summary, '') LIKE ? THEN 0
                WHEN user_content LIKE ? THEN 1
                ELSE 2
              END,
              round_index DESC
            LIMIT ?
            """,
            (
                conversation_id,
                like_pattern,
                like_pattern,
                like_pattern,
                like_pattern,
                like_pattern,
                self.RECALL_LIMIT,
            ),
        ).fetchall()

        return sorted({int(row["round_index"]) for row in rows})

    def _format_recalled_archive(
        self,
        conn: sqlite3.Connection,
        conversation_id: str,
        round_indices: List[int],
    ) -> str:
        if not round_indices:
            return ""

        placeholders = ",".join(["?"] * len(round_indices))
        rows = conn.execute(
            f"""
            SELECT round_index, role, content
            FROM full_archive
            WHERE conversation_id = ?
              AND round_index IN ({placeholders})
            ORDER BY round_index ASC, id ASC
            """,
            [conversation_id, *round_indices],
        ).fetchall()

        if not rows:
            return ""

        grouped: Dict[int, List[sqlite3.Row]] = {}
        for row in rows:
            grouped.setdefault(int(row["round_index"]), []).append(row)

        role_map = {"user": "text", "assistant": "AI", "system": "text"}
        lines: List[str] = []
        for round_index in sorted(grouped.keys()):
            lines.append(f"[text {round_index + 1} text]")
            for row in grouped[round_index]:
                label = role_map.get(str(row["role"]), str(row["role"]))
                lines.append(f"{label}text{row['content']}")
            lines.append("")
        return "\n".join(lines).strip()

    def new_conversation(
        self,
        title: Optional[str] = None,
        conversation_id: Optional[str] = None,
        *,
        workspace_id: str = "",
        teamspace_id: str = "",
        user_id: str = "",
        profile_name: str = "",
        publication_parent_page_id: str = "",
        governance_contract_version: str = "",
    ) -> str:
        conv_id = str(conversation_id or "").strip() or str(uuid.uuid4())
        created_at = int(datetime.datetime.now().timestamp())
        clean_title = " ".join(str(title or "").split()).strip() or "New Chat"
        clean_workspace = str(workspace_id or "").strip()
        clean_user = str(user_id or "").strip()
        account_key = (
            canonical_account_key(clean_workspace, clean_user)
            if clean_workspace and clean_user
            else ""
        )
        with self._get_conn() as conn:
            conn.execute(
                """
                INSERT INTO conversations (
                    id, title, created_at, next_round_index,
                    workspace_id, teamspace_id, user_id, profile_name,
                    publication_parent_page_id, governance_contract_version,
                    account_key, notion_user_id, notion_space_id, account_scope,
                    account_binding_status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    conv_id,
                    clean_title,
                    created_at,
                    0,
                    clean_workspace,
                    str(teamspace_id or "").strip(),
                    clean_user,
                    str(profile_name or "").strip(),
                    str(publication_parent_page_id or "").strip(),
                    str(governance_contract_version or "").strip(),
                    account_key or None,
                    clean_user or None,
                    clean_workspace or None,
                    account_key or None,
                    "account_bound" if account_key else None,
                ),
            )
            conn.commit()
        logger.info(
            "Conversation created",
            extra={
                "request_info": {
                    "event": "conversation_created",
                    "conversation_id": conv_id,
                    "workspace_id": str(workspace_id or "").strip(),
                    "user_id": str(user_id or "").strip(),
                }
            },
        )
        return conv_id

    def get_conversation_title(self, conversation_id: str) -> Optional[str]:
        with self._get_conn() as conn:
            row = conn.execute(
                "SELECT title FROM conversations WHERE id = ?",
                (conversation_id,),
            ).fetchone()
            return row["title"] if row and row["title"] else None

    def set_conversation_title(self, conversation_id: str, title: str) -> None:
        clean_title = " ".join(str(title or "").split()).strip()
        if not clean_title:
            return
        with self._get_conn() as conn:
            conn.execute(
                "UPDATE conversations SET title = ? WHERE id = ?",
                (clean_title, conversation_id),
            )
            conn.commit()

    @staticmethod
    def _normalized_scope_id(value: str) -> str:
        return str(value or "").strip().replace("-", "").casefold()

    def get_conversation_scope(self, conversation_id: str) -> dict[str, str]:
        with self._get_conn() as conn:
            row = conn.execute(
                """
                SELECT workspace_id, teamspace_id, user_id, profile_name,
                       publication_parent_page_id, governance_contract_version,
                       thread_id
                FROM conversations WHERE id = ?
                """,
                (conversation_id,),
            ).fetchone()
        if not row:
            raise ValueError(f"Conversation ID '{conversation_id}' does not exist.")
        return {
            "workspace_id": str(row["workspace_id"] or ""),
            "teamspace_id": str(row["teamspace_id"] or ""),
            "user_id": str(row["user_id"] or ""),
            "profile_name": str(row["profile_name"] or ""),
            "publication_parent_page_id": str(
                row["publication_parent_page_id"] or ""
            ),
            "governance_contract_version": str(
                row["governance_contract_version"] or ""
            ),
            "thread_id": str(row["thread_id"] or ""),
        }

    def bind_conversation_scope(
        self,
        conversation_id: str,
        *,
        workspace_id: str,
        teamspace_id: str,
        user_id: str,
        profile_name: str = "",
        publication_parent_page_id: str = "",
        governance_contract_version: str = "",
    ) -> dict[str, str]:
        """Bind an unbound chat or verify its immutable workspace/account identity."""
        workspace_id = str(workspace_id or "").strip()
        user_id = str(user_id or "").strip()
        if not workspace_id or not user_id:
            raise ValueError("workspace_id and user_id are required for chat scope")
        with self._get_conn() as conn:
            row = conn.execute(
                """
                SELECT workspace_id, user_id, thread_id
                FROM conversations WHERE id = ?
                """,
                (conversation_id,),
            ).fetchone()
            if not row:
                raise ValueError(f"Conversation ID '{conversation_id}' does not exist.")
            existing_workspace = str(row["workspace_id"] or "").strip()
            existing_user = str(row["user_id"] or "").strip()
            thread_id = str(row["thread_id"] or "").strip()
            if existing_workspace or existing_user:
                if (
                    self._normalized_scope_id(existing_workspace)
                    != self._normalized_scope_id(workspace_id)
                    or self._normalized_scope_id(existing_user)
                    != self._normalized_scope_id(user_id)
                ):
                    raise ValueError(
                        "Conversation is bound to a different Notion workspace/account pair"
                    )
            elif thread_id:
                raise ValueError(
                    "Legacy persistent conversation has no workspace/account binding; "
                    "fork it into a new chat instead of guessing its identity"
                )
            account_key = canonical_account_key(workspace_id, user_id)
            conn.execute(
                """
                UPDATE conversations
                SET workspace_id = ?, teamspace_id = ?, user_id = ?, profile_name = ?,
                    publication_parent_page_id = ?, governance_contract_version = ?,
                    account_key = ?, notion_user_id = ?, notion_space_id = ?,
                    account_scope = ?, account_binding_status = CASE
                        WHEN TRIM(COALESCE(thread_id,'')) != '' THEN 'thread_bound'
                        ELSE 'account_bound'
                    END
                WHERE id = ?
                """,
                (
                    workspace_id,
                    str(teamspace_id or "").strip(),
                    user_id,
                    str(profile_name or "").strip(),
                    str(publication_parent_page_id or "").strip(),
                    str(governance_contract_version or "").strip(),
                    account_key,
                    user_id,
                    workspace_id,
                    account_key,
                    conversation_id,
                ),
            )
            conn.commit()
        return self.get_conversation_scope(conversation_id)

    def get_conversation_thread_id(self, conversation_id: str) -> Optional[str]:
        """text Notion thread_id"""
        with self._get_conn() as conn:
            row = conn.execute(
                "SELECT thread_id FROM conversations WHERE id = ?",
                (conversation_id,),
            ).fetchone()
            return row["thread_id"] if row and row["thread_id"] else None

    def get_conversation_thread_model(self, conversation_id: str) -> Optional[str]:
        """text thread text"""
        with self._get_conn() as conn:
            row = conn.execute(
                "SELECT thread_model FROM conversations WHERE id = ?",
                (conversation_id,),
            ).fetchone()
            return row["thread_model"] if row and row["thread_model"] else None

    def clear_conversation_thread(self, conversation_id: str) -> None:
        """text thread_id text thread_modeltext Notion threadtext"""
        with self._get_conn() as conn:
            now = int(datetime.datetime.now(datetime.timezone.utc).timestamp())
            conn.execute(
                """
                UPDATE conversation_bindings
                SET status='retired', retired_at=COALESCE(retired_at, ?)
                WHERE conversation_id=? AND status='active'
                """,
                (now, conversation_id),
            )
            conn.execute(
                """UPDATE conversations
                   SET thread_id = NULL, thread_model = NULL, notion_thread_id = NULL,
                       account_binding_status = CASE
                         WHEN TRIM(COALESCE(account_key,'')) != '' THEN 'account_bound'
                         ELSE NULL
                       END
                   WHERE id = ?""",
                (conversation_id,),
            )
            conn.commit()
            logger.info(
                "Cleared thread binding for conversation",
                extra={
                    "request_info": {
                        "event": "thread_binding_cleared",
                        "conversation_id": conversation_id,
                    }
                },
            )

    def set_conversation_thread_id(
        self,
        conversation_id: str,
        thread_id: str,
        model_name: Optional[str] = None,
    ) -> None:
        """text Notion thread_id text"""
        resolved_thread = str(thread_id or "").strip()
        if not resolved_thread:
            raise ValueError("thread_id is required")
        with self._get_conn() as conn:
            scope = conn.execute(
                """SELECT workspace_id, user_id, account_key
                   FROM conversations WHERE id=?""",
                (conversation_id,),
            ).fetchone()
            if scope is None:
                raise ValueError(f"Conversation ID '{conversation_id}' does not exist.")
            workspace_id = str(scope["workspace_id"] or "").strip()
            user_id = str(scope["user_id"] or "").strip()
            account_key = str(scope["account_key"] or "").strip()
            if workspace_id and user_id and not account_key:
                account_key = canonical_account_key(workspace_id, user_id)
            if model_name is not None:
                conn.execute(
                    """UPDATE conversations
                       SET thread_id=?, thread_model=?, notion_thread_id=?,
                           account_key=COALESCE(NULLIF(account_key,''), ?),
                           notion_user_id=COALESCE(NULLIF(notion_user_id,''), NULLIF(user_id,'')),
                           notion_space_id=COALESCE(NULLIF(notion_space_id,''), NULLIF(workspace_id,'')),
                           account_scope=COALESCE(NULLIF(account_scope,''), ?),
                           account_binding_status='thread_bound'
                       WHERE id=?""",
                    (resolved_thread, model_name, resolved_thread, account_key or None, account_key or None, conversation_id),
                )
            else:
                conn.execute(
                    """UPDATE conversations
                       SET thread_id=?, notion_thread_id=?,
                           account_key=COALESCE(NULLIF(account_key,''), ?),
                           notion_user_id=COALESCE(NULLIF(notion_user_id,''), NULLIF(user_id,'')),
                           notion_space_id=COALESCE(NULLIF(notion_space_id,''), NULLIF(workspace_id,'')),
                           account_scope=COALESCE(NULLIF(account_scope,''), ?),
                           account_binding_status='thread_bound'
                       WHERE id=?""",
                    (resolved_thread, resolved_thread, account_key or None, account_key or None, conversation_id),
                )
            if account_key and workspace_id:
                active = conn.execute(
                    """SELECT binding_id, remote_thread_id
                       FROM conversation_bindings
                       WHERE account_key=? AND workspace_id=? AND conversation_id=? AND status='active'
                       ORDER BY binding_generation DESC LIMIT 1""",
                    (account_key, workspace_id, conversation_id),
                ).fetchone()
                if active is not None and str(active["remote_thread_id"] or "") != resolved_thread:
                    raise ValueError(
                        "Conversation already has a different active Notion thread binding; "
                        "retire it before replacing the remote thread"
                    )
                if active is None:
                    generation_row = conn.execute(
                        """SELECT COALESCE(MAX(binding_generation),0)
                           FROM conversation_bindings
                           WHERE account_key=? AND workspace_id=? AND conversation_id=?""",
                        (account_key, workspace_id, conversation_id),
                    ).fetchone()
                    generation = int(generation_row[0] or 0) + 1
                    conn.execute(
                        """INSERT INTO conversation_bindings(
                             binding_id, conversation_id, account_key, workspace_id,
                             notion_user_id, remote_thread_id, binding_generation,
                             status, created_at
                           ) VALUES(?,?,?,?,?,?,?,'active',?)""",
                        (
                            str(uuid.uuid4()),
                            conversation_id,
                            account_key,
                            workspace_id,
                            user_id or None,
                            resolved_thread,
                            generation,
                            int(datetime.datetime.now(datetime.timezone.utc).timestamp()),
                        ),
                    )
            conn.commit()
            logger.info(
                "Saved thread_id for conversation",
                extra={
                    "request_info": {
                        "event": "thread_id_saved",
                        "conversation_id": conversation_id,
                        "thread_id": resolved_thread,
                        "thread_model": model_name,
                    }
                },
            )

    def create_conversation_binding(
        self,
        *,
        conversation_id: str,
        account_key: str,
        workspace_id: str,
        remote_thread_id: str,
        bee_id: str | None = None,
        hive_id: str | None = None,
        lane_id: str | None = None,
        assignment_id: str | None = None,
        notion_user_id: str | None = None,
        predecessor_binding_id: str | None = None,
        binding_id: str | None = None,
    ) -> dict[str, Any]:
        """Create an immutable-generation Bee/conversation -> Notion thread binding.

        Ownership is (account_key, workspace_id, conversation/remote_thread) + generation.
        A bare remote_thread_id is never treated as a unique ownership key.
        """
        account = str(account_key or "").strip()
        workspace = str(workspace_id or "").strip()
        conversation = str(conversation_id or "").strip()
        remote_thread = str(remote_thread_id or "").strip()
        if not account or not workspace or not conversation or not remote_thread:
            raise ValueError(
                "account_key, workspace_id, conversation_id, and remote_thread_id are required"
            )
        now = int(datetime.datetime.now(datetime.timezone.utc).timestamp())
        with self._get_conn() as conn:
            row = conn.execute(
                """
                SELECT COALESCE(MAX(binding_generation), 0) AS max_gen
                FROM conversation_bindings
                WHERE account_key=? AND workspace_id=? AND conversation_id=?
                """,
                (account, workspace, conversation),
            ).fetchone()
            generation = int(row["max_gen"] or 0) + 1
            active = conn.execute(
                """
                SELECT binding_id FROM conversation_bindings
                WHERE account_key=? AND workspace_id=? AND conversation_id=? AND status='active'
                """,
                (account, workspace, conversation),
            ).fetchone()
            if active is not None:
                raise ValueError(
                    "conversation already has an active binding; retire it before creating a successor"
                )
            resolved_binding_id = str(binding_id or uuid.uuid4())
            conn.execute(
                """
                INSERT INTO conversation_bindings(
                  binding_id, bee_id, hive_id, lane_id, assignment_id, conversation_id,
                  account_key, workspace_id, notion_user_id, remote_thread_id,
                  binding_generation, status, predecessor_binding_id, successor_binding_id,
                  created_at, retired_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,'active',?,NULL,?,NULL)
                """,
                (
                    resolved_binding_id,
                    bee_id,
                    hive_id,
                    lane_id,
                    assignment_id,
                    conversation,
                    account,
                    workspace,
                    notion_user_id,
                    remote_thread,
                    generation,
                    predecessor_binding_id,
                    now,
                ),
            )
            if predecessor_binding_id:
                conn.execute(
                    """
                    UPDATE conversation_bindings
                    SET successor_binding_id=?
                    WHERE binding_id=? AND account_key=? AND workspace_id=?
                    """,
                    (resolved_binding_id, predecessor_binding_id, account, workspace),
                )
            conn.commit()
            created = conn.execute(
                "SELECT * FROM conversation_bindings WHERE binding_id=?",
                (resolved_binding_id,),
            ).fetchone()
            return dict(created) if created else {"binding_id": resolved_binding_id}

    def get_active_conversation_binding(
        self,
        *,
        conversation_id: str,
        account_key: str,
        workspace_id: str,
    ) -> dict[str, Any] | None:
        with self._get_conn() as conn:
            row = conn.execute(
                """
                SELECT * FROM conversation_bindings
                WHERE account_key=? AND workspace_id=? AND conversation_id=? AND status='active'
                ORDER BY binding_generation DESC
                LIMIT 1
                """,
                (str(account_key), str(workspace_id), str(conversation_id)),
            ).fetchone()
            return dict(row) if row else None

    def retire_conversation_binding(
        self,
        binding_id: str,
        *,
        account_key: str,
        workspace_id: str,
        successor_binding_id: str | None = None,
    ) -> dict[str, Any] | None:
        now = int(datetime.datetime.now(datetime.timezone.utc).timestamp())
        with self._get_conn() as conn:
            conn.execute(
                """
                UPDATE conversation_bindings
                SET status='retired', retired_at=?, successor_binding_id=COALESCE(?, successor_binding_id)
                WHERE binding_id=? AND account_key=? AND workspace_id=? AND status='active'
                """,
                (now, successor_binding_id, binding_id, account_key, workspace_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT * FROM conversation_bindings WHERE binding_id=?",
                (binding_id,),
            ).fetchone()
            return dict(row) if row else None

    def conversation_exists(self, conversation_id: str) -> bool:
        if not conversation_id:
            return False
        with self._get_conn() as conn:
            row = conn.execute(
                "SELECT 1 FROM conversations WHERE id = ?",
                (conversation_id,),
            ).fetchone()
            return row is not None

    def add_message(self, conversation_id: str, role: str, content: str, thinking: str = "") -> None:
        """
        Append a single message.

        Compatibility note:
        - No compression is triggered here.
        - next_round_index increments only when an assistant message follows a user message.
        """
        if role not in {"user", "assistant", "system"}:
            raise ValueError(f"Invalid role: {role}")

        with self._get_conn() as conn:
            conv_row = conn.execute(
                "SELECT id, next_round_index FROM conversations WHERE id = ?",
                (conversation_id,),
            ).fetchone()
            if not conv_row:
                raise ValueError(f"Conversation ID '{conversation_id}' does not exist.")

            next_round_index = int(conv_row["next_round_index"] or 0)
            round_index = next_round_index

            previous = conn.execute(
                """
                SELECT role
                FROM messages
                WHERE conversation_id = ?
                ORDER BY created_at DESC, id DESC
                LIMIT 1
                """,
                (conversation_id,),
            ).fetchone()
            previous_role = previous["role"] if previous else None

            created_at = int(datetime.datetime.now().timestamp())

            # text
            # textrole + contenttext
            last_message = conn.execute(
                """
                SELECT role, content
                FROM messages
                WHERE conversation_id = ?
                ORDER BY created_at DESC, id DESC
                LIMIT 1
                """,
                (conversation_id,),
            ).fetchone()

            if last_message and str(last_message["role"]) == role and str(last_message["content"]) == content:
                logger.debug(
                    "Duplicate message detected, skipping insertion",
                    extra={
                        "request_info": {
                            "event": "conversation_duplicate_message_skipped",
                            "conversation_id": conversation_id,
                            "role": role,
                            "content_length": len(content),
                        }
                    },
                )
                return

            archive_text = (
                self._build_assistant_memory_text(content, thinking)
                if role == "assistant"
                else content
            )
            conn.execute(
                """
                INSERT INTO messages (conversation_id, role, content, thinking, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (conversation_id, role, content, thinking, created_at),
            )
            self._archive_message(conn, conversation_id, role, archive_text, round_index, created_at)

            if role == "assistant" and previous_role == "user":
                conn.execute(
                    "UPDATE conversations SET next_round_index = ? WHERE id = ?",
                    (next_round_index + 1, conversation_id),
                )

            conn.commit()

    def persist_round(
        self,
        conversation_id: str,
        user_prompt: str,
        assistant_reply: str,
        assistant_thinking: str = "",
        *,
        request_id: str | None = None,
        expected_baseline_message_id: int | None = None,
        expected_remote_thread_id: str | None = None,
        require_bound_scope: bool = False,
    ) -> int:
        """
        Persist one complete user/assistant turn and advance round index.
        text

        Returns:
            int: textround_indextext
        """
        with self._get_conn() as conn:
            # Reserve the next round index and persist the complete turn under
            # one SQLite writer transaction. BEGIN IMMEDIATE prevents two
            # processes from reading the same next_round_index before either
            # increments it.
            conn.execute("BEGIN IMMEDIATE")
            request_key = str(request_id or "").strip()
            prompt_hash = hashlib.sha256(user_prompt.encode("utf-8")).hexdigest()
            reply_hash = hashlib.sha256(assistant_reply.encode("utf-8")).hexdigest()
            conv_row = conn.execute(
                """SELECT id, next_round_index, COALESCE(thread_id, '') AS thread_id,
                          COALESCE(account_key, '') AS account_key,
                          COALESCE(workspace_id, '') AS workspace_id,
                          COALESCE(user_id, '') AS user_id
                   FROM conversations WHERE id = ?""",
                (conversation_id,),
            ).fetchone()
            if not conv_row:
                raise ValueError(f"Conversation ID '{conversation_id}' does not exist.")
            if require_bound_scope and not all(
                str(conv_row[field] or '').strip()
                for field in ('account_key', 'workspace_id', 'user_id')
            ):
                raise ValueError('Conversation account binding is missing')
            if require_bound_scope and not account_key_matches(
                conv_row['account_key'],
                workspace_id=conv_row['workspace_id'],
                user_id=conv_row['user_id'],
            ):
                raise ValueError('Conversation account binding is inconsistent')
            if expected_remote_thread_id is not None:
                stored_thread = str(conv_row['thread_id'] or '').strip()
                supplied_thread = str(expected_remote_thread_id or '').strip()
                if require_bound_scope and not supplied_thread:
                    raise ValueError('Conversation authoritative remote thread is missing')
                if stored_thread and supplied_thread != stored_thread:
                    raise ValueError('Conversation remote thread binding mismatch')
            # A repeated receipt may skip the checkpoint only after all
            # current account and native-thread authorization gates pass.
            if request_key:
                existing_receipt = conn.execute(
                    """SELECT conversation_id, prompt_sha256, reply_sha256, round_index
                    FROM mcp_chat_turn_receipts WHERE request_id=?""",
                    (request_key,),
                ).fetchone()
                if existing_receipt:
                    if (existing_receipt["conversation_id"] != conversation_id
                        or existing_receipt["prompt_sha256"] != prompt_hash
                        or existing_receipt["reply_sha256"] != reply_hash):
                        raise ValueError("Chat request_id already belongs to a different turn")
                    if require_bound_scope and not str(conv_row['thread_id'] or '').strip():
                        # The receipt schema predates native-thread provenance.
                        # Never guess which remote thread an orphaned receipt owns.
                        raise ValueError('Conversation receipt lacks native thread binding')
                    return int(existing_receipt["round_index"])
            if (
                require_bound_scope and expected_remote_thread_id is not None
                and not stored_thread and supplied_thread
            ):
                # First native association and the checkpoint/turn are one
                # SQLite transaction, including rollback on any later error.
                conn.execute(
                    """UPDATE conversations
                       SET thread_id=?, account_binding_status='thread_bound'
                       WHERE id=? AND COALESCE(thread_id, '')=''""",
                    (supplied_thread, conversation_id),
                )
            if expected_baseline_message_id is not None:
                latest = conn.execute(
                    'SELECT COALESCE(MAX(id),0) FROM messages WHERE conversation_id=?',
                    (conversation_id,),
                ).fetchone()
                latest_id = int(latest[0] or 0) if latest else 0
                if latest_id != max(0, int(expected_baseline_message_id)):
                    raise ValueError('Conversation message checkpoint conflict')

            round_index = int(conv_row["next_round_index"] or 0)
            created_at = int(datetime.datetime.now().timestamp())

            # text messages text
            conn.execute(
                """
                INSERT INTO messages (conversation_id, role, content, thinking, created_at)
                VALUES (?, 'user', ?, '', ?)
                """,
                (conversation_id, user_prompt, created_at),
            )
            conn.execute(
                """
                INSERT INTO messages (conversation_id, role, content, thinking, created_at)
                VALUES (?, 'assistant', ?, ?, ?)
                """,
                (conversation_id, assistant_reply, assistant_thinking, created_at),
            )

            assistant_memory_text = self._build_assistant_memory_text(assistant_reply, assistant_thinking)
            self._archive_message(conn, conversation_id, "user", user_prompt, round_index, created_at)
            self._archive_message(
                conn,
                conversation_id,
                "assistant",
                assistant_memory_text,
                round_index,
                created_at,
            )

            # text UPSERT text
            conn.execute(
                """
                INSERT INTO sliding_window (
                    conversation_id, round_number, user_content,
                    assistant_content, assistant_thinking, compress_status, created_at
                ) VALUES (?, ?, ?, ?, ?, 'active', ?)
                ON CONFLICT(conversation_id, round_number) DO UPDATE SET
                    user_content = excluded.user_content,
                    assistant_content = excluded.assistant_content,
                    assistant_thinking = excluded.assistant_thinking,
                    compress_status = 'active'
                """,
                (
                    conversation_id,
                    round_index,
                    user_prompt,
                    assistant_reply,
                    assistant_thinking,
                    created_at,
                ),
            )

            conn.execute(
                "UPDATE conversations SET next_round_index = ? WHERE id = ?",
                (round_index + 1, conversation_id),
            )
            if request_key:
                conn.execute(
                    """INSERT INTO mcp_chat_turn_receipts
                    (request_id, conversation_id, prompt_sha256, reply_sha256,
                     round_index, created_at) VALUES (?, ?, ?, ?, ?, ?)""",
                    (request_key, conversation_id, prompt_hash, reply_hash, round_index, created_at),
                )
            conn.commit()

        return round_index

    # ==================== text ====================

    def update_sliding_window(
        self,
        conversation_id: str,
        round_number: int,
        user_content: str,
        assistant_content: str,
        assistant_thinking: str = "",
    ) -> None:
        """
        text sliding_window text
        text UPSERT text
        text full_archivetext persist_round text
        """
        created_at = int(datetime.datetime.now().timestamp())
        with self._get_conn() as conn:
            conn.execute(
                """
                INSERT INTO sliding_window (
                    conversation_id, round_number, user_content,
                    assistant_content, assistant_thinking, compress_status, created_at
                ) VALUES (?, ?, ?, ?, ?, 'active', ?)
                ON CONFLICT(conversation_id, round_number) DO UPDATE SET
                    user_content = excluded.user_content,
                    assistant_content = excluded.assistant_content,
                    assistant_thinking = excluded.assistant_thinking,
                    compress_status = 'active'
                """,
                (
                    conversation_id,
                    round_number,
                    user_content,
                    assistant_content,
                    assistant_thinking,
                    created_at,
                ),
            )
            conn.commit()
            logger.info(
                "Sliding window updated",
                extra={
                    "request_info": {
                        "event": "sliding_window_updated",
                        "conversation_id": conversation_id,
                        "round_number": round_number,
                    }
                },
            )

    def get_sliding_window(
        self,
        conn: sqlite3.Connection,
        conversation_id: str,
        limit_rounds: Optional[int] = None,
    ) -> List[Dict[str, str]]:
        """
        text N text round_number text
        text user + assistanttext _normalize_window_messages()text
        """
        if limit_rounds is None:
            limit_rounds = self.WINDOW_ROUNDS

        rows = conn.execute(
            """
            SELECT round_number, user_content, assistant_content, assistant_thinking, compress_status
            FROM sliding_window
            WHERE conversation_id = ? AND compress_status = 'active'
            ORDER BY round_number DESC
            LIMIT ?
            """,
            (conversation_id, limit_rounds),
        ).fetchall()

        # text INFO text
        logger.info(
            "Retrieved sliding window data",
            extra={
                "request_info": {
                    "event": "sliding_window_query",
                    "conversation_id": conversation_id,
                    "limit_rounds": limit_rounds,
                    "actual_rows": len(rows),
                    "round_numbers": [r["round_number"] for r in rows] if rows else [],
                }
            },
        )

        if not rows:
            return []

        # text
        rows_list = list(rows)
        rows_list.reverse()

        messages: List[Dict[str, str]] = []
        for row in rows_list:
            # text user text
            messages.append({
                "role": "user",
                "content": str(row["user_content"] or ""),
                "thinking": "",
            })
            # text assistant text
            assistant_text = self._build_assistant_memory_text(
                str(row["assistant_content"] or ""),
                str(row["assistant_thinking"] or ""),
            )
            messages.append({
                "role": "assistant",
                "content": assistant_text,
                "thinking": str(row["assistant_thinking"] or ""),
            })

        return messages

    def cleanup_old_sliding_window(
        self,
        conn: sqlite3.Connection,
        conversation_id: str,
        keep_rounds: Optional[int] = None,
    ) -> int:
        """
        text
        text compress_status='compressed' text
        text
        """
        if keep_rounds is None:
            keep_rounds = self.WINDOW_ROUNDS

        # text
        max_round_row = conn.execute(
            """
            SELECT MAX(round_number) AS max_round
            FROM sliding_window
            WHERE conversation_id = ?
            """,
            (conversation_id,),
        ).fetchone()
        max_round = int(max_round_row["max_round"] or 0) if max_round_row else 0

        # text
        min_keep_round = max(0, max_round - keep_rounds + 1)

        # text
        result = conn.execute(
            """
            DELETE FROM sliding_window
            WHERE conversation_id = ?
              AND round_number < ?
              AND compress_status = 'compressed'
            """,
            (conversation_id, min_keep_round),
        )
        deleted_count = result.rowcount

        if deleted_count > 0:
            logger.info(
                "Cleaned up old sliding window records",
                extra={
                    "request_info": {
                        "event": "sliding_window_cleanup",
                        "conversation_id": conversation_id,
                        "deleted_count": deleted_count,
                        "min_keep_round": min_keep_round,
                    }
                },
            )

        return deleted_count

    def get_sliding_window_round_count(
        self,
        conn: sqlite3.Connection,
        conversation_id: str,
    ) -> int:
        """text"""
        row = conn.execute(
            """
            SELECT COUNT(DISTINCT round_number) AS round_count
            FROM sliding_window
            WHERE conversation_id = ? AND compress_status = 'active'
            """,
            (conversation_id,),
        ).fetchone()
        return int(row["round_count"] or 0) if row else 0

    def migrate_messages_to_sliding_window(
        self,
        conversation_id: str,
        batch_size: int = 100,
        conn: Optional[sqlite3.Connection] = None,
    ) -> int:
        """
        text messages text sliding_window text

        Args:
            conversation_id: text ID
            batch_size: text
            conn: text

        Returns:
            int: text
        """
        is_internal_conn = False
        if conn is None:
            conn = self._get_conn()
            is_internal_conn = True

        try:
            # text
            existing_rounds = self.get_sliding_window_round_count(conn, conversation_id)
            if existing_rounds > 0:
                logger.info(
                    "Sliding window already has data, skipping migration",
                    extra={
                        "request_info": {
                            "event": "migration_skipped",
                            "conversation_id": conversation_id,
                            "existing_rounds": existing_rounds,
                        }
                    },
                )
                return 0

            # text
            messages = conn.execute(
                """
                SELECT role, content, COALESCE(thinking, '') AS thinking, created_at
                FROM messages
                WHERE conversation_id = ?
                ORDER BY created_at ASC, id ASC
                """,
                (conversation_id,),
            ).fetchall()

            if not messages:
                return 0

            # text user + assistant text
            migrated_rounds = 0
            round_number = 0
            i = 0
            created_at = int(datetime.datetime.now().timestamp())
            rounds_to_insert = []

            while i < len(messages):
                # text user text
                if messages[i]["role"] != "user":
                    i += 1
                    continue

                user_content = str(messages[i]["content"] or "")
                if not user_content.strip():
                    i += 1
                    continue

                # text assistant text
                if i + 1 >= len(messages) or messages[i + 1]["role"] != "assistant":
                    i += 1
                    continue

                assistant_msg = messages[i + 1]
                assistant_content = str(assistant_msg["content"] or "")
                assistant_thinking = str(assistant_msg["thinking"] or "")
                msg_created_at = int(assistant_msg["created_at"] or created_at)

                rounds_to_insert.append((
                    conversation_id,
                    round_number,
                    user_content,
                    assistant_content,
                    assistant_thinking,
                    msg_created_at,
                ))

                migrated_rounds += 1
                round_number += 1
                i += 2

            if rounds_to_insert:
                # text sliding_window
                conn.executemany(
                    """
                    INSERT OR IGNORE INTO sliding_window (
                        conversation_id, round_number, user_content,
                        assistant_content, assistant_thinking, compress_status, created_at
                    ) VALUES (?, ?, ?, ?, ?, 'active', ?)
                    """,
                    rounds_to_insert,
                )

                # text next_round_index
                conn.execute(
                    """
                    UPDATE conversations
                    SET next_round_index = ?
                    WHERE id = ? AND COALESCE(next_round_index, 0) < ?
                    """,
                    (round_number, conversation_id, round_number),
                )

            if is_internal_conn:
                conn.commit()

            logger.info(
                "Migrated messages to sliding window",
                extra={
                    "request_info": {
                        "event": "migration_completed",
                        "conversation_id": conversation_id,
                        "migrated_rounds": migrated_rounds,
                        "total_messages": len(messages),
                    }
                },
            )

            return migrated_rounds
        finally:
            if is_internal_conn:
                conn.close()

    def migrate_all_conversations(self) -> Dict[str, int]:
        """
        text messages text sliding_windowtext
        text

        Returns:
            Dict[str, int]: text ID text
        """
        results: Dict[str, int] = {}

        with self._get_conn() as conn:
            # text ID
            # text messages text sliding_window text
            rows = conn.execute(
                """
                SELECT DISTINCT m.conversation_id
                FROM messages m
                LEFT JOIN sliding_window sw ON m.conversation_id = sw.conversation_id
                WHERE sw.conversation_id IS NULL
                """
            ).fetchall()
            conversation_ids = [row["conversation_id"] for row in rows]

        if not conversation_ids:
            logger.info("No conversations need migration.")
            return results

        # text/text
        batch_size = 50
        for i in range(0, len(conversation_ids), batch_size):
            batch_ids = conversation_ids[i:i+batch_size]
            with self._get_conn() as conn:
                for conv_id in batch_ids:
                    try:
                        migrated = self.migrate_messages_to_sliding_window(conv_id, conn=conn)
                        if migrated > 0:
                            results[conv_id] = migrated
                    except Exception as e:
                        logger.error(
                            "Failed to migrate conversation",
                            exc_info=True,
                            extra={
                                "request_info": {
                                    "event": "migration_failed",
                                    "conversation_id": conv_id,
                                    "error": str(e),
                                }
                            },
                        )
                conn.commit()

        logger.info(
            "Completed migration for all conversations",
            extra={
                "request_info": {
                    "event": "migration_all_completed",
                    "total_conversations": len(conversation_ids),
                    "migrated_conversations": len(results),
                    "total_rounds": sum(results.values()),
                }
            },
        )

        return results

    # ==================== text ====================

    def get_transcript_payload(
        self,
        notion_client: Any,
        conversation_id: str,
        new_prompt: str,
        model_name: str,
        recall_query: Optional[str] = None,
        context_page_id: str = "",
    ) -> Dict[str, Any]:
        with self._get_conn() as conn:
            row = conn.execute(
                "SELECT id, COALESCE(thread_id, '') AS thread_id FROM conversations WHERE id = ?",
                (conversation_id,),
            ).fetchone()
            if not row:
                raise ValueError(f"Conversation ID '{conversation_id}' does not exist.")

            remote_thread_id = str(row["thread_id"] or "").strip()
            recall_requested = bool((recall_query or "").strip())
            if remote_thread_id:
                gemini_mode = is_gemini_model(model_name)
                transcript: List[Dict[str, Any]] = [
                    self._build_config_block(model_name, gemini_mode=gemini_mode),
                    self._build_context_block(notion_client, gemini_mode=gemini_mode, context_page_id=context_page_id),
                    self._build_dialog_block(
                        "user",
                        new_prompt,
                        notion_client,
                        gemini_mode=gemini_mode,
                    ),
                ]
                logger.info(
                    "Using remote-native Notion thread continuation",
                    extra={
                        "request_info": {
                            "event": "remote_native_thread_continue",
                            "conversation_id": conversation_id,
                            "thread_id": remote_thread_id,
                            "transcript_length": len(transcript),
                            "history_messages_sent": 0,
                            "replayed_local_history": False,
                            "memory_mode": "remote_native",
                            "recall_query_ignored": recall_requested,
                        }
                    },
                )
                return {
                    "transcript": transcript,
                    "memory_degraded": False,
                    "remote_native": True,
                    "memory_mode": "remote_native",
                    "remote_thread_id": remote_thread_id,
                    "history_messages_sent": 0,
                    "replayed_local_history": False,
                    "recall_query_ignored": recall_requested,
                }

            # text
            sliding_window_rounds = self.get_sliding_window_round_count(conn, conversation_id)
            recent_messages = self.get_sliding_window(conn, conversation_id)

            logger.info(
                "Using sliding window as single source of truth",
                extra={
                    "request_info": {
                        "event": "sliding_window_enforced",
                        "conversation_id": conversation_id,
                        "round_count": sliding_window_rounds,
                        "message_count": len(recent_messages),
                    }
                },
            )

            summaries = self._fetch_recent_done_summaries(conn, conversation_id)
            memory_degraded = False

            recall_round_indices = self._search_recall_round_indices(
                conn,
                conversation_id,
                recall_query or "",
            )
            recalled_text = self._format_recalled_archive(conn, conversation_id, recall_round_indices)

        transcript: List[Dict[str, Any]] = []
        gemini_mode = is_gemini_model(model_name)

        transcript.append(self._build_config_block(model_name, gemini_mode=gemini_mode))
        transcript.append(self._build_context_block(notion_client, gemini_mode=gemini_mode, context_page_id=context_page_id))

        # Summary injection must stay between context block and recent-window messages.
        if summaries:
            numbered = "\n".join(f"{idx + 1}. {item}" for idx, item in enumerate(summaries))
            transcript.append(
                self._build_dialog_block(
                    "user",
                    f"text\n{numbered}",
                    notion_client,
                    gemini_mode=gemini_mode,
                )
            )
            transcript.append(
                self._build_dialog_block(
                    "assistant",
                    "text",
                    notion_client,
                    gemini_mode=gemini_mode,
                )
            )
            logger.info(
                "Injected compressed summaries into transcript",
                extra={
                    "request_info": {
                        "event": "memory_summary_injected",
                        "conversation_id": conversation_id,
                        "summary_count": len(summaries),
                    }
                },
            )

        # text INFO text
        logger.info(
            "Adding recent_messages to transcript",
            extra={
                "request_info": {
                    "event": "recent_messages_addition",
                    "conversation_id": conversation_id,
                    "recent_messages_count": len(recent_messages),
                    "recent_messages_preview": [
                        {"role": msg.get("role"), "content_length": len(msg.get("content", ""))}
                        for msg in recent_messages
                    ]
                }
            },
        )

        for msg in recent_messages:
            transcript.append(
                self._build_dialog_block(
                    msg["role"],
                    msg["content"],
                    notion_client,
                    gemini_mode=gemini_mode,
                )
            )

        logger.info(
            "Final transcript size",
            extra={
                "request_info": {
                    "event": "transcript_final_size",
                    "conversation_id": conversation_id,
                    "transcript_length": len(transcript),
                    "transcript_block_types": [block.get("type") for block in transcript]
                }
            },
        )

        if recalled_text:
            transcript.append(
                self._build_dialog_block(
                    "user",
                    (
                        "text\n"
                        f"{recalled_text}\n\n"
                        "text"
                    ),
                    notion_client,
                    gemini_mode=gemini_mode,
                )
            )
            transcript.append(
                self._build_dialog_block(
                    "assistant",
                    "text",
                    notion_client,
                    gemini_mode=gemini_mode,
                )
            )

        transcript.append(
            self._build_dialog_block(
                "user",
                new_prompt,
                notion_client,
                gemini_mode=gemini_mode,
            )
        )
        return {
            "transcript": transcript,
            "memory_degraded": memory_degraded,
        }

    def get_transcript(self, notion_client, conversation_id: str, new_prompt: str, model_name: str) -> list:
        payload = self.get_transcript_payload(
            notion_client=notion_client,
            conversation_id=conversation_id,
            new_prompt=new_prompt,
            model_name=model_name,
            recall_query=None,
        )
        return payload["transcript"]

    def delete_conversation(self, conversation_id: str) -> bool:
        with self._get_conn() as conn:
            cursor = conn.execute("DELETE FROM conversations WHERE id = ?", (conversation_id,))
            conn.commit()
            return cursor.rowcount > 0

    def list_conversations(self) -> List[str]:
        with self._get_conn() as conn:
            cursor = conn.execute("SELECT id FROM conversations ORDER BY created_at DESC")
            return [row["id"] for row in cursor.fetchall()]


async def compress_sliding_window_round(
    manager: ConversationManager,
    conversation_id: str,
    round_number: int,
) -> bool:
    """
    text

    text
    1. text
    2. text 'compressing' text
    3. text LLM text
    4. text compressed_summaries
    5. text 'compressed'

    Returns:
        bool: text
    """
    from app.summarizer import (
        SummarizerUnavailableError,
        is_summarizer_configured,
        summarize_turn,
    )

    try:
        with manager._get_conn() as conn:
            # text
            round_row = conn.execute(
                """
                SELECT round_number, user_content, assistant_content, assistant_thinking, compress_status
                FROM sliding_window
                WHERE conversation_id = ? AND round_number = ?
                """,
                (conversation_id, round_number),
            ).fetchone()

            if not round_row:
                logger.debug(
                    "Sliding window round not found for compression",
                    extra={
                        "request_info": {
                            "event": "sliding_window_round_not_found",
                            "conversation_id": conversation_id,
                            "round_number": round_number,
                        }
                    },
                )
                return False

            if round_row["compress_status"] != "active":
                logger.debug(
                    "Sliding window round already compressed or compressing",
                    extra={
                        "request_info": {
                            "event": "sliding_window_round_already_compressed",
                            "conversation_id": conversation_id,
                            "round_number": round_number,
                            "compress_status": round_row["compress_status"],
                        }
                    },
                )
                return True  # text

            # text
            conn.execute(
                """
                UPDATE sliding_window
                SET compress_status = 'compressing'
                WHERE conversation_id = ? AND round_number = ? AND compress_status = 'active'
                """,
                (conversation_id, round_number),
            )
            conn.commit()

        # text
        with manager._get_conn() as conn:
            old_summary_rows = conn.execute(
                """
                SELECT summary
                FROM compressed_summaries
                WHERE conversation_id = ?
                  AND compress_status = 'done'
                  AND COALESCE(summary, '') <> ''
                  AND round_index < ?
                ORDER BY round_index ASC
                """,
                (conversation_id, round_number),
            ).fetchall()
            old_summaries = [
                str(row["summary"] or "").strip()
                for row in old_summary_rows
                if str(row["summary"] or "").strip()
            ]

        if not is_summarizer_configured():
            log_compression_warning(
                logger,
                "Skipping compression because summarizer is not configured",
                event="sliding_window_compress_skipped_no_summarizer",
                conversation_id=conversation_id,
                round_number=round_number,
                prior_summary_count=len(old_summaries),
            )
            # text
            with manager._get_conn() as conn:
                conn.execute(
                    """
                    UPDATE sliding_window
                    SET compress_status = 'active'
                    WHERE conversation_id = ? AND round_number = ?
                    """,
                    (conversation_id, round_number),
                )
                conn.commit()
            return False

        user_content = str(round_row["user_content"] or "")
        assistant_content = manager._build_assistant_memory_text(
            str(round_row["assistant_content"] or ""),
            str(round_row["assistant_thinking"] or ""),
        )

        record_compression_event(
            "sliding_window_compress_attempt",
            conversation_id=conversation_id,
            round_number=round_number,
            prior_summary_count=len(old_summaries),
            input_chars=len(user_content) + len(assistant_content),
        )
        try:
            summary_text = await summarize_turn(
                old_summaries=old_summaries,
                user_msg=user_content,
                assistant_msg=assistant_content,
            )
        except SummarizerUnavailableError as exc:
            log_compression_warning(
                logger,
                "Compression summary unavailable",
                event="sliding_window_compress_summary_unavailable",
                conversation_id=conversation_id,
                round_number=round_number,
                reason=f"{type(exc).__name__}: {exc}",
            )
            # text
            with manager._get_conn() as conn:
                conn.execute(
                    """
                    UPDATE sliding_window
                    SET compress_status = 'active'
                    WHERE conversation_id = ? AND round_number = ?
                    """,
                    (conversation_id, round_number),
                )
                conn.commit()
            return False
        except Exception:
            logger.error(
                "Failed to summarize sliding window round",
                exc_info=True,
                extra={
                    "request_info": {
                        "event": "sliding_window_compress_summary_failed",
                        "conversation_id": conversation_id,
                        "round_number": round_number,
                    }
                },
            )
            # text
            with manager._get_conn() as conn:
                conn.execute(
                    """
                    UPDATE sliding_window
                    SET compress_status = 'active'
                    WHERE conversation_id = ? AND round_number = ?
                    """,
                    (conversation_id, round_number),
                )
                conn.commit()
            return False

        summary_text = summary_text.strip()
        if not summary_text:
            logger.warning(
                "Compression summary was empty",
                extra={
                    "request_info": {
                        "event": "sliding_window_compress_summary_empty",
                        "conversation_id": conversation_id,
                        "round_number": round_number,
                    }
                },
            )
            # text
            with manager._get_conn() as conn:
                conn.execute(
                    """
                    UPDATE sliding_window
                    SET compress_status = 'active'
                    WHERE conversation_id = ? AND round_number = ?
                    """,
                    (conversation_id, round_number),
                )
                conn.commit()
            return False

        # text
        created_at = int(datetime.datetime.now().timestamp())
        with manager._get_conn() as conn:
            conn.execute(
                """
                INSERT INTO compressed_summaries (
                    conversation_id, round_index, user_content,
                    assistant_content, summary, compress_status, created_at
                ) VALUES (?, ?, ?, ?, ?, 'done', ?)
                """,
                (
                    conversation_id,
                    round_number,
                    user_content,
                    assistant_content,
                    summary_text,
                    created_at,
                ),
            )
            conn.execute(
                """
                UPDATE sliding_window
                SET compress_status = 'compressed'
                WHERE conversation_id = ? AND round_number = ?
                """,
                (conversation_id, round_number),
            )
            conn.commit()

        record_compression_event(
            "sliding_window_compress_success",
            conversation_id=conversation_id,
            round_number=round_number,
            summary_chars=len(summary_text),
            input_chars=len(user_content) + len(assistant_content),
        )
        logger.info(
            "Sliding window round compressed successfully",
            extra={
                "request_info": {
                    "event": "sliding_window_round_compressed",
                    "conversation_id": conversation_id,
                    "round_number": round_number,
                    "summary_length": len(summary_text),
                }
            },
        )
        return True

    except Exception:
        logger.error(
            "compress_sliding_window_round crashed",
            exc_info=True,
            extra={
                "request_info": {
                    "event": "sliding_window_compress_crashed",
                    "conversation_id": conversation_id,
                    "round_number": round_number,
                }
            },
        )
        # text
        try:
            with manager._get_conn() as conn:
                conn.execute(
                    """
                    UPDATE sliding_window
                    SET compress_status = 'active'
                    WHERE conversation_id = ? AND round_number = ?
                    """,
                    (conversation_id, round_number),
                )
                conn.commit()
        except Exception:
            pass
        return False


async def compress_round_if_needed(manager: ConversationManager, conversation_id: str) -> None:
    """
    Move old turns out of sliding window, archive raw text, and summarize with LLM.

    text sliding_window text messages text

    Any failure is logged only and never raised to request path.
    """
    from app.summarizer import (
        SummarizerUnavailableError,
        is_summarizer_configured,
        summarize_turn,
    )

    try:
        # text
        with manager._get_conn() as conn:
            sliding_round_count = manager.get_sliding_window_round_count(conn, conversation_id)
            if sliding_round_count > manager.WINDOW_ROUNDS:
                # text
                max_round_row = conn.execute(
                    """
                    SELECT MAX(round_number) AS max_round
                    FROM sliding_window
                    WHERE conversation_id = ? AND compress_status = 'active'
                    """,
                    (conversation_id,),
                ).fetchone()
                max_round = int(max_round_row["max_round"] or 0) if max_round_row else 0

                # text
                min_compress_round = max(0, max_round - manager.WINDOW_ROUNDS + 1)

                # text
                rounds_to_compress = conn.execute(
                    """
                    SELECT round_number
                    FROM sliding_window
                    WHERE conversation_id = ?
                      AND compress_status = 'active'
                      AND round_number < ?
                    ORDER BY round_number ASC
                    """,
                    (conversation_id, min_compress_round),
                ).fetchall()

                for row in rounds_to_compress:
                    round_number = int(row["round_number"])
                    await compress_sliding_window_round(manager, conversation_id, round_number)

                # text
                manager.cleanup_old_sliding_window(conn, conversation_id)
                return

        # text messages text
        while True:
            with manager._get_conn() as conn:
                conv_row = conn.execute(
                    """
                    SELECT id, next_round_index
                    FROM conversations
                    WHERE id = ?
                    """,
                    (conversation_id,),
                ).fetchone()
                if not conv_row:
                    return

                message_count = manager._count_messages(conn, conversation_id)
                if message_count <= manager.WINDOW_SIZE:
                    return

                oldest_rows = conn.execute(
                    """
                    SELECT id, role, content, COALESCE(thinking, '') AS thinking, created_at
                    FROM messages
                    WHERE conversation_id = ?
                    ORDER BY created_at ASC, id ASC
                    LIMIT 2
                    """,
                    (conversation_id,),
                ).fetchall()
                if len(oldest_rows) < 2:
                    return

                oldest_user = oldest_rows[0]
                oldest_assistant = oldest_rows[1]
                if oldest_user["role"] != "user" or oldest_assistant["role"] != "assistant":
                    logger.warning(
                        "Skip compression due to non user/assistant oldest pair",
                        extra={
                            "request_info": {
                                "event": "conversation_compress_skipped",
                                "conversation_id": conversation_id,
                                "roles": [oldest_user["role"], oldest_assistant["role"]],
                            }
                        },
                    )
                    return

                next_round_index = int(conv_row["next_round_index"] or 0)
                rounds_in_messages = max(message_count // 2, 1)
                round_index = max(next_round_index - rounds_in_messages, 0)
                created_at = int(datetime.datetime.now().timestamp())

                old_summary_rows = conn.execute(
                    """
                    SELECT summary
                    FROM compressed_summaries
                    WHERE conversation_id = ?
                      AND compress_status = 'done'
                      AND COALESCE(summary, '') <> ''
                      AND round_index < ?
                    ORDER BY round_index ASC
                    """,
                    (conversation_id, round_index),
                ).fetchall()
                old_summaries = [str(row["summary"] or "").strip() for row in old_summary_rows if str(row["summary"] or "").strip()]
                logger.info(
                    "Prepared cumulative old summaries for turn compression",
                    extra={
                        "request_info": {
                            "event": "memory_cumulative_summaries_ready",
                            "conversation_id": conversation_id,
                            "current_round_index": round_index,
                            "old_summary_count": len(old_summaries),
                        }
                    },
                )

                candidate = {
                    "user_id": int(oldest_user["id"]),
                    "assistant_id": int(oldest_assistant["id"]),
                    "user_content": str(oldest_user["content"]),
                    "assistant_content": manager._build_assistant_memory_text(
                        str(oldest_assistant["content"]),
                        str(oldest_assistant["thinking"]),
                    ),
                    "user_created_at": int(oldest_user["created_at"] or created_at),
                    "assistant_created_at": int(oldest_assistant["created_at"] or created_at),
                    "round_index": round_index,
                    "created_at": created_at,
                }

            if not is_summarizer_configured():
                log_compression_warning(
                    logger,
                    "Skipping compression because summarizer is not configured",
                    event="conversation_compress_skipped_no_summarizer",
                    conversation_id=conversation_id,
                    message_count=message_count,
                    input_chars=len(candidate["user_content"])
                    + len(candidate["assistant_content"]),
                )
                return

            record_compression_event(
                "conversation_compress_attempt",
                conversation_id=conversation_id,
                round_index=candidate["round_index"],
                message_count=message_count,
                prior_summary_count=len(old_summaries),
                input_chars=len(candidate["user_content"])
                + len(candidate["assistant_content"]),
            )
            try:
                summary_text = await summarize_turn(
                    old_summaries=old_summaries,
                    user_msg=candidate["user_content"],
                    assistant_msg=candidate["assistant_content"],
                )
            except SummarizerUnavailableError as exc:
                log_compression_warning(
                    logger,
                    "Compression summary unavailable; active messages retained",
                    event="conversation_compress_summary_unavailable",
                    conversation_id=conversation_id,
                    round_index=candidate["round_index"],
                    reason=f"{type(exc).__name__}: {exc}",
                )
                return
            except Exception:
                logger.error(
                    "Failed to summarize compressed round",
                    exc_info=True,
                    extra={
                        "request_info": {
                            "event": "conversation_compress_summary_failed",
                            "conversation_id": conversation_id,
                            "round_index": candidate["round_index"],
                        }
                    },
                )
                return
            else:
                summary_text = summary_text.strip()
                if not summary_text:
                    logger.warning(
                        "Compression summary was empty; active messages retained",
                        extra={
                            "request_info": {
                                "event": "conversation_compress_summary_empty",
                                "conversation_id": conversation_id,
                                "round_index": candidate["round_index"],
                            }
                        },
                    )
                    return

                with manager._get_conn() as conn:
                    current_message_count = manager._count_messages(conn, conversation_id)
                    if current_message_count <= manager.WINDOW_SIZE:
                        return

                    current_pair = conn.execute(
                        """
                        SELECT id, role
                        FROM messages
                        WHERE id IN (?, ?)
                        ORDER BY created_at ASC, id ASC
                        """,
                        (candidate["user_id"], candidate["assistant_id"]),
                    ).fetchall()
                    if (
                        len(current_pair) != 2
                        or int(current_pair[0]["id"]) != candidate["user_id"]
                        or int(current_pair[1]["id"]) != candidate["assistant_id"]
                        or current_pair[0]["role"] != "user"
                        or current_pair[1]["role"] != "assistant"
                    ):
                        logger.info(
                            "Compression candidate changed before commit; retrying with fresh snapshot",
                            extra={
                                "request_info": {
                                    "event": "conversation_compress_candidate_stale",
                                    "conversation_id": conversation_id,
                                    "round_index": candidate["round_index"],
                                }
                            },
                        )
                        continue

                    conn.execute(
                        "DELETE FROM messages WHERE id IN (?, ?)",
                        (candidate["user_id"], candidate["assistant_id"]),
                    )
                    conn.execute(
                        """
                        INSERT INTO compressed_summaries (
                            conversation_id,
                            round_index,
                            user_content,
                            assistant_content,
                            summary,
                            compress_status,
                            created_at
                        )
                        VALUES (?, ?, ?, ?, ?, 'done', ?)
                        """,
                        (
                            conversation_id,
                            candidate["round_index"],
                            candidate["user_content"],
                            candidate["assistant_content"],
                            summary_text,
                            candidate["created_at"],
                        ),
                    )
                    manager._archive_message(
                        conn,
                        conversation_id,
                        "user",
                        candidate["user_content"],
                        candidate["round_index"],
                        candidate["user_created_at"],
                    )
                    manager._archive_message(
                        conn,
                        conversation_id,
                        "assistant",
                        candidate["assistant_content"],
                        candidate["round_index"],
                        candidate["assistant_created_at"],
                    )
                    conn.execute(
                        """
                        UPDATE conversations
                        SET compress_failed_at = NULL
                        WHERE id = ?
                        """,
                        (conversation_id,),
                    )
                    conn.commit()
                record_compression_event(
                    "conversation_compress_success",
                    conversation_id=conversation_id,
                    round_index=candidate["round_index"],
                    summary_chars=len(summary_text),
                    input_chars=len(candidate["user_content"])
                    + len(candidate["assistant_content"]),
                    remaining_message_count=max(0, current_message_count - 2),
                )
    except Exception:
        record_compression_event(
            "conversation_compress_task_crashed",
            conversation_id=conversation_id,
        )
        logger.error(
            "compress_round_if_needed crashed",
            exc_info=True,
            extra={
                "request_info": {
                    "event": "conversation_compress_task_crashed",
                    "conversation_id": conversation_id,
                }
            },
        )


def build_lite_transcript(user_prompt: str, model_name: str) -> list[dict[str, Any]]:
    """text Lite text transcripttext config + usertext"""
    from app.model_registry import get_notion_model, get_thread_type, is_auto_model_selection
    import uuid

    auto_model = is_auto_model_selection(model_name)
    notion_model = None if auto_model else get_notion_model(model_name)
    thread_type = get_thread_type(model_name)

    return [
        {
            "id": str(uuid.uuid4()),
            "type": "config",
            "value": {
                "type": thread_type,
                **({} if auto_model else {"model": notion_model}),
                "modelFromUser": not auto_model,
            }
        },
        {
            "id": str(uuid.uuid4()),
            "type": "user",
            "value": [[user_prompt]]
        }
    ]


_NOTION_TASK_INSTRUCTIONS = {
    "visualize": "Create the requested interactive HTML or data visualization; do not treat this as image generation.",
    "generate_image": "Create or edit the requested image using Notion Agent image-generation capabilities.",
    "create_slides": "Create the requested presentation or slide deck artifact.",
    "spreadsheet": "Use spreadsheet and data-analysis capabilities for this request.",
    "deep_research": "Conduct broad, thorough research across the selected sources and produce a sourced result.",
}

_NOTION_PERSONA_INSTRUCTIONS = {
    "sidekick": "Use a warm, friendly, collaborative style.",
    "minimalist": "Be simple, concise, and efficient.",
    "analyst": "Use a structured, logical, evidence-focused style.",
}


def apply_notion_ai_options(
    transcript: list[dict[str, Any]],
    *,
    mode: str = "default",
    task: str | None = None,
    sources: list[str] | None = None,
    web_access: bool | None = None,
    persona: str | None = None,
    instructions: str | None = None,
    reasoning_effort: str | None = None,
) -> list[dict[str, Any]]:
    """Apply Notion AI home controls to transcript config blocks."""
    source_aliases = {"all": "everything", "notion-help-center": "helpdocs"}
    clean_sources = [source_aliases.get(str(item).strip(), str(item).strip()) for item in (sources or []) if str(item).strip()]
    if "everything" in clean_sources:
        clean_sources = ["everything"]

    instruction_parts = [
        text
        for text in (
            _NOTION_TASK_INSTRUCTIONS.get(str(task or "")),
            _NOTION_PERSONA_INSTRUCTIONS.get(str(persona or "")),
            str(instructions or "").strip() or None,
        )
        if text
    ]

    for block in transcript:
        if block.get("type") not in {"config", "updated-config"} or not isinstance(block.get("value"), dict):
            continue
        value = block["value"]
        if reasoning_effort:
            value["reasoningEffort"] = reasoning_effort
        else:
            value.pop("reasoningEffort", None)
        research = mode == "research" or task == "deep_research"
        value["useReadOnlyMode"] = mode == "ask"
        value["isAgentResearchRequest"] = research
        if research:
            value["enableScriptAgent"] = True
        if task in {"visualize", "generate_image", "create_slides", "spreadsheet"}:
            value["enableScriptAgent"] = True
            value["enableComputer"] = True
        if task in {"generate_image", "create_slides"}:
            value["enableAgentGenerateImage"] = True
        if task == "spreadsheet":
            value["enableCsvAttachmentSupport"] = True
        if clean_sources:
            value["searchScopes"] = [{"type": source} for source in clean_sources]
            value["availableConnectors"] = [
                source for source in clean_sources if source not in {"everything", "notion", "web", "helpdocs"}
            ]
            value["useWebSearch"] = "everything" in clean_sources or "web" in clean_sources
        if web_access is not None:
            value["useWebSearch"] = web_access
        elif research:
            value["useWebSearch"] = True
        if instruction_parts:
            existing = str(value.get("ephemeralInstructions") or "").strip()
            value["ephemeralInstructions"] = "\n".join(([existing] if existing else []) + instruction_parts)

    if task == "generate_image":
        # Notion's native image-generation UI sends the latest prompt as an
        # agent-prebuilt-prompt in image_generation_mode, not as a generic
        # user step. Preserve the prompt value and identity fields while
        # matching that native transcript contract.
        for block in reversed(transcript):
            if block.get("type") != "user":
                continue
            block["type"] = "agent-prebuilt-prompt"
            block["args"] = {"type": "image_generation_mode"}
            block["promptType"] = "image_generation_mode"
            block["locale"] = "en-US"
            block["isEdited"] = False
            break
    return transcript


def build_standard_transcript(
    messages: list[dict[str, Any]],
    model_name: str,
    account: dict
) -> list[dict[str, Any]]:
    """
    text Standard text transcripttext

    Args:
        messages: OpenAI text messages text
        model_name: text
        account: text user_id, space_id text

    Returns:
        Notion transcript text

    textnotion-2api text
    """
    from app.model_registry import get_notion_model, get_thread_type, is_auto_model_selection
    import uuid
    from datetime import datetime
    auto_model = is_auto_model_selection(model_name)
    notion_model = None if auto_model else get_notion_model(model_name)
    thread_type = get_thread_type(model_name)

    # text transcripttextconfig + context
    context_value = {
        "timezone": str(account.get("timezone") or "America/Chicago"),
        "currentDatetime": datetime.now().astimezone().isoformat(),
        "userId": account.get("user_id", ""),
        "userName": str(account.get("user_name") or "user"),
        "userEmail": str(account.get("user_email") or ""),
        "spaceId": account.get("space_id", ""),
        "spaceName": str(account.get("workspace_name") or "Notion"),
        "spaceViewId": str(account.get("space_view_id") or ""),
        "agentName": str(account.get("agent_name") or "user"),
        "surface": "ai_module",
    }
    context_page_id = str(account.get("context_page_id") or "").strip()
    if context_page_id:
        context_value["contextPageId"] = context_page_id
        context_value["context_page_id"] = context_page_id

    transcript = [
        {
            "id": str(uuid.uuid4()),
            "type": "config",
            "value": {
                "type": thread_type,
                **({} if auto_model else {"model": notion_model}),
                "modelFromUser": not auto_model,
                "useWebSearch": True,
            }
        },
        {
            "id": str(uuid.uuid4()),
            "type": "context",
            "value": context_value,
        }
    ]

    system_instructions = []
    dialog_messages: list[tuple[str, str]] = []

    for msg in messages:
        role = msg.get("role")
        content = msg.get("content", "")

        if role == "system":
            system_instructions.append(content)
            continue

        if role in {"user", "assistant"}:
            dialog_messages.append((role, str(content or "")))

    latest_user_index = -1
    for idx in range(len(dialog_messages) - 1, -1, -1):
        if dialog_messages[idx][0] == "user":
            latest_user_index = idx
            break

    if system_instructions:
        transcript[0]["value"]["ephemeralInstructions"] = "\n".join(
            str(value or "").strip()
            for value in system_instructions
            if str(value or "").strip()
        )

    if latest_user_index >= 0:
        latest_user_content = dialog_messages[latest_user_index][1]
        prior_messages = dialog_messages[:latest_user_index]
        prompt_parts = []

        if prior_messages:
            history_lines = []
            for role, content in prior_messages:
                if not content.strip():
                    continue
                history_lines.append(f"{role}: {content}")
            if history_lines:
                prompt_parts.append("[Previous conversation context]")
                prompt_parts.append("\n\n".join(history_lines))

        prompt_parts.append(latest_user_content)

        transcript.append({
            "id": str(uuid.uuid4()),
            "type": "user",
            "value": [["\n\n".join(prompt_parts)]],
            "userId": account.get("user_id", ""),
            "createdAt": datetime.now().astimezone().isoformat()
        })

    return transcript
