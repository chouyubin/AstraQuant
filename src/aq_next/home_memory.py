"""Local research memory values for the profile-owned strategy workspace."""

from __future__ import annotations

import json

HOME_MEMORY_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS home_thread_summaries ("
    "thread_id TEXT PRIMARY KEY, account_id TEXT NOT NULL, from_message_id TEXT NOT NULL, "
    "through_message_id TEXT NOT NULL, revision INTEGER NOT NULL CHECK(revision>0), "
    "summary TEXT NOT NULL, updated_at TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS home_account_preferences ("
    "account_id TEXT NOT NULL, preference_key TEXT NOT NULL, value_json TEXT NOT NULL, "
    "updated_at TEXT NOT NULL, PRIMARY KEY(account_id, preference_key))",
)
HOME_MEMORY_TABLES = frozenset({"home_thread_summaries", "home_account_preferences"})
MAX_HOME_SUMMARY = 4_000
_PREFERENCE_OPTIONS = {
    "display_mode": frozenset({"compact", "comfortable"}),
    "answer_style": frozenset({"concise", "balanced", "detailed"}),
    "focus_dimensions": frozenset({"market", "fundamentals", "news", "strategy", "risk_analysis"}),
}


def normalize_summary(value):
    from aq_next.home_conversation import contains_sensitive_home_text

    if (type(value) is not str or not value.strip() or len(value.strip()) > MAX_HOME_SUMMARY
            or contains_sensitive_home_text(value)):
        raise ValueError("HOME_THREAD_SUMMARY_INVALID")
    return value.strip()


def validate_preference_key(key):
    if type(key) is not str or key not in _PREFERENCE_OPTIONS:
        raise ValueError("HOME_ACCOUNT_PREFERENCE_KEY_UNSUPPORTED")
    return key


def normalize_preference(key, value):
    options = _PREFERENCE_OPTIONS[validate_preference_key(key)]
    if key == "focus_dimensions":
        if (type(value) is not list or len(value) > len(options)
                or any(type(item) is not str or item not in options for item in value)
                or len(set(value)) != len(value)):
            raise ValueError("HOME_ACCOUNT_PREFERENCE_VALUE_INVALID")
        return list(value)
    if type(value) is not str or value not in options:
        raise ValueError("HOME_ACCOUNT_PREFERENCE_VALUE_INVALID")
    return value


def project_preference(row):
    return {
        "key": row["preference_key"],
        "value": normalize_preference(row["preference_key"], json.loads(row["value_json"])),
        "updated_at": row["updated_at"],
    }


def memory_table_exists(db, name):
    return db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (name,),
    ).fetchone() is not None


def validate_memory_owner_rows(db, thread_owners, owner_sql):
    """Verify memory row contracts against original message ownership for profile backup."""
    for row in db.execute(
        "SELECT thread_id,account_id,from_message_id,through_message_id,revision,summary,updated_at "
        "FROM home_thread_summaries"
    ):
        thread, account, first, through, revision, summary, updated = row
        if (thread_owners.get(thread) != account or type(revision) is not int or revision < 1
                or normalize_summary(summary) != summary or type(updated) is not str or not updated):
            raise ValueError("PROFILE_BACKUP_HOME_MEMORY_INVALID")
        earliest = db.execute(
            "SELECT message_id FROM strategy_messages WHERE session_id=? AND " + owner_sql + "=? ORDER BY rowid LIMIT 1",
            (thread, account),
        ).fetchone()
        through_row = db.execute(
            "SELECT 1 FROM strategy_messages WHERE session_id=? AND " + owner_sql + "=? AND message_id=?",
            (thread, account, through),
        ).fetchone()
        if earliest is None or first != earliest[0] or through_row is None:
            raise ValueError("PROFILE_BACKUP_HOME_MEMORY_INVALID")
    for account, key, encoded, updated in db.execute(
        "SELECT account_id,preference_key,value_json,updated_at FROM home_account_preferences"
    ):
        if (type(account) is not str or not account.strip() or len(account) > 256
                or type(updated) is not str or not updated):
            raise ValueError("PROFILE_BACKUP_HOME_MEMORY_INVALID")
        normalize_preference(key, json.loads(encoded))
