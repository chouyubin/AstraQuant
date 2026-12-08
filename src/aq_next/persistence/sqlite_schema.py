"""Read-only exact-schema checks for frozen owner SQLite databases.

Descriptors below were generated from the owner DDL observed in the pinned
paper_session.py and risk_lock_store.py source hashes recorded with this slice.
They are data literals: this module never creates a reference database or runs
DDL to derive expectations at runtime.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import json
import sqlite3
from typing import Any

__all__ = ["verify_registered_owner_schema"]

_PAPER_SESSION_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-SESSION/1"
_RISK_LOCK_CORE_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1"
_RISK_LOCK_SAFE15_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/SAFE15-ADDITIVE/1"
# Only engine versions whose introspection matches the frozen descriptors.
_SUPPORTED_SQLITE_VERSIONS = frozenset({"3.49.1", "3.53.1"})
_ARCHIVED_RISK_SQLITE_VERSION: ContextVar[str | None] = ContextVar(
    "archived_risk_sqlite_version", default=None,
)
_MAX_SCHEMA_OBJECTS = 128
_MAX_OBJECT_DDL_BYTES = 64 * 1024
_MAX_TOTAL_DDL_BYTES = 256 * 1024
_MAX_IDENTIFIER_BYTES = 255

_KEYWORDS = frozenset({
    "ABORT", "ACTION", "ADD", "AFTER", "ALL", "ALTER", "ALWAYS", "ANALYZE",
    "AND", "AS", "ASC", "ATTACH", "AUTOINCREMENT", "BEFORE", "BEGIN", "BETWEEN",
    "BY", "CASCADE", "CASE", "CAST", "CHECK", "COLLATE", "COLUMN", "COMMIT",
    "CONFLICT", "CONSTRAINT", "CREATE", "CROSS", "CURRENT", "CURRENT_DATE",
    "CURRENT_TIME", "CURRENT_TIMESTAMP", "DATABASE", "DEFAULT", "DEFERRABLE",
    "DEFERRED", "DELETE", "DESC", "DETACH", "DISTINCT", "DO", "DROP", "EACH",
    "ELSE", "END", "ESCAPE", "EXCEPT", "EXCLUDE", "EXCLUSIVE", "EXISTS", "EXPLAIN",
    "FAIL", "FILTER", "FIRST", "FOLLOWING", "FOR", "FOREIGN", "FROM", "FULL",
    "GENERATED", "GLOB", "GROUP", "GROUPS", "HAVING", "IF", "IGNORE", "IMMEDIATE",
    "IN", "INDEX", "INDEXED", "INITIALLY", "INNER", "INSERT", "INSTEAD", "INTERSECT",
    "INTO", "IS", "ISNULL", "JOIN", "KEY", "LAST", "LEFT", "LIKE", "LIMIT",
    "MATCH", "NATURAL", "NO", "NOT", "NOTHING", "NOTNULL", "NULL", "NULLS", "OF",
    "OFFSET", "ON", "OR", "ORDER", "OTHERS", "OUTER", "OVER", "PARTITION", "PLAN",
    "PRAGMA", "PRECEDING", "PRIMARY", "QUERY", "RAISE", "RANGE", "RECURSIVE",
    "REFERENCES", "REGEXP", "REINDEX", "RELEASE", "RENAME", "REPLACE", "RESTRICT",
    "RETURNING", "RIGHT", "ROLLBACK", "ROW", "ROWS", "SAVEPOINT", "SELECT", "SET",
    "TABLE", "TEMP", "TEMPORARY", "THEN", "TIES", "TO", "TRANSACTION", "TRIGGER",
    "UNBOUNDED", "UNION", "UNIQUE", "UPDATE", "USING", "VACUUM", "VALUES", "VIEW",
    "VIRTUAL", "WHEN", "WHERE", "WINDOW", "WITH", "WITHOUT", "INT", "INTEGER", "REAL",
    "TEXT", "BLOB", "NUMERIC",
})

_FROZEN_DESCRIPTOR_JSON = (
    "{\"AQN-SQLITE-OWNER-SCHEMA/PAPER-SESSION/1\":{\"owner_scope\":\"CLOSED\",\"kind\":\"session\",\"owner_tables\":["
    "\"metadata\",\"handles\",\"handle_events\"],\"variants\":[{\"objects\":[{\"type\":\"index\",\"name\":\"sqlite_autoind"
    "ex_handles_1\",\"table_name\":\"handles\",\"sql\":null},{\"type\":\"table\",\"name\":\"handle_events\",\"table_name\""
    ":\"handle_events\",\"sql\":\"CREATE TABLE handle_events(seq INTEGER PRIMARY KEY, key TEXT NOT NULL, kind "
    "TEXT NOT NULL,\\n                                               body TEXT NOT NULL, binding_hash TEXT"
    " NOT NULL,\\n                                               previous TEXT NOT NULL, digest TEXT NOT N"
    "ULL)\"},{\"type\":\"table\",\"name\":\"handles\",\"table_name\":\"handles\",\"sql\":\"CREATE TABLE handles(key TEXT "
    "PRIMARY KEY, kind TEXT NOT NULL, body TEXT NOT NULL, binding_hash TEXT NOT NULL)\"},{\"type\":\"table\",\""
    "name\":\"metadata\",\"table_name\":\"metadata\",\"sql\":\"CREATE TABLE metadata(id INTEGER PRIMARY KEY CHECK(i"
    "d=1), body TEXT NOT NULL)\"}],\"tables\":{\"handle_events\":{\"table_xinfo\":[[0,\"seq\",\"INTEGER\",0,null,1,0"
    "],[1,\"key\",\"TEXT\",1,null,0,0],[2,\"kind\",\"TEXT\",1,null,0,0],[3,\"body\",\"TEXT\",1,null,0,0],[4,\"binding_"
    "hash\",\"TEXT\",1,null,0,0],[5,\"previous\",\"TEXT\",1,null,0,0],[6,\"digest\",\"TEXT\",1,null,0,0]],\"foreign_k"
    "eys\":[]},\"handles\":{\"table_xinfo\":[[0,\"key\",\"TEXT\",0,null,1,0],[1,\"kind\",\"TEXT\",1,null,0,0],[2,\"body"
    "\",\"TEXT\",1,null,0,0],[3,\"binding_hash\",\"TEXT\",1,null,0,0]],\"foreign_keys\":[]},\"metadata\":{\"table_xin"
    "fo\":[[0,\"id\",\"INTEGER\",0,null,1,0],[1,\"body\",\"TEXT\",1,null,0,0]],\"foreign_keys\":[]}},\"indexes\":{\"han"
    "dles\":{\"sqlite_autoindex_handles_1\":{\"unique\":1,\"origin\":\"pk\",\"partial\":0,\"xinfo\":[[0,0,\"key\",0,\"BIN"
    "ARY\",1],[1,-1,null,0,\"BINARY\",0]]}}}}]},\"AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1\":{\"owner_scope\":\"C"
    "OMPONENT_ONLY\",\"kind\":\"risk_lock\",\"owner_tables\":[\"risk_lock\",\"risk_lock_events\",\"risk_lock_trigger_"
    "seq\",\"risk_lock_safety_contracts\",\"risk_lock_safety_observations\"],\"safe15_activation_names\":[\"risk_"
    "lock_safety_contracts\",\"risk_lock_safety_observations\",\"trg_risk_lock_safety_contracts_no_update\",\"t"
    "rg_risk_lock_safety_contracts_no_delete\",\"trg_risk_lock_safety_observations_no_update\",\"trg_risk_loc"
    "k_safety_observations_no_delete\"],\"variants\":[{\"objects\":[{\"type\":\"index\",\"name\":\"ix_risk_lock_statu"
    "s\",\"table_name\":\"risk_lock\",\"sql\":\"CREATE INDEX ix_risk_lock_status ON risk_lock(status, triggered_a"
    "t)\"},{\"type\":\"index\",\"name\":\"sqlite_autoindex_risk_lock_1\",\"table_name\":\"risk_lock\",\"sql\":null},{\"ty"
    "pe\":\"index\",\"name\":\"sqlite_autoindex_risk_lock_events_1\",\"table_name\":\"risk_lock_events\",\"sql\":null}"
    ",{\"type\":\"index\",\"name\":\"sqlite_autoindex_risk_lock_trigger_seq_1\",\"table_name\":\"risk_lock_trigger_s"
    "eq\",\"sql\":null},{\"type\":\"table\",\"name\":\"risk_lock\",\"table_name\":\"risk_lock\",\"sql\":\"CREATE TABLE risk"
    "_lock (\\n                  lock_id             TEXT PRIMARY KEY,   -- risk-lock- + sha256(rule+tradi"
    "ng_day+指标快照摘要)[:32]\\n                  rule                TEXT NOT NULL,      -- R1..R14\\n         "
    "         mode                TEXT NOT NULL CHECK (mode IN ('RESEARCH_ONLY','REDUCE_ONLY')),\\n       "
    "           metric_value        TEXT,               -- 触发时指标值（Decimal 字符串/JSON）\\n                  th"
    "reshold           TEXT,\\n                  snapshot_ref        TEXT,               -- 行情/账户快照引用\\n   "
    "               risk_policy_version INTEGER NOT NULL,\\n                  trading_day         TEXT NOT"
    " NULL,\\n                  triggered_at        TEXT NOT NULL,\\n                  recovery            "
    "TEXT NOT NULL CHECK (recovery IN ('USER_ACKNOWLEDGE','NEXT_TRADING_DAY_RECHECK','EXPLICIT_RELEASE_RE"
    "CHECK')),\\n                  status              TEXT NOT NULL CHECK (status IN ('ACTIVE','RELEASED'"
    ")),\\n                  released_at         TEXT,\\n                  release_evidence    TEXT\\n      "
    "          )\"},{\"type\":\"table\",\"name\":\"risk_lock_events\",\"table_name\":\"risk_lock_events\",\"sql\":\"CREAT"
    "E TABLE risk_lock_events (\\n                  seq INTEGER PRIMARY KEY AUTOINCREMENT,\\n              "
    "    lock_id TEXT NOT NULL,\\n                  phase TEXT NOT NULL CHECK(phase IN ('TRIGGER','RELEASE"
    "')),\\n                  payload TEXT NOT NULL,\\n                  digest TEXT NOT NULL,\\n           "
    "       UNIQUE(lock_id,phase)\\n                )\"},{\"type\":\"table\",\"name\":\"risk_lock_trigger_seq\",\"ta"
    "ble_name\":\"risk_lock_trigger_seq\",\"sql\":\"CREATE TABLE risk_lock_trigger_seq (\\n                  rul"
    "e        TEXT NOT NULL,\\n                  trading_day TEXT NOT NULL,\\n                  last_seq   "
    " INTEGER NOT NULL,\\n                  PRIMARY KEY (rule, trading_day)\\n                )\"},{\"type\":\""
    "table\",\"name\":\"sqlite_sequence\",\"table_name\":\"sqlite_sequence\",\"sql\":\"CREATE TABLE sqlite_sequence(n"
    "ame,seq)\"},{\"type\":\"trigger\",\"name\":\"trg_risk_lock_events_no_delete\",\"table_name\":\"risk_lock_events\""
    ",\"sql\":\"CREATE TRIGGER trg_risk_lock_events_no_delete BEFORE DELETE ON risk_lock_events\\n           "
    "     BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END\"},{\"type\":\"trigger\",\"name\":\"trg_risk_"
    "lock_events_no_update\",\"table_name\":\"risk_lock_events\",\"sql\":\"CREATE TRIGGER trg_risk_lock_events_no"
    "_update BEFORE UPDATE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_AP"
    "PEND_ONLY'); END\"}],\"tables\":{\"risk_lock\":{\"table_xinfo\":[[0,\"lock_id\",\"TEXT\",0,null,1,0],[1,\"rule\","
    "\"TEXT\",1,null,0,0],[2,\"mode\",\"TEXT\",1,null,0,0],[3,\"metric_value\",\"TEXT\",0,null,0,0],[4,\"threshold\","
    "\"TEXT\",0,null,0,0],[5,\"snapshot_ref\",\"TEXT\",0,null,0,0],[6,\"risk_policy_version\",\"INTEGER\",1,null,0,"
    "0],[7,\"trading_day\",\"TEXT\",1,null,0,0],[8,\"triggered_at\",\"TEXT\",1,null,0,0],[9,\"recovery\",\"TEXT\",1,n"
    "ull,0,0],[10,\"status\",\"TEXT\",1,null,0,0],[11,\"released_at\",\"TEXT\",0,null,0,0],[12,\"release_evidence\""
    ",\"TEXT\",0,null,0,0]],\"foreign_keys\":[]},\"risk_lock_events\":{\"table_xinfo\":[[0,\"seq\",\"INTEGER\",0,null"
    ",1,0],[1,\"lock_id\",\"TEXT\",1,null,0,0],[2,\"phase\",\"TEXT\",1,null,0,0],[3,\"payload\",\"TEXT\",1,null,0,0],"
    "[4,\"digest\",\"TEXT\",1,null,0,0]],\"foreign_keys\":[]},\"risk_lock_trigger_seq\":{\"table_xinfo\":[[0,\"rule\""
    ",\"TEXT\",1,null,1,0],[1,\"trading_day\",\"TEXT\",1,null,2,0],[2,\"last_seq\",\"INTEGER\",1,null,0,0]],\"foreig"
    "n_keys\":[]},\"sqlite_sequence\":{\"table_xinfo\":[[0,\"name\",\"\",0,null,0,0],[1,\"seq\",\"\",0,null,0,0]],\"for"
    "eign_keys\":[]}},\"indexes\":{\"risk_lock\":{\"ix_risk_lock_status\":{\"unique\":0,\"origin\":\"c\",\"partial\":0,\""
    "xinfo\":[[0,10,\"status\",0,\"BINARY\",1],[1,8,\"triggered_at\",0,\"BINARY\",1],[2,-1,null,0,\"BINARY\",0]]},\"s"
    "qlite_autoindex_risk_lock_1\":{\"unique\":1,\"origin\":\"pk\",\"partial\":0,\"xinfo\":[[0,0,\"lock_id\",0,\"BINARY"
    "\",1],[1,-1,null,0,\"BINARY\",0]]}},\"risk_lock_events\":{\"sqlite_autoindex_risk_lock_events_1\":{\"unique\""
    ":1,\"origin\":\"u\",\"partial\":0,\"xinfo\":[[0,1,\"lock_id\",0,\"BINARY\",1],[1,2,\"phase\",0,\"BINARY\",1],[2,-1,n"
    "ull,0,\"BINARY\",0]]}},\"risk_lock_trigger_seq\":{\"sqlite_autoindex_risk_lock_trigger_seq_1\":{\"unique\":1"
    ",\"origin\":\"pk\",\"partial\":0,\"xinfo\":[[0,0,\"rule\",0,\"BINARY\",1],[1,1,\"trading_day\",0,\"BINARY\",1],[2,-1"
    ",null,0,\"BINARY\",0]]}}}},{\"objects\":[{\"type\":\"index\",\"name\":\"ix_risk_lock_status\",\"table_name\":\"risk"
    "_lock\",\"sql\":\"CREATE INDEX ix_risk_lock_status ON risk_lock(status, triggered_at)\"},{\"type\":\"index\","
    "\"name\":\"sqlite_autoindex_risk_lock_1\",\"table_name\":\"risk_lock\",\"sql\":null},{\"type\":\"index\",\"name\":\"s"
    "qlite_autoindex_risk_lock_events_1\",\"table_name\":\"risk_lock_events\",\"sql\":null},{\"type\":\"index\",\"nam"
    "e\":\"sqlite_autoindex_risk_lock_safety_contracts_1\",\"table_name\":\"risk_lock_safety_contracts\",\"sql\":n"
    "ull},{\"type\":\"index\",\"name\":\"sqlite_autoindex_risk_lock_safety_observations_1\",\"table_name\":\"risk_lo"
    "ck_safety_observations\",\"sql\":null},{\"type\":\"index\",\"name\":\"sqlite_autoindex_risk_lock_trigger_seq_1"
    "\",\"table_name\":\"risk_lock_trigger_seq\",\"sql\":null},{\"type\":\"table\",\"name\":\"risk_lock\",\"table_name\":\""
    "risk_lock\",\"sql\":\"CREATE TABLE risk_lock (\\n                  lock_id             TEXT PRIMARY KEY, "
    "  -- risk-lock- + sha256(rule+trading_day+指标快照摘要)[:32]\\n                  rule                TEXT N"
    "OT NULL,      -- R1..R14\\n                  mode                TEXT NOT NULL CHECK (mode IN ('RESEA"
    "RCH_ONLY','REDUCE_ONLY')),\\n                  metric_value        TEXT,               -- 触发时指标值（Deci"
    "mal 字符串/JSON）\\n                  threshold           TEXT,\\n                  snapshot_ref        TE"
    "XT,               -- 行情/账户快照引用\\n                  risk_policy_version INTEGER NOT NULL,\\n           "
    "       trading_day         TEXT NOT NULL,\\n                  triggered_at        TEXT NOT NULL,\\n   "
    "               recovery            TEXT NOT NULL CHECK (recovery IN ('USER_ACKNOWLEDGE','NEXT_TRADIN"
    "G_DAY_RECHECK','EXPLICIT_RELEASE_RECHECK')),\\n                  status              TEXT NOT NULL CH"
    "ECK (status IN ('ACTIVE','RELEASED')),\\n                  released_at         TEXT,\\n               "
    "   release_evidence    TEXT\\n                )\"},{\"type\":\"table\",\"name\":\"risk_lock_events\",\"table_na"
    "me\":\"risk_lock_events\",\"sql\":\"CREATE TABLE risk_lock_events (\\n                  seq INTEGER PRIMARY"
    " KEY AUTOINCREMENT,\\n                  lock_id TEXT NOT NULL,\\n                  phase TEXT NOT NULL"
    " CHECK(phase IN ('TRIGGER','RELEASE')),\\n                  payload TEXT NOT NULL,\\n                 "
    " digest TEXT NOT NULL,\\n                  UNIQUE(lock_id,phase)\\n                )\"},{\"type\":\"table\""
    ",\"name\":\"risk_lock_safety_contracts\",\"table_name\":\"risk_lock_safety_contracts\",\"sql\":\"CREATE TABLE r"
    "isk_lock_safety_contracts (lock_id TEXT PRIMARY KEY REFERENCES risk_lock(lock_id),payload TEXT NOT N"
    "ULL,digest TEXT NOT NULL)\"},{\"type\":\"table\",\"name\":\"risk_lock_safety_observations\",\"table_name\":\"ris"
    "k_lock_safety_observations\",\"sql\":\"CREATE TABLE risk_lock_safety_observations (lock_id TEXT NOT NULL"
    " REFERENCES risk_lock(lock_id),ordinal INTEGER NOT NULL,previous_digest TEXT,payload TEXT NOT NULL,d"
    "igest TEXT NOT NULL,PRIMARY KEY(lock_id,ordinal))\"},{\"type\":\"table\",\"name\":\"risk_lock_trigger_seq\",\""
    "table_name\":\"risk_lock_trigger_seq\",\"sql\":\"CREATE TABLE risk_lock_trigger_seq (\\n                  r"
    "ule        TEXT NOT NULL,\\n                  trading_day TEXT NOT NULL,\\n                  last_seq "
    "   INTEGER NOT NULL,\\n                  PRIMARY KEY (rule, trading_day)\\n                )\"},{\"type\""
    ":\"table\",\"name\":\"sqlite_sequence\",\"table_name\":\"sqlite_sequence\",\"sql\":\"CREATE TABLE sqlite_sequence"
    "(name,seq)\"},{\"type\":\"trigger\",\"name\":\"trg_risk_lock_events_no_delete\",\"table_name\":\"risk_lock_event"
    "s\",\"sql\":\"CREATE TRIGGER trg_risk_lock_events_no_delete BEFORE DELETE ON risk_lock_events\\n         "
    "       BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END\"},{\"type\":\"trigger\",\"name\":\"trg_ris"
    "k_lock_events_no_update\",\"table_name\":\"risk_lock_events\",\"sql\":\"CREATE TRIGGER trg_risk_lock_events_"
    "no_update BEFORE UPDATE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_"
    "APPEND_ONLY'); END\"},{\"type\":\"trigger\",\"name\":\"trg_risk_lock_safety_contracts_no_delete\",\"table_name"
    "\":\"risk_lock_safety_contracts\",\"sql\":\"CREATE TRIGGER trg_risk_lock_safety_contracts_no_delete BEFORE"
    " DELETE ON risk_lock_safety_contracts BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END\"},{\""
    "type\":\"trigger\",\"name\":\"trg_risk_lock_safety_contracts_no_update\",\"table_name\":\"risk_lock_safety_con"
    "tracts\",\"sql\":\"CREATE TRIGGER trg_risk_lock_safety_contracts_no_update BEFORE UPDATE ON risk_lock_sa"
    "fety_contracts BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END\"},{\"type\":\"trigger\",\"name\":"
    "\"trg_risk_lock_safety_observations_no_delete\",\"table_name\":\"risk_lock_safety_observations\",\"sql\":\"CR"
    "EATE TRIGGER trg_risk_lock_safety_observations_no_delete BEFORE DELETE ON risk_lock_safety_observati"
    "ons BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END\"},{\"type\":\"trigger\",\"name\":\"trg_risk_l"
    "ock_safety_observations_no_update\",\"table_name\":\"risk_lock_safety_observations\",\"sql\":\"CREATE TRIGGE"
    "R trg_risk_lock_safety_observations_no_update BEFORE UPDATE ON risk_lock_safety_observations BEGIN S"
    "ELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END\"}],\"tables\":{\"risk_lock\":{\"table_xinfo\":[[0,\"lock"
    "_id\",\"TEXT\",0,null,1,0],[1,\"rule\",\"TEXT\",1,null,0,0],[2,\"mode\",\"TEXT\",1,null,0,0],[3,\"metric_value\","
    "\"TEXT\",0,null,0,0],[4,\"threshold\",\"TEXT\",0,null,0,0],[5,\"snapshot_ref\",\"TEXT\",0,null,0,0],[6,\"risk_p"
    "olicy_version\",\"INTEGER\",1,null,0,0],[7,\"trading_day\",\"TEXT\",1,null,0,0],[8,\"triggered_at\",\"TEXT\",1,"
    "null,0,0],[9,\"recovery\",\"TEXT\",1,null,0,0],[10,\"status\",\"TEXT\",1,null,0,0],[11,\"released_at\",\"TEXT\","
    "0,null,0,0],[12,\"release_evidence\",\"TEXT\",0,null,0,0]],\"foreign_keys\":[]},\"risk_lock_events\":{\"table"
    "_xinfo\":[[0,\"seq\",\"INTEGER\",0,null,1,0],[1,\"lock_id\",\"TEXT\",1,null,0,0],[2,\"phase\",\"TEXT\",1,null,0,0"
    "],[3,\"payload\",\"TEXT\",1,null,0,0],[4,\"digest\",\"TEXT\",1,null,0,0]],\"foreign_keys\":[]},\"risk_lock_safe"
    "ty_contracts\":{\"table_xinfo\":[[0,\"lock_id\",\"TEXT\",0,null,1,0],[1,\"payload\",\"TEXT\",1,null,0,0],[2,\"di"
    "gest\",\"TEXT\",1,null,0,0]],\"foreign_keys\":[[0,0,\"risk_lock\",\"lock_id\",\"lock_id\",\"NO ACTION\",\"NO ACTIO"
    "N\",\"NONE\"]]},\"risk_lock_safety_observations\":{\"table_xinfo\":[[0,\"lock_id\",\"TEXT\",1,null,1,0],[1,\"ord"
    "inal\",\"INTEGER\",1,null,2,0],[2,\"previous_digest\",\"TEXT\",0,null,0,0],[3,\"payload\",\"TEXT\",1,null,0,0],"
    "[4,\"digest\",\"TEXT\",1,null,0,0]],\"foreign_keys\":[[0,0,\"risk_lock\",\"lock_id\",\"lock_id\",\"NO ACTION\",\"NO"
    " ACTION\",\"NONE\"]]},\"risk_lock_trigger_seq\":{\"table_xinfo\":[[0,\"rule\",\"TEXT\",1,null,1,0],[1,\"trading_"
    "day\",\"TEXT\",1,null,2,0],[2,\"last_seq\",\"INTEGER\",1,null,0,0]],\"foreign_keys\":[]},\"sqlite_sequence\":{\""
    "table_xinfo\":[[0,\"name\",\"\",0,null,0,0],[1,\"seq\",\"\",0,null,0,0]],\"foreign_keys\":[]}},\"indexes\":{\"risk"
    "_lock\":{\"ix_risk_lock_status\":{\"unique\":0,\"origin\":\"c\",\"partial\":0,\"xinfo\":[[0,10,\"status\",0,\"BINARY"
    "\",1],[1,8,\"triggered_at\",0,\"BINARY\",1],[2,-1,null,0,\"BINARY\",0]]},\"sqlite_autoindex_risk_lock_1\":{\"u"
    "nique\":1,\"origin\":\"pk\",\"partial\":0,\"xinfo\":[[0,0,\"lock_id\",0,\"BINARY\",1],[1,-1,null,0,\"BINARY\",0]]}}"
    ",\"risk_lock_events\":{\"sqlite_autoindex_risk_lock_events_1\":{\"unique\":1,\"origin\":\"u\",\"partial\":0,\"xin"
    "fo\":[[0,1,\"lock_id\",0,\"BINARY\",1],[1,2,\"phase\",0,\"BINARY\",1],[2,-1,null,0,\"BINARY\",0]]}},\"risk_lock_"
    "safety_contracts\":{\"sqlite_autoindex_risk_lock_safety_contracts_1\":{\"unique\":1,\"origin\":\"pk\",\"partia"
    "l\":0,\"xinfo\":[[0,0,\"lock_id\",0,\"BINARY\",1],[1,-1,null,0,\"BINARY\",0]]}},\"risk_lock_safety_observation"
    "s\":{\"sqlite_autoindex_risk_lock_safety_observations_1\":{\"unique\":1,\"origin\":\"pk\",\"partial\":0,\"xinfo\""
    ":[[0,0,\"lock_id\",0,\"BINARY\",1],[1,1,\"ordinal\",0,\"BINARY\",1],[2,-1,null,0,\"BINARY\",0]]}},\"risk_lock_t"
    "rigger_seq\":{\"sqlite_autoindex_risk_lock_trigger_seq_1\":{\"unique\":1,\"origin\":\"pk\",\"partial\":0,\"xinfo"
    "\":[[0,0,\"rule\",0,\"BINARY\",1],[1,1,\"trading_day\",0,\"BINARY\",1],[2,-1,null,0,\"BINARY\",0]]}}}}]},\"AQN-S"
    "QLITE-OWNER-SCHEMA/RISK-LOCK/SAFE15-ADDITIVE/1\":{\"owner_scope\":\"COMPONENT_ONLY\",\"kind\":\"risk_lock\",\""
    "owner_tables\":[\"risk_lock\",\"risk_lock_events\",\"risk_lock_trigger_seq\",\"risk_lock_safety_contracts\",\""
    "risk_lock_safety_observations\"],\"safe15_activation_names\":[\"risk_lock_safety_contracts\",\"risk_lock_s"
    "afety_observations\",\"trg_risk_lock_safety_contracts_no_update\",\"trg_risk_lock_safety_contracts_no_de"
    "lete\",\"trg_risk_lock_safety_observations_no_update\",\"trg_risk_lock_safety_observations_no_delete\"],\""
    "variants\":[{\"objects\":[{\"type\":\"index\",\"name\":\"ix_risk_lock_status\",\"table_name\":\"risk_lock\",\"sql\":\""
    "CREATE INDEX ix_risk_lock_status ON risk_lock(status, triggered_at)\"},{\"type\":\"index\",\"name\":\"sqlite"
    "_autoindex_risk_lock_1\",\"table_name\":\"risk_lock\",\"sql\":null},{\"type\":\"index\",\"name\":\"sqlite_autoinde"
    "x_risk_lock_events_1\",\"table_name\":\"risk_lock_events\",\"sql\":null},{\"type\":\"index\",\"name\":\"sqlite_aut"
    "oindex_risk_lock_safety_contracts_1\",\"table_name\":\"risk_lock_safety_contracts\",\"sql\":null},{\"type\":\""
    "index\",\"name\":\"sqlite_autoindex_risk_lock_safety_observations_1\",\"table_name\":\"risk_lock_safety_obse"
    "rvations\",\"sql\":null},{\"type\":\"index\",\"name\":\"sqlite_autoindex_risk_lock_trigger_seq_1\",\"table_name\""
    ":\"risk_lock_trigger_seq\",\"sql\":null},{\"type\":\"table\",\"name\":\"risk_lock\",\"table_name\":\"risk_lock\",\"sq"
    "l\":\"CREATE TABLE risk_lock (\\n                  lock_id             TEXT PRIMARY KEY,   -- risk-lock"
    "- + sha256(rule+trading_day+指标快照摘要)[:32]\\n                  rule                TEXT NOT NULL,      "
    "-- R1..R14\\n                  mode                TEXT NOT NULL CHECK (mode IN ('RESEARCH_ONLY','RED"
    "UCE_ONLY')),\\n                  metric_value        TEXT,               -- 触发时指标值（Decimal 字符串/JSON）\\"
    "n                  threshold           TEXT,\\n                  snapshot_ref        TEXT,           "
    "    -- 行情/账户快照引用\\n                  risk_policy_version INTEGER NOT NULL,\\n                  trading"
    "_day         TEXT NOT NULL,\\n                  triggered_at        TEXT NOT NULL,\\n                 "
    " recovery            TEXT NOT NULL CHECK (recovery IN ('USER_ACKNOWLEDGE','NEXT_TRADING_DAY_RECHECK'"
    ",'EXPLICIT_RELEASE_RECHECK')),\\n                  status              TEXT NOT NULL CHECK (status IN"
    " ('ACTIVE','RELEASED')),\\n                  released_at         TEXT,\\n                  release_evi"
    "dence    TEXT\\n                )\"},{\"type\":\"table\",\"name\":\"risk_lock_events\",\"table_name\":\"risk_lock"
    "_events\",\"sql\":\"CREATE TABLE risk_lock_events (\\n                  seq INTEGER PRIMARY KEY AUTOINCRE"
    "MENT,\\n                  lock_id TEXT NOT NULL,\\n                  phase TEXT NOT NULL CHECK(phase I"
    "N ('TRIGGER','RELEASE')),\\n                  payload TEXT NOT NULL,\\n                  digest TEXT N"
    "OT NULL,\\n                  UNIQUE(lock_id,phase)\\n                )\"},{\"type\":\"table\",\"name\":\"risk_"
    "lock_safety_contracts\",\"table_name\":\"risk_lock_safety_contracts\",\"sql\":\"CREATE TABLE risk_lock_safet"
    "y_contracts (lock_id TEXT PRIMARY KEY REFERENCES risk_lock(lock_id),payload TEXT NOT NULL,digest TEX"
    "T NOT NULL)\"},{\"type\":\"table\",\"name\":\"risk_lock_safety_observations\",\"table_name\":\"risk_lock_safety_"
    "observations\",\"sql\":\"CREATE TABLE risk_lock_safety_observations (lock_id TEXT NOT NULL REFERENCES ri"
    "sk_lock(lock_id),ordinal INTEGER NOT NULL,previous_digest TEXT,payload TEXT NOT NULL,digest TEXT NOT"
    " NULL,PRIMARY KEY(lock_id,ordinal))\"},{\"type\":\"table\",\"name\":\"risk_lock_trigger_seq\",\"table_name\":\"r"
    "isk_lock_trigger_seq\",\"sql\":\"CREATE TABLE risk_lock_trigger_seq (\\n                  rule        TEX"
    "T NOT NULL,\\n                  trading_day TEXT NOT NULL,\\n                  last_seq    INTEGER NOT"
    " NULL,\\n                  PRIMARY KEY (rule, trading_day)\\n                )\"},{\"type\":\"table\",\"name"
    "\":\"sqlite_sequence\",\"table_name\":\"sqlite_sequence\",\"sql\":\"CREATE TABLE sqlite_sequence(name,seq)\"},{"
    "\"type\":\"trigger\",\"name\":\"trg_risk_lock_events_no_delete\",\"table_name\":\"risk_lock_events\",\"sql\":\"CREA"
    "TE TRIGGER trg_risk_lock_events_no_delete BEFORE DELETE ON risk_lock_events\\n                BEGIN S"
    "ELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END\"},{\"type\":\"trigger\",\"name\":\"trg_risk_lock_events_"
    "no_update\",\"table_name\":\"risk_lock_events\",\"sql\":\"CREATE TRIGGER trg_risk_lock_events_no_update BEFO"
    "RE UPDATE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY');"
    " END\"},{\"type\":\"trigger\",\"name\":\"trg_risk_lock_safety_contracts_no_delete\",\"table_name\":\"risk_lock_s"
    "afety_contracts\",\"sql\":\"CREATE TRIGGER trg_risk_lock_safety_contracts_no_delete BEFORE DELETE ON ris"
    "k_lock_safety_contracts BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END\"},{\"type\":\"trigger"
    "\",\"name\":\"trg_risk_lock_safety_contracts_no_update\",\"table_name\":\"risk_lock_safety_contracts\",\"sql\":"
    "\"CREATE TRIGGER trg_risk_lock_safety_contracts_no_update BEFORE UPDATE ON risk_lock_safety_contracts"
    " BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END\"},{\"type\":\"trigger\",\"name\":\"trg_risk_lock"
    "_safety_observations_no_delete\",\"table_name\":\"risk_lock_safety_observations\",\"sql\":\"CREATE TRIGGER t"
    "rg_risk_lock_safety_observations_no_delete BEFORE DELETE ON risk_lock_safety_observations BEGIN SELE"
    "CT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END\"},{\"type\":\"trigger\",\"name\":\"trg_risk_lock_safety_obs"
    "ervations_no_update\",\"table_name\":\"risk_lock_safety_observations\",\"sql\":\"CREATE TRIGGER trg_risk_loc"
    "k_safety_observations_no_update BEFORE UPDATE ON risk_lock_safety_observations BEGIN SELECT RAISE(AB"
    "ORT,'SOURCE_FACTS_APPEND_ONLY'); END\"}],\"tables\":{\"risk_lock\":{\"table_xinfo\":[[0,\"lock_id\",\"TEXT\",0,"
    "null,1,0],[1,\"rule\",\"TEXT\",1,null,0,0],[2,\"mode\",\"TEXT\",1,null,0,0],[3,\"metric_value\",\"TEXT\",0,null,"
    "0,0],[4,\"threshold\",\"TEXT\",0,null,0,0],[5,\"snapshot_ref\",\"TEXT\",0,null,0,0],[6,\"risk_policy_version\""
    ",\"INTEGER\",1,null,0,0],[7,\"trading_day\",\"TEXT\",1,null,0,0],[8,\"triggered_at\",\"TEXT\",1,null,0,0],[9,\""
    "recovery\",\"TEXT\",1,null,0,0],[10,\"status\",\"TEXT\",1,null,0,0],[11,\"released_at\",\"TEXT\",0,null,0,0],[1"
    "2,\"release_evidence\",\"TEXT\",0,null,0,0]],\"foreign_keys\":[]},\"risk_lock_events\":{\"table_xinfo\":[[0,\"s"
    "eq\",\"INTEGER\",0,null,1,0],[1,\"lock_id\",\"TEXT\",1,null,0,0],[2,\"phase\",\"TEXT\",1,null,0,0],[3,\"payload\""
    ",\"TEXT\",1,null,0,0],[4,\"digest\",\"TEXT\",1,null,0,0]],\"foreign_keys\":[]},\"risk_lock_safety_contracts\":"
    "{\"table_xinfo\":[[0,\"lock_id\",\"TEXT\",0,null,1,0],[1,\"payload\",\"TEXT\",1,null,0,0],[2,\"digest\",\"TEXT\",1"
    ",null,0,0]],\"foreign_keys\":[[0,0,\"risk_lock\",\"lock_id\",\"lock_id\",\"NO ACTION\",\"NO ACTION\",\"NONE\"]]},\""
    "risk_lock_safety_observations\":{\"table_xinfo\":[[0,\"lock_id\",\"TEXT\",1,null,1,0],[1,\"ordinal\",\"INTEGER"
    "\",1,null,2,0],[2,\"previous_digest\",\"TEXT\",0,null,0,0],[3,\"payload\",\"TEXT\",1,null,0,0],[4,\"digest\",\"T"
    "EXT\",1,null,0,0]],\"foreign_keys\":[[0,0,\"risk_lock\",\"lock_id\",\"lock_id\",\"NO ACTION\",\"NO ACTION\",\"NONE"
    "\"]]},\"risk_lock_trigger_seq\":{\"table_xinfo\":[[0,\"rule\",\"TEXT\",1,null,1,0],[1,\"trading_day\",\"TEXT\",1,"
    "null,2,0],[2,\"last_seq\",\"INTEGER\",1,null,0,0]],\"foreign_keys\":[]},\"sqlite_sequence\":{\"table_xinfo\":["
    "[0,\"name\",\"\",0,null,0,0],[1,\"seq\",\"\",0,null,0,0]],\"foreign_keys\":[]}},\"indexes\":{\"risk_lock\":{\"ix_ri"
    "sk_lock_status\":{\"unique\":0,\"origin\":\"c\",\"partial\":0,\"xinfo\":[[0,10,\"status\",0,\"BINARY\",1],[1,8,\"tri"
    "ggered_at\",0,\"BINARY\",1],[2,-1,null,0,\"BINARY\",0]]},\"sqlite_autoindex_risk_lock_1\":{\"unique\":1,\"orig"
    "in\":\"pk\",\"partial\":0,\"xinfo\":[[0,0,\"lock_id\",0,\"BINARY\",1],[1,-1,null,0,\"BINARY\",0]]}},\"risk_lock_ev"
    "ents\":{\"sqlite_autoindex_risk_lock_events_1\":{\"unique\":1,\"origin\":\"u\",\"partial\":0,\"xinfo\":[[0,1,\"loc"
    "k_id\",0,\"BINARY\",1],[1,2,\"phase\",0,\"BINARY\",1],[2,-1,null,0,\"BINARY\",0]]}},\"risk_lock_safety_contrac"
    "ts\":{\"sqlite_autoindex_risk_lock_safety_contracts_1\":{\"unique\":1,\"origin\":\"pk\",\"partial\":0,\"xinfo\":["
    "[0,0,\"lock_id\",0,\"BINARY\",1],[1,-1,null,0,\"BINARY\",0]]}},\"risk_lock_safety_observations\":{\"sqlite_au"
    "toindex_risk_lock_safety_observations_1\":{\"unique\":1,\"origin\":\"pk\",\"partial\":0,\"xinfo\":[[0,0,\"lock_i"
    "d\",0,\"BINARY\",1],[1,1,\"ordinal\",0,\"BINARY\",1],[2,-1,null,0,\"BINARY\",0]]}},\"risk_lock_trigger_seq\":{\""
    "sqlite_autoindex_risk_lock_trigger_seq_1\":{\"unique\":1,\"origin\":\"pk\",\"partial\":0,\"xinfo\":[[0,0,\"rule\""
    ",0,\"BINARY\",1],[1,1,\"trading_day\",0,\"BINARY\",1],[2,-1,null,0,\"BINARY\",0]]}}}}]}}"
)
_FROZEN_DESCRIPTORS = json.loads(_FROZEN_DESCRIPTOR_JSON)


_RISK_CLOSED_NAMESPACE_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-CLOSED-NAMESPACE/1"
_RISK_V8_NAMESPACE_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-OWNER-NAMESPACES/V8"
_RISK_CLOSED_VARIANTS_JSON = '{"CURRENT_NO_SAFE15_NO_LEGACY_QUOTA":{"groups":["RiskLockCore","Policy","EventCurrent","NavCurrent"],"objects":[{"type":"index","name":"ix_risk_events_round","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_round ON risk_events(round_key, event_id)"},{"type":"index","name":"ix_risk_events_type","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_type ON risk_events(type, event_id)"},{"type":"index","name":"ix_risk_lock_status","table_name":"risk_lock","sql":"CREATE INDEX ix_risk_lock_status ON risk_lock(status, triggered_at)"},{"type":"index","name":"sqlite_autoindex_daily_nav_snapshot_1","table_name":"daily_nav_snapshot","sql":null},{"type":"index","name":"sqlite_autoindex_event_projection_cursors_1","table_name":"event_projection_cursors","sql":null},{"type":"index","name":"sqlite_autoindex_high_water_mark_1","table_name":"high_water_mark","sql":null},{"type":"index","name":"sqlite_autoindex_nav_snapshot_recovery_1","table_name":"nav_snapshot_recovery","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_1","table_name":"risk_lock","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_events_1","table_name":"risk_lock_events","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_trigger_seq_1","table_name":"risk_lock_trigger_seq","sql":null},{"type":"index","name":"sqlite_autoindex_risk_policy_store_1","table_name":"risk_policy_store","sql":null},{"type":"index","name":"ux_risk_events_source","table_name":"risk_events","sql":"CREATE UNIQUE INDEX ux_risk_events_source ON risk_events(source, source_seq) WHERE source_seq IS NOT NULL"},{"type":"table","name":"daily_nav_snapshot","table_name":"daily_nav_snapshot","sql":"CREATE TABLE daily_nav_snapshot (\\n  trading_day   TEXT PRIMARY KEY,     -- YYYY-MM-DD，交易日历锚（D1）\\n  nav           TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  cash          TEXT NOT NULL,\\n  market_value  TEXT NOT NULL,\\n  status        TEXT NOT NULL CHECK (status IN (\'INDICATIVE\',\'INCOMPLETE\',\'UNAVAILABLE\')),\\n  marks_digest  TEXT,\\n  source        TEXT NOT NULL DEFAULT \'PORTFOLIO_VIEW\',\\n  created_at    TEXT NOT NULL\\n, observation TEXT)"},{"type":"table","name":"event_projection_cursors","table_name":"event_projection_cursors","sql":"CREATE TABLE event_projection_cursors(source TEXT PRIMARY KEY,seq INTEGER NOT NULL,digest TEXT)"},{"type":"table","name":"event_projection_meta","table_name":"event_projection_meta","sql":"CREATE TABLE event_projection_meta(id INTEGER PRIMARY KEY CHECK(id=1),generation TEXT NOT NULL,last_id INTEGER NOT NULL)"},{"type":"table","name":"high_water_mark","table_name":"high_water_mark","sql":"CREATE TABLE high_water_mark (\\n  account_key   TEXT PRIMARY KEY,\\n  value         TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  updated_at    TEXT NOT NULL\\n)"},{"type":"table","name":"nav_snapshot_recovery","table_name":"nav_snapshot_recovery","sql":"CREATE TABLE nav_snapshot_recovery (\\n  trading_day   TEXT PRIMARY KEY,     -- 缺口交易日（YYYY-MM-DD）\\n  reason        TEXT NOT NULL,\\n  created_at    TEXT NOT NULL\\n)"},{"type":"table","name":"risk_events","table_name":"risk_events","sql":"CREATE TABLE risk_events (\\n  event_id      INTEGER PRIMARY KEY AUTOINCREMENT,\\n  ts_utc        TEXT NOT NULL,\\n  trading_day   TEXT NOT NULL,\\n  type          TEXT NOT NULL,\\n  severity      TEXT NOT NULL CHECK (severity IN (\'INFO\',\'WARN\',\'BLOCK\')),\\n  round_key     TEXT,\\n  task_key      TEXT,\\n  symbol        TEXT,\\n  payload_json  TEXT NOT NULL,\\n  source        TEXT NOT NULL,\\n  source_seq    INTEGER,\\n  digest        TEXT,\\n  created_at    TEXT NOT NULL\\n, account_id TEXT NOT NULL DEFAULT \'\', time_basis TEXT NOT NULL DEFAULT \'LEGACY_TIME_UNCLASSIFIED\', occurred_at TEXT, references_json TEXT NOT NULL DEFAULT \'{}\', projection_hash TEXT)"},{"type":"table","name":"risk_lock","table_name":"risk_lock","sql":"CREATE TABLE risk_lock (\\n                  lock_id             TEXT PRIMARY KEY,   -- risk-lock- + sha256(rule+trading_day+指标快照摘要)[:32]\\n                  rule                TEXT NOT NULL,      -- R1..R14\\n                  mode                TEXT NOT NULL CHECK (mode IN (\'RESEARCH_ONLY\',\'REDUCE_ONLY\')),\\n                  metric_value        TEXT,               -- 触发时指标值（Decimal 字符串/JSON）\\n                  threshold           TEXT,\\n                  snapshot_ref        TEXT,               -- 行情/账户快照引用\\n                  risk_policy_version INTEGER NOT NULL,\\n                  trading_day         TEXT NOT NULL,\\n                  triggered_at        TEXT NOT NULL,\\n                  recovery            TEXT NOT NULL CHECK (recovery IN (\'USER_ACKNOWLEDGE\',\'NEXT_TRADING_DAY_RECHECK\',\'EXPLICIT_RELEASE_RECHECK\')),\\n                  status              TEXT NOT NULL CHECK (status IN (\'ACTIVE\',\'RELEASED\')),\\n                  released_at         TEXT,\\n                  release_evidence    TEXT\\n                )"},{"type":"table","name":"risk_lock_events","table_name":"risk_lock_events","sql":"CREATE TABLE risk_lock_events (\\n                  seq INTEGER PRIMARY KEY AUTOINCREMENT,\\n                  lock_id TEXT NOT NULL,\\n                  phase TEXT NOT NULL CHECK(phase IN (\'TRIGGER\',\'RELEASE\')),\\n                  payload TEXT NOT NULL,\\n                  digest TEXT NOT NULL,\\n                  UNIQUE(lock_id,phase)\\n                )"},{"type":"table","name":"risk_lock_trigger_seq","table_name":"risk_lock_trigger_seq","sql":"CREATE TABLE risk_lock_trigger_seq (\\n                  rule        TEXT NOT NULL,\\n                  trading_day TEXT NOT NULL,\\n                  last_seq    INTEGER NOT NULL,\\n                  PRIMARY KEY (rule, trading_day)\\n                )"},{"type":"table","name":"risk_policy_audit","table_name":"risk_policy_audit","sql":"CREATE TABLE risk_policy_audit (\\n  audit_id     INTEGER PRIMARY KEY AUTOINCREMENT,\\n  account_id   TEXT NOT NULL,\\n  version      INTEGER NOT NULL,\\n  actor        TEXT NOT NULL CHECK (actor IN (\'USER_SESSION\',\'SYSTEM_RECOVERY\')),\\n  patch_digest TEXT NOT NULL,\\n  created_at   TEXT NOT NULL,\\n  confirmation TEXT CHECK (confirmation IS NULL OR confirmation = \'USER_INTENT\')\\n)"},{"type":"table","name":"risk_policy_store","table_name":"risk_policy_store","sql":"CREATE TABLE risk_policy_store (\\n  account_id          TEXT PRIMARY KEY,\\n  policy_json         TEXT NOT NULL,\\n  risk_policy_version INTEGER NOT NULL,\\n  updated_at          TEXT NOT NULL\\n)"},{"type":"table","name":"sqlite_sequence","table_name":"sqlite_sequence","sql":"CREATE TABLE sqlite_sequence(name,seq)"},{"type":"trigger","name":"trg_risk_lock_events_no_delete","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_delete BEFORE DELETE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_events_no_update","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_update BEFORE UPDATE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_policy_audit_no_delete","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_delete\\nBEFORE DELETE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"},{"type":"trigger","name":"trg_risk_policy_audit_no_update","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_update\\nBEFORE UPDATE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"}],"tables":{"daily_nav_snapshot":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"nav","TEXT",1,null,0],[2,"cash","TEXT",1,null,0],[3,"market_value","TEXT",1,null,0],[4,"status","TEXT",1,null,0],[5,"marks_digest","TEXT",0,null,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0],[7,"created_at","TEXT",1,null,0],[8,"observation","TEXT",0,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"nav","TEXT",1,null,0,0],[2,"cash","TEXT",1,null,0,0],[3,"market_value","TEXT",1,null,0,0],[4,"status","TEXT",1,null,0,0],[5,"marks_digest","TEXT",0,null,0,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0,0],[7,"created_at","TEXT",1,null,0,0],[8,"observation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_daily_nav_snapshot_1",1,"pk",0]],"indexes":{"sqlite_autoindex_daily_nav_snapshot_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"event_projection_cursors":{"table_info":[[0,"source","TEXT",0,null,1],[1,"seq","INTEGER",1,null,0],[2,"digest","TEXT",0,null,0]],"table_xinfo":[[0,"source","TEXT",0,null,1,0],[1,"seq","INTEGER",1,null,0,0],[2,"digest","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_event_projection_cursors_1",1,"pk",0]],"indexes":{"sqlite_autoindex_event_projection_cursors_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"source",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"event_projection_meta":{"table_info":[[0,"id","INTEGER",0,null,1],[1,"generation","TEXT",1,null,0],[2,"last_id","INTEGER",1,null,0]],"table_xinfo":[[0,"id","INTEGER",0,null,1,0],[1,"generation","TEXT",1,null,0,0],[2,"last_id","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"high_water_mark":{"table_info":[[0,"account_key","TEXT",0,null,1],[1,"value","TEXT",1,null,0],[2,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_key","TEXT",0,null,1,0],[1,"value","TEXT",1,null,0,0],[2,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_high_water_mark_1",1,"pk",0]],"indexes":{"sqlite_autoindex_high_water_mark_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_key",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"nav_snapshot_recovery":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"reason","TEXT",1,null,0],[2,"created_at","TEXT",1,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"reason","TEXT",1,null,0,0],[2,"created_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_nav_snapshot_recovery_1",1,"pk",0]],"indexes":{"sqlite_autoindex_nav_snapshot_recovery_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_events":{"table_info":[[0,"event_id","INTEGER",0,null,1],[1,"ts_utc","TEXT",1,null,0],[2,"trading_day","TEXT",1,null,0],[3,"type","TEXT",1,null,0],[4,"severity","TEXT",1,null,0],[5,"round_key","TEXT",0,null,0],[6,"task_key","TEXT",0,null,0],[7,"symbol","TEXT",0,null,0],[8,"payload_json","TEXT",1,null,0],[9,"source","TEXT",1,null,0],[10,"source_seq","INTEGER",0,null,0],[11,"digest","TEXT",0,null,0],[12,"created_at","TEXT",1,null,0],[13,"account_id","TEXT",1,"\'\'",0],[14,"time_basis","TEXT",1,"\'LEGACY_TIME_UNCLASSIFIED\'",0],[15,"occurred_at","TEXT",0,null,0],[16,"references_json","TEXT",1,"\'{}\'",0],[17,"projection_hash","TEXT",0,null,0]],"table_xinfo":[[0,"event_id","INTEGER",0,null,1,0],[1,"ts_utc","TEXT",1,null,0,0],[2,"trading_day","TEXT",1,null,0,0],[3,"type","TEXT",1,null,0,0],[4,"severity","TEXT",1,null,0,0],[5,"round_key","TEXT",0,null,0,0],[6,"task_key","TEXT",0,null,0,0],[7,"symbol","TEXT",0,null,0,0],[8,"payload_json","TEXT",1,null,0,0],[9,"source","TEXT",1,null,0,0],[10,"source_seq","INTEGER",0,null,0,0],[11,"digest","TEXT",0,null,0,0],[12,"created_at","TEXT",1,null,0,0],[13,"account_id","TEXT",1,"\'\'",0,0],[14,"time_basis","TEXT",1,"\'LEGACY_TIME_UNCLASSIFIED\'",0,0],[15,"occurred_at","TEXT",0,null,0,0],[16,"references_json","TEXT",1,"\'{}\'",0,0],[17,"projection_hash","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_events_type",0,"c",0],[1,"ix_risk_events_round",0,"c",0],[2,"ux_risk_events_source",1,"c",1]],"indexes":{"ix_risk_events_type":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,3,"type",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ix_risk_events_round":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,5,"round_key",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ux_risk_events_source":{"unique":1,"origin":"c","partial":1,"xinfo":[[0,9,"source",0,"BINARY",1],[1,10,"source_seq",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock":{"table_info":[[0,"lock_id","TEXT",0,null,1],[1,"rule","TEXT",1,null,0],[2,"mode","TEXT",1,null,0],[3,"metric_value","TEXT",0,null,0],[4,"threshold","TEXT",0,null,0],[5,"snapshot_ref","TEXT",0,null,0],[6,"risk_policy_version","INTEGER",1,null,0],[7,"trading_day","TEXT",1,null,0],[8,"triggered_at","TEXT",1,null,0],[9,"recovery","TEXT",1,null,0],[10,"status","TEXT",1,null,0],[11,"released_at","TEXT",0,null,0],[12,"release_evidence","TEXT",0,null,0]],"table_xinfo":[[0,"lock_id","TEXT",0,null,1,0],[1,"rule","TEXT",1,null,0,0],[2,"mode","TEXT",1,null,0,0],[3,"metric_value","TEXT",0,null,0,0],[4,"threshold","TEXT",0,null,0,0],[5,"snapshot_ref","TEXT",0,null,0,0],[6,"risk_policy_version","INTEGER",1,null,0,0],[7,"trading_day","TEXT",1,null,0,0],[8,"triggered_at","TEXT",1,null,0,0],[9,"recovery","TEXT",1,null,0,0],[10,"status","TEXT",1,null,0,0],[11,"released_at","TEXT",0,null,0,0],[12,"release_evidence","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_lock_status",0,"c",0],[1,"sqlite_autoindex_risk_lock_1",1,"pk",0]],"indexes":{"ix_risk_lock_status":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,10,"status",0,"BINARY",1],[1,8,"triggered_at",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"sqlite_autoindex_risk_lock_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"lock_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_lock_events":{"table_info":[[0,"seq","INTEGER",0,null,1],[1,"lock_id","TEXT",1,null,0],[2,"phase","TEXT",1,null,0],[3,"payload","TEXT",1,null,0],[4,"digest","TEXT",1,null,0]],"table_xinfo":[[0,"seq","INTEGER",0,null,1,0],[1,"lock_id","TEXT",1,null,0,0],[2,"phase","TEXT",1,null,0,0],[3,"payload","TEXT",1,null,0,0],[4,"digest","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_events_1",1,"u",0]],"indexes":{"sqlite_autoindex_risk_lock_events_1":{"unique":1,"origin":"u","partial":0,"xinfo":[[0,1,"lock_id",0,"BINARY",1],[1,2,"phase",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock_trigger_seq":{"table_info":[[0,"rule","TEXT",1,null,1],[1,"trading_day","TEXT",1,null,2],[2,"last_seq","INTEGER",1,null,0]],"table_xinfo":[[0,"rule","TEXT",1,null,1,0],[1,"trading_day","TEXT",1,null,2,0],[2,"last_seq","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_trigger_seq_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_lock_trigger_seq_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"rule",0,"BINARY",1],[1,1,"trading_day",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_policy_audit":{"table_info":[[0,"audit_id","INTEGER",0,null,1],[1,"account_id","TEXT",1,null,0],[2,"version","INTEGER",1,null,0],[3,"actor","TEXT",1,null,0],[4,"patch_digest","TEXT",1,null,0],[5,"created_at","TEXT",1,null,0],[6,"confirmation","TEXT",0,null,0]],"table_xinfo":[[0,"audit_id","INTEGER",0,null,1,0],[1,"account_id","TEXT",1,null,0,0],[2,"version","INTEGER",1,null,0,0],[3,"actor","TEXT",1,null,0,0],[4,"patch_digest","TEXT",1,null,0,0],[5,"created_at","TEXT",1,null,0,0],[6,"confirmation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"risk_policy_store":{"table_info":[[0,"account_id","TEXT",0,null,1],[1,"policy_json","TEXT",1,null,0],[2,"risk_policy_version","INTEGER",1,null,0],[3,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_id","TEXT",0,null,1,0],[1,"policy_json","TEXT",1,null,0,0],[2,"risk_policy_version","INTEGER",1,null,0,0],[3,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_policy_store_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_policy_store_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"sqlite_sequence":{"table_info":[[0,"name","",0,null,0],[1,"seq","",0,null,0]],"table_xinfo":[[0,"name","",0,null,0,0],[1,"seq","",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}}}},"CURRENT_NO_SAFE15_WITH_LEGACY_QUOTA":{"groups":["RiskLockCore","Policy","EventCurrent","NavCurrent","QuotaCurrent"],"objects":[{"type":"index","name":"ix_quota_reservation_round","table_name":"round_quota_reservation","sql":"CREATE INDEX ix_quota_reservation_round ON round_quota_reservation(round_key, state)"},{"type":"index","name":"ix_risk_events_round","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_round ON risk_events(round_key, event_id)"},{"type":"index","name":"ix_risk_events_type","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_type ON risk_events(type, event_id)"},{"type":"index","name":"ix_risk_lock_status","table_name":"risk_lock","sql":"CREATE INDEX ix_risk_lock_status ON risk_lock(status, triggered_at)"},{"type":"index","name":"sqlite_autoindex_daily_nav_snapshot_1","table_name":"daily_nav_snapshot","sql":null},{"type":"index","name":"sqlite_autoindex_event_projection_cursors_1","table_name":"event_projection_cursors","sql":null},{"type":"index","name":"sqlite_autoindex_high_water_mark_1","table_name":"high_water_mark","sql":null},{"type":"index","name":"sqlite_autoindex_nav_snapshot_recovery_1","table_name":"nav_snapshot_recovery","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_1","table_name":"risk_lock","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_events_1","table_name":"risk_lock_events","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_trigger_seq_1","table_name":"risk_lock_trigger_seq","sql":null},{"type":"index","name":"sqlite_autoindex_risk_policy_store_1","table_name":"risk_policy_store","sql":null},{"type":"index","name":"sqlite_autoindex_round_quota_1","table_name":"round_quota","sql":null},{"type":"index","name":"sqlite_autoindex_round_quota_reservation_1","table_name":"round_quota_reservation","sql":null},{"type":"index","name":"ux_risk_events_source","table_name":"risk_events","sql":"CREATE UNIQUE INDEX ux_risk_events_source ON risk_events(source, source_seq) WHERE source_seq IS NOT NULL"},{"type":"table","name":"daily_nav_snapshot","table_name":"daily_nav_snapshot","sql":"CREATE TABLE daily_nav_snapshot (\\n  trading_day   TEXT PRIMARY KEY,     -- YYYY-MM-DD，交易日历锚（D1）\\n  nav           TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  cash          TEXT NOT NULL,\\n  market_value  TEXT NOT NULL,\\n  status        TEXT NOT NULL CHECK (status IN (\'INDICATIVE\',\'INCOMPLETE\',\'UNAVAILABLE\')),\\n  marks_digest  TEXT,\\n  source        TEXT NOT NULL DEFAULT \'PORTFOLIO_VIEW\',\\n  created_at    TEXT NOT NULL\\n, observation TEXT)"},{"type":"table","name":"event_projection_cursors","table_name":"event_projection_cursors","sql":"CREATE TABLE event_projection_cursors(source TEXT PRIMARY KEY,seq INTEGER NOT NULL,digest TEXT)"},{"type":"table","name":"event_projection_meta","table_name":"event_projection_meta","sql":"CREATE TABLE event_projection_meta(id INTEGER PRIMARY KEY CHECK(id=1),generation TEXT NOT NULL,last_id INTEGER NOT NULL)"},{"type":"table","name":"high_water_mark","table_name":"high_water_mark","sql":"CREATE TABLE high_water_mark (\\n  account_key   TEXT PRIMARY KEY,\\n  value         TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  updated_at    TEXT NOT NULL\\n)"},{"type":"table","name":"nav_snapshot_recovery","table_name":"nav_snapshot_recovery","sql":"CREATE TABLE nav_snapshot_recovery (\\n  trading_day   TEXT PRIMARY KEY,     -- 缺口交易日（YYYY-MM-DD）\\n  reason        TEXT NOT NULL,\\n  created_at    TEXT NOT NULL\\n)"},{"type":"table","name":"risk_events","table_name":"risk_events","sql":"CREATE TABLE risk_events (\\n  event_id      INTEGER PRIMARY KEY AUTOINCREMENT,\\n  ts_utc        TEXT NOT NULL,\\n  trading_day   TEXT NOT NULL,\\n  type          TEXT NOT NULL,\\n  severity      TEXT NOT NULL CHECK (severity IN (\'INFO\',\'WARN\',\'BLOCK\')),\\n  round_key     TEXT,\\n  task_key      TEXT,\\n  symbol        TEXT,\\n  payload_json  TEXT NOT NULL,\\n  source        TEXT NOT NULL,\\n  source_seq    INTEGER,\\n  digest        TEXT,\\n  created_at    TEXT NOT NULL\\n, account_id TEXT NOT NULL DEFAULT \'\', time_basis TEXT NOT NULL DEFAULT \'LEGACY_TIME_UNCLASSIFIED\', occurred_at TEXT, references_json TEXT NOT NULL DEFAULT \'{}\', projection_hash TEXT)"},{"type":"table","name":"risk_lock","table_name":"risk_lock","sql":"CREATE TABLE risk_lock (\\n                  lock_id             TEXT PRIMARY KEY,   -- risk-lock- + sha256(rule+trading_day+指标快照摘要)[:32]\\n                  rule                TEXT NOT NULL,      -- R1..R14\\n                  mode                TEXT NOT NULL CHECK (mode IN (\'RESEARCH_ONLY\',\'REDUCE_ONLY\')),\\n                  metric_value        TEXT,               -- 触发时指标值（Decimal 字符串/JSON）\\n                  threshold           TEXT,\\n                  snapshot_ref        TEXT,               -- 行情/账户快照引用\\n                  risk_policy_version INTEGER NOT NULL,\\n                  trading_day         TEXT NOT NULL,\\n                  triggered_at        TEXT NOT NULL,\\n                  recovery            TEXT NOT NULL CHECK (recovery IN (\'USER_ACKNOWLEDGE\',\'NEXT_TRADING_DAY_RECHECK\',\'EXPLICIT_RELEASE_RECHECK\')),\\n                  status              TEXT NOT NULL CHECK (status IN (\'ACTIVE\',\'RELEASED\')),\\n                  released_at         TEXT,\\n                  release_evidence    TEXT\\n                )"},{"type":"table","name":"risk_lock_events","table_name":"risk_lock_events","sql":"CREATE TABLE risk_lock_events (\\n                  seq INTEGER PRIMARY KEY AUTOINCREMENT,\\n                  lock_id TEXT NOT NULL,\\n                  phase TEXT NOT NULL CHECK(phase IN (\'TRIGGER\',\'RELEASE\')),\\n                  payload TEXT NOT NULL,\\n                  digest TEXT NOT NULL,\\n                  UNIQUE(lock_id,phase)\\n                )"},{"type":"table","name":"risk_lock_trigger_seq","table_name":"risk_lock_trigger_seq","sql":"CREATE TABLE risk_lock_trigger_seq (\\n                  rule        TEXT NOT NULL,\\n                  trading_day TEXT NOT NULL,\\n                  last_seq    INTEGER NOT NULL,\\n                  PRIMARY KEY (rule, trading_day)\\n                )"},{"type":"table","name":"risk_policy_audit","table_name":"risk_policy_audit","sql":"CREATE TABLE risk_policy_audit (\\n  audit_id     INTEGER PRIMARY KEY AUTOINCREMENT,\\n  account_id   TEXT NOT NULL,\\n  version      INTEGER NOT NULL,\\n  actor        TEXT NOT NULL CHECK (actor IN (\'USER_SESSION\',\'SYSTEM_RECOVERY\')),\\n  patch_digest TEXT NOT NULL,\\n  created_at   TEXT NOT NULL,\\n  confirmation TEXT CHECK (confirmation IS NULL OR confirmation = \'USER_INTENT\')\\n)"},{"type":"table","name":"risk_policy_store","table_name":"risk_policy_store","sql":"CREATE TABLE risk_policy_store (\\n  account_id          TEXT PRIMARY KEY,\\n  policy_json         TEXT NOT NULL,\\n  risk_policy_version INTEGER NOT NULL,\\n  updated_at          TEXT NOT NULL\\n)"},{"type":"table","name":"round_quota","table_name":"round_quota","sql":"CREATE TABLE round_quota (  round_key           TEXT PRIMARY KEY,  trading_day         TEXT NOT NULL,  risk_policy_version INTEGER NOT NULL,  bought_qty          INTEGER NOT NULL DEFAULT 0,  sold_qty            INTEGER NOT NULL DEFAULT 0,  total_qty           INTEGER NOT NULL DEFAULT 0,  orders_used         INTEGER NOT NULL DEFAULT 0,  buy_amount          TEXT NOT NULL DEFAULT \'0\',  updated_at          TEXT NOT NULL)"},{"type":"table","name":"round_quota_reservation","table_name":"round_quota_reservation","sql":"CREATE TABLE round_quota_reservation (  reservation_key TEXT PRIMARY KEY,  round_key       TEXT NOT NULL,  symbol          TEXT NOT NULL,  side            TEXT NOT NULL CHECK (side IN (\'BUY\',\'SELL\')),  qty             INTEGER NOT NULL,  amount          TEXT NOT NULL DEFAULT \'0\',  state           TEXT NOT NULL CHECK (state IN (\'ACTIVE\',\'SETTLED\',\'RELEASED\',\'UNKNOWN\')),  created_at      TEXT NOT NULL,  updated_at      TEXT NOT NULL)"},{"type":"table","name":"sqlite_sequence","table_name":"sqlite_sequence","sql":"CREATE TABLE sqlite_sequence(name,seq)"},{"type":"trigger","name":"trg_risk_lock_events_no_delete","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_delete BEFORE DELETE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_events_no_update","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_update BEFORE UPDATE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_policy_audit_no_delete","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_delete\\nBEFORE DELETE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"},{"type":"trigger","name":"trg_risk_policy_audit_no_update","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_update\\nBEFORE UPDATE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"}],"tables":{"daily_nav_snapshot":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"nav","TEXT",1,null,0],[2,"cash","TEXT",1,null,0],[3,"market_value","TEXT",1,null,0],[4,"status","TEXT",1,null,0],[5,"marks_digest","TEXT",0,null,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0],[7,"created_at","TEXT",1,null,0],[8,"observation","TEXT",0,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"nav","TEXT",1,null,0,0],[2,"cash","TEXT",1,null,0,0],[3,"market_value","TEXT",1,null,0,0],[4,"status","TEXT",1,null,0,0],[5,"marks_digest","TEXT",0,null,0,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0,0],[7,"created_at","TEXT",1,null,0,0],[8,"observation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_daily_nav_snapshot_1",1,"pk",0]],"indexes":{"sqlite_autoindex_daily_nav_snapshot_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"event_projection_cursors":{"table_info":[[0,"source","TEXT",0,null,1],[1,"seq","INTEGER",1,null,0],[2,"digest","TEXT",0,null,0]],"table_xinfo":[[0,"source","TEXT",0,null,1,0],[1,"seq","INTEGER",1,null,0,0],[2,"digest","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_event_projection_cursors_1",1,"pk",0]],"indexes":{"sqlite_autoindex_event_projection_cursors_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"source",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"event_projection_meta":{"table_info":[[0,"id","INTEGER",0,null,1],[1,"generation","TEXT",1,null,0],[2,"last_id","INTEGER",1,null,0]],"table_xinfo":[[0,"id","INTEGER",0,null,1,0],[1,"generation","TEXT",1,null,0,0],[2,"last_id","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"high_water_mark":{"table_info":[[0,"account_key","TEXT",0,null,1],[1,"value","TEXT",1,null,0],[2,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_key","TEXT",0,null,1,0],[1,"value","TEXT",1,null,0,0],[2,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_high_water_mark_1",1,"pk",0]],"indexes":{"sqlite_autoindex_high_water_mark_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_key",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"nav_snapshot_recovery":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"reason","TEXT",1,null,0],[2,"created_at","TEXT",1,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"reason","TEXT",1,null,0,0],[2,"created_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_nav_snapshot_recovery_1",1,"pk",0]],"indexes":{"sqlite_autoindex_nav_snapshot_recovery_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_events":{"table_info":[[0,"event_id","INTEGER",0,null,1],[1,"ts_utc","TEXT",1,null,0],[2,"trading_day","TEXT",1,null,0],[3,"type","TEXT",1,null,0],[4,"severity","TEXT",1,null,0],[5,"round_key","TEXT",0,null,0],[6,"task_key","TEXT",0,null,0],[7,"symbol","TEXT",0,null,0],[8,"payload_json","TEXT",1,null,0],[9,"source","TEXT",1,null,0],[10,"source_seq","INTEGER",0,null,0],[11,"digest","TEXT",0,null,0],[12,"created_at","TEXT",1,null,0],[13,"account_id","TEXT",1,"\'\'",0],[14,"time_basis","TEXT",1,"\'LEGACY_TIME_UNCLASSIFIED\'",0],[15,"occurred_at","TEXT",0,null,0],[16,"references_json","TEXT",1,"\'{}\'",0],[17,"projection_hash","TEXT",0,null,0]],"table_xinfo":[[0,"event_id","INTEGER",0,null,1,0],[1,"ts_utc","TEXT",1,null,0,0],[2,"trading_day","TEXT",1,null,0,0],[3,"type","TEXT",1,null,0,0],[4,"severity","TEXT",1,null,0,0],[5,"round_key","TEXT",0,null,0,0],[6,"task_key","TEXT",0,null,0,0],[7,"symbol","TEXT",0,null,0,0],[8,"payload_json","TEXT",1,null,0,0],[9,"source","TEXT",1,null,0,0],[10,"source_seq","INTEGER",0,null,0,0],[11,"digest","TEXT",0,null,0,0],[12,"created_at","TEXT",1,null,0,0],[13,"account_id","TEXT",1,"\'\'",0,0],[14,"time_basis","TEXT",1,"\'LEGACY_TIME_UNCLASSIFIED\'",0,0],[15,"occurred_at","TEXT",0,null,0,0],[16,"references_json","TEXT",1,"\'{}\'",0,0],[17,"projection_hash","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_events_type",0,"c",0],[1,"ix_risk_events_round",0,"c",0],[2,"ux_risk_events_source",1,"c",1]],"indexes":{"ix_risk_events_type":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,3,"type",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ix_risk_events_round":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,5,"round_key",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ux_risk_events_source":{"unique":1,"origin":"c","partial":1,"xinfo":[[0,9,"source",0,"BINARY",1],[1,10,"source_seq",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock":{"table_info":[[0,"lock_id","TEXT",0,null,1],[1,"rule","TEXT",1,null,0],[2,"mode","TEXT",1,null,0],[3,"metric_value","TEXT",0,null,0],[4,"threshold","TEXT",0,null,0],[5,"snapshot_ref","TEXT",0,null,0],[6,"risk_policy_version","INTEGER",1,null,0],[7,"trading_day","TEXT",1,null,0],[8,"triggered_at","TEXT",1,null,0],[9,"recovery","TEXT",1,null,0],[10,"status","TEXT",1,null,0],[11,"released_at","TEXT",0,null,0],[12,"release_evidence","TEXT",0,null,0]],"table_xinfo":[[0,"lock_id","TEXT",0,null,1,0],[1,"rule","TEXT",1,null,0,0],[2,"mode","TEXT",1,null,0,0],[3,"metric_value","TEXT",0,null,0,0],[4,"threshold","TEXT",0,null,0,0],[5,"snapshot_ref","TEXT",0,null,0,0],[6,"risk_policy_version","INTEGER",1,null,0,0],[7,"trading_day","TEXT",1,null,0,0],[8,"triggered_at","TEXT",1,null,0,0],[9,"recovery","TEXT",1,null,0,0],[10,"status","TEXT",1,null,0,0],[11,"released_at","TEXT",0,null,0,0],[12,"release_evidence","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_lock_status",0,"c",0],[1,"sqlite_autoindex_risk_lock_1",1,"pk",0]],"indexes":{"ix_risk_lock_status":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,10,"status",0,"BINARY",1],[1,8,"triggered_at",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"sqlite_autoindex_risk_lock_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"lock_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_lock_events":{"table_info":[[0,"seq","INTEGER",0,null,1],[1,"lock_id","TEXT",1,null,0],[2,"phase","TEXT",1,null,0],[3,"payload","TEXT",1,null,0],[4,"digest","TEXT",1,null,0]],"table_xinfo":[[0,"seq","INTEGER",0,null,1,0],[1,"lock_id","TEXT",1,null,0,0],[2,"phase","TEXT",1,null,0,0],[3,"payload","TEXT",1,null,0,0],[4,"digest","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_events_1",1,"u",0]],"indexes":{"sqlite_autoindex_risk_lock_events_1":{"unique":1,"origin":"u","partial":0,"xinfo":[[0,1,"lock_id",0,"BINARY",1],[1,2,"phase",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock_trigger_seq":{"table_info":[[0,"rule","TEXT",1,null,1],[1,"trading_day","TEXT",1,null,2],[2,"last_seq","INTEGER",1,null,0]],"table_xinfo":[[0,"rule","TEXT",1,null,1,0],[1,"trading_day","TEXT",1,null,2,0],[2,"last_seq","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_trigger_seq_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_lock_trigger_seq_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"rule",0,"BINARY",1],[1,1,"trading_day",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_policy_audit":{"table_info":[[0,"audit_id","INTEGER",0,null,1],[1,"account_id","TEXT",1,null,0],[2,"version","INTEGER",1,null,0],[3,"actor","TEXT",1,null,0],[4,"patch_digest","TEXT",1,null,0],[5,"created_at","TEXT",1,null,0],[6,"confirmation","TEXT",0,null,0]],"table_xinfo":[[0,"audit_id","INTEGER",0,null,1,0],[1,"account_id","TEXT",1,null,0,0],[2,"version","INTEGER",1,null,0,0],[3,"actor","TEXT",1,null,0,0],[4,"patch_digest","TEXT",1,null,0,0],[5,"created_at","TEXT",1,null,0,0],[6,"confirmation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"risk_policy_store":{"table_info":[[0,"account_id","TEXT",0,null,1],[1,"policy_json","TEXT",1,null,0],[2,"risk_policy_version","INTEGER",1,null,0],[3,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_id","TEXT",0,null,1,0],[1,"policy_json","TEXT",1,null,0,0],[2,"risk_policy_version","INTEGER",1,null,0,0],[3,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_policy_store_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_policy_store_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"round_quota":{"table_info":[[0,"round_key","TEXT",0,null,1],[1,"trading_day","TEXT",1,null,0],[2,"risk_policy_version","INTEGER",1,null,0],[3,"bought_qty","INTEGER",1,"0",0],[4,"sold_qty","INTEGER",1,"0",0],[5,"total_qty","INTEGER",1,"0",0],[6,"orders_used","INTEGER",1,"0",0],[7,"buy_amount","TEXT",1,"\'0\'",0],[8,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"round_key","TEXT",0,null,1,0],[1,"trading_day","TEXT",1,null,0,0],[2,"risk_policy_version","INTEGER",1,null,0,0],[3,"bought_qty","INTEGER",1,"0",0,0],[4,"sold_qty","INTEGER",1,"0",0,0],[5,"total_qty","INTEGER",1,"0",0,0],[6,"orders_used","INTEGER",1,"0",0,0],[7,"buy_amount","TEXT",1,"\'0\'",0,0],[8,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_round_quota_1",1,"pk",0]],"indexes":{"sqlite_autoindex_round_quota_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"round_key",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"round_quota_reservation":{"table_info":[[0,"reservation_key","TEXT",0,null,1],[1,"round_key","TEXT",1,null,0],[2,"symbol","TEXT",1,null,0],[3,"side","TEXT",1,null,0],[4,"qty","INTEGER",1,null,0],[5,"amount","TEXT",1,"\'0\'",0],[6,"state","TEXT",1,null,0],[7,"created_at","TEXT",1,null,0],[8,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"reservation_key","TEXT",0,null,1,0],[1,"round_key","TEXT",1,null,0,0],[2,"symbol","TEXT",1,null,0,0],[3,"side","TEXT",1,null,0,0],[4,"qty","INTEGER",1,null,0,0],[5,"amount","TEXT",1,"\'0\'",0,0],[6,"state","TEXT",1,null,0,0],[7,"created_at","TEXT",1,null,0,0],[8,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_quota_reservation_round",0,"c",0],[1,"sqlite_autoindex_round_quota_reservation_1",1,"pk",0]],"indexes":{"ix_quota_reservation_round":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,1,"round_key",0,"BINARY",1],[1,6,"state",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"sqlite_autoindex_round_quota_reservation_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"reservation_key",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"sqlite_sequence":{"table_info":[[0,"name","",0,null,0],[1,"seq","",0,null,0]],"table_xinfo":[[0,"name","",0,null,0,0],[1,"seq","",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}}}},"CURRENT_SAFE15_NO_LEGACY_QUOTA":{"groups":["RiskLockCore","Policy","EventCurrent","NavCurrent","Safe15"],"objects":[{"type":"index","name":"ix_risk_events_round","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_round ON risk_events(round_key, event_id)"},{"type":"index","name":"ix_risk_events_type","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_type ON risk_events(type, event_id)"},{"type":"index","name":"ix_risk_lock_status","table_name":"risk_lock","sql":"CREATE INDEX ix_risk_lock_status ON risk_lock(status, triggered_at)"},{"type":"index","name":"sqlite_autoindex_daily_nav_snapshot_1","table_name":"daily_nav_snapshot","sql":null},{"type":"index","name":"sqlite_autoindex_event_projection_cursors_1","table_name":"event_projection_cursors","sql":null},{"type":"index","name":"sqlite_autoindex_high_water_mark_1","table_name":"high_water_mark","sql":null},{"type":"index","name":"sqlite_autoindex_nav_snapshot_recovery_1","table_name":"nav_snapshot_recovery","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_1","table_name":"risk_lock","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_events_1","table_name":"risk_lock_events","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_safety_contracts_1","table_name":"risk_lock_safety_contracts","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_safety_observations_1","table_name":"risk_lock_safety_observations","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_trigger_seq_1","table_name":"risk_lock_trigger_seq","sql":null},{"type":"index","name":"sqlite_autoindex_risk_policy_store_1","table_name":"risk_policy_store","sql":null},{"type":"index","name":"ux_risk_events_source","table_name":"risk_events","sql":"CREATE UNIQUE INDEX ux_risk_events_source ON risk_events(source, source_seq) WHERE source_seq IS NOT NULL"},{"type":"table","name":"daily_nav_snapshot","table_name":"daily_nav_snapshot","sql":"CREATE TABLE daily_nav_snapshot (\\n  trading_day   TEXT PRIMARY KEY,     -- YYYY-MM-DD，交易日历锚（D1）\\n  nav           TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  cash          TEXT NOT NULL,\\n  market_value  TEXT NOT NULL,\\n  status        TEXT NOT NULL CHECK (status IN (\'INDICATIVE\',\'INCOMPLETE\',\'UNAVAILABLE\')),\\n  marks_digest  TEXT,\\n  source        TEXT NOT NULL DEFAULT \'PORTFOLIO_VIEW\',\\n  created_at    TEXT NOT NULL\\n, observation TEXT)"},{"type":"table","name":"event_projection_cursors","table_name":"event_projection_cursors","sql":"CREATE TABLE event_projection_cursors(source TEXT PRIMARY KEY,seq INTEGER NOT NULL,digest TEXT)"},{"type":"table","name":"event_projection_meta","table_name":"event_projection_meta","sql":"CREATE TABLE event_projection_meta(id INTEGER PRIMARY KEY CHECK(id=1),generation TEXT NOT NULL,last_id INTEGER NOT NULL)"},{"type":"table","name":"high_water_mark","table_name":"high_water_mark","sql":"CREATE TABLE high_water_mark (\\n  account_key   TEXT PRIMARY KEY,\\n  value         TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  updated_at    TEXT NOT NULL\\n)"},{"type":"table","name":"nav_snapshot_recovery","table_name":"nav_snapshot_recovery","sql":"CREATE TABLE nav_snapshot_recovery (\\n  trading_day   TEXT PRIMARY KEY,     -- 缺口交易日（YYYY-MM-DD）\\n  reason        TEXT NOT NULL,\\n  created_at    TEXT NOT NULL\\n)"},{"type":"table","name":"risk_events","table_name":"risk_events","sql":"CREATE TABLE risk_events (\\n  event_id      INTEGER PRIMARY KEY AUTOINCREMENT,\\n  ts_utc        TEXT NOT NULL,\\n  trading_day   TEXT NOT NULL,\\n  type          TEXT NOT NULL,\\n  severity      TEXT NOT NULL CHECK (severity IN (\'INFO\',\'WARN\',\'BLOCK\')),\\n  round_key     TEXT,\\n  task_key      TEXT,\\n  symbol        TEXT,\\n  payload_json  TEXT NOT NULL,\\n  source        TEXT NOT NULL,\\n  source_seq    INTEGER,\\n  digest        TEXT,\\n  created_at    TEXT NOT NULL\\n, account_id TEXT NOT NULL DEFAULT \'\', time_basis TEXT NOT NULL DEFAULT \'LEGACY_TIME_UNCLASSIFIED\', occurred_at TEXT, references_json TEXT NOT NULL DEFAULT \'{}\', projection_hash TEXT)"},{"type":"table","name":"risk_lock","table_name":"risk_lock","sql":"CREATE TABLE risk_lock (\\n                  lock_id             TEXT PRIMARY KEY,   -- risk-lock- + sha256(rule+trading_day+指标快照摘要)[:32]\\n                  rule                TEXT NOT NULL,      -- R1..R14\\n                  mode                TEXT NOT NULL CHECK (mode IN (\'RESEARCH_ONLY\',\'REDUCE_ONLY\')),\\n                  metric_value        TEXT,               -- 触发时指标值（Decimal 字符串/JSON）\\n                  threshold           TEXT,\\n                  snapshot_ref        TEXT,               -- 行情/账户快照引用\\n                  risk_policy_version INTEGER NOT NULL,\\n                  trading_day         TEXT NOT NULL,\\n                  triggered_at        TEXT NOT NULL,\\n                  recovery            TEXT NOT NULL CHECK (recovery IN (\'USER_ACKNOWLEDGE\',\'NEXT_TRADING_DAY_RECHECK\',\'EXPLICIT_RELEASE_RECHECK\')),\\n                  status              TEXT NOT NULL CHECK (status IN (\'ACTIVE\',\'RELEASED\')),\\n                  released_at         TEXT,\\n                  release_evidence    TEXT\\n                )"},{"type":"table","name":"risk_lock_events","table_name":"risk_lock_events","sql":"CREATE TABLE risk_lock_events (\\n                  seq INTEGER PRIMARY KEY AUTOINCREMENT,\\n                  lock_id TEXT NOT NULL,\\n                  phase TEXT NOT NULL CHECK(phase IN (\'TRIGGER\',\'RELEASE\')),\\n                  payload TEXT NOT NULL,\\n                  digest TEXT NOT NULL,\\n                  UNIQUE(lock_id,phase)\\n                )"},{"type":"table","name":"risk_lock_safety_contracts","table_name":"risk_lock_safety_contracts","sql":"CREATE TABLE risk_lock_safety_contracts (lock_id TEXT PRIMARY KEY REFERENCES risk_lock(lock_id),payload TEXT NOT NULL,digest TEXT NOT NULL)"},{"type":"table","name":"risk_lock_safety_observations","table_name":"risk_lock_safety_observations","sql":"CREATE TABLE risk_lock_safety_observations (lock_id TEXT NOT NULL REFERENCES risk_lock(lock_id),ordinal INTEGER NOT NULL,previous_digest TEXT,payload TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(lock_id,ordinal))"},{"type":"table","name":"risk_lock_trigger_seq","table_name":"risk_lock_trigger_seq","sql":"CREATE TABLE risk_lock_trigger_seq (\\n                  rule        TEXT NOT NULL,\\n                  trading_day TEXT NOT NULL,\\n                  last_seq    INTEGER NOT NULL,\\n                  PRIMARY KEY (rule, trading_day)\\n                )"},{"type":"table","name":"risk_policy_audit","table_name":"risk_policy_audit","sql":"CREATE TABLE risk_policy_audit (\\n  audit_id     INTEGER PRIMARY KEY AUTOINCREMENT,\\n  account_id   TEXT NOT NULL,\\n  version      INTEGER NOT NULL,\\n  actor        TEXT NOT NULL CHECK (actor IN (\'USER_SESSION\',\'SYSTEM_RECOVERY\')),\\n  patch_digest TEXT NOT NULL,\\n  created_at   TEXT NOT NULL,\\n  confirmation TEXT CHECK (confirmation IS NULL OR confirmation = \'USER_INTENT\')\\n)"},{"type":"table","name":"risk_policy_store","table_name":"risk_policy_store","sql":"CREATE TABLE risk_policy_store (\\n  account_id          TEXT PRIMARY KEY,\\n  policy_json         TEXT NOT NULL,\\n  risk_policy_version INTEGER NOT NULL,\\n  updated_at          TEXT NOT NULL\\n)"},{"type":"table","name":"sqlite_sequence","table_name":"sqlite_sequence","sql":"CREATE TABLE sqlite_sequence(name,seq)"},{"type":"trigger","name":"trg_risk_lock_events_no_delete","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_delete BEFORE DELETE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_events_no_update","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_update BEFORE UPDATE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_safety_contracts_no_delete","table_name":"risk_lock_safety_contracts","sql":"CREATE TRIGGER trg_risk_lock_safety_contracts_no_delete BEFORE DELETE ON risk_lock_safety_contracts BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_safety_contracts_no_update","table_name":"risk_lock_safety_contracts","sql":"CREATE TRIGGER trg_risk_lock_safety_contracts_no_update BEFORE UPDATE ON risk_lock_safety_contracts BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_safety_observations_no_delete","table_name":"risk_lock_safety_observations","sql":"CREATE TRIGGER trg_risk_lock_safety_observations_no_delete BEFORE DELETE ON risk_lock_safety_observations BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_safety_observations_no_update","table_name":"risk_lock_safety_observations","sql":"CREATE TRIGGER trg_risk_lock_safety_observations_no_update BEFORE UPDATE ON risk_lock_safety_observations BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_policy_audit_no_delete","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_delete\\nBEFORE DELETE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"},{"type":"trigger","name":"trg_risk_policy_audit_no_update","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_update\\nBEFORE UPDATE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"}],"tables":{"daily_nav_snapshot":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"nav","TEXT",1,null,0],[2,"cash","TEXT",1,null,0],[3,"market_value","TEXT",1,null,0],[4,"status","TEXT",1,null,0],[5,"marks_digest","TEXT",0,null,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0],[7,"created_at","TEXT",1,null,0],[8,"observation","TEXT",0,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"nav","TEXT",1,null,0,0],[2,"cash","TEXT",1,null,0,0],[3,"market_value","TEXT",1,null,0,0],[4,"status","TEXT",1,null,0,0],[5,"marks_digest","TEXT",0,null,0,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0,0],[7,"created_at","TEXT",1,null,0,0],[8,"observation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_daily_nav_snapshot_1",1,"pk",0]],"indexes":{"sqlite_autoindex_daily_nav_snapshot_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"event_projection_cursors":{"table_info":[[0,"source","TEXT",0,null,1],[1,"seq","INTEGER",1,null,0],[2,"digest","TEXT",0,null,0]],"table_xinfo":[[0,"source","TEXT",0,null,1,0],[1,"seq","INTEGER",1,null,0,0],[2,"digest","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_event_projection_cursors_1",1,"pk",0]],"indexes":{"sqlite_autoindex_event_projection_cursors_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"source",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"event_projection_meta":{"table_info":[[0,"id","INTEGER",0,null,1],[1,"generation","TEXT",1,null,0],[2,"last_id","INTEGER",1,null,0]],"table_xinfo":[[0,"id","INTEGER",0,null,1,0],[1,"generation","TEXT",1,null,0,0],[2,"last_id","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"high_water_mark":{"table_info":[[0,"account_key","TEXT",0,null,1],[1,"value","TEXT",1,null,0],[2,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_key","TEXT",0,null,1,0],[1,"value","TEXT",1,null,0,0],[2,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_high_water_mark_1",1,"pk",0]],"indexes":{"sqlite_autoindex_high_water_mark_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_key",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"nav_snapshot_recovery":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"reason","TEXT",1,null,0],[2,"created_at","TEXT",1,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"reason","TEXT",1,null,0,0],[2,"created_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_nav_snapshot_recovery_1",1,"pk",0]],"indexes":{"sqlite_autoindex_nav_snapshot_recovery_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_events":{"table_info":[[0,"event_id","INTEGER",0,null,1],[1,"ts_utc","TEXT",1,null,0],[2,"trading_day","TEXT",1,null,0],[3,"type","TEXT",1,null,0],[4,"severity","TEXT",1,null,0],[5,"round_key","TEXT",0,null,0],[6,"task_key","TEXT",0,null,0],[7,"symbol","TEXT",0,null,0],[8,"payload_json","TEXT",1,null,0],[9,"source","TEXT",1,null,0],[10,"source_seq","INTEGER",0,null,0],[11,"digest","TEXT",0,null,0],[12,"created_at","TEXT",1,null,0],[13,"account_id","TEXT",1,"\'\'",0],[14,"time_basis","TEXT",1,"\'LEGACY_TIME_UNCLASSIFIED\'",0],[15,"occurred_at","TEXT",0,null,0],[16,"references_json","TEXT",1,"\'{}\'",0],[17,"projection_hash","TEXT",0,null,0]],"table_xinfo":[[0,"event_id","INTEGER",0,null,1,0],[1,"ts_utc","TEXT",1,null,0,0],[2,"trading_day","TEXT",1,null,0,0],[3,"type","TEXT",1,null,0,0],[4,"severity","TEXT",1,null,0,0],[5,"round_key","TEXT",0,null,0,0],[6,"task_key","TEXT",0,null,0,0],[7,"symbol","TEXT",0,null,0,0],[8,"payload_json","TEXT",1,null,0,0],[9,"source","TEXT",1,null,0,0],[10,"source_seq","INTEGER",0,null,0,0],[11,"digest","TEXT",0,null,0,0],[12,"created_at","TEXT",1,null,0,0],[13,"account_id","TEXT",1,"\'\'",0,0],[14,"time_basis","TEXT",1,"\'LEGACY_TIME_UNCLASSIFIED\'",0,0],[15,"occurred_at","TEXT",0,null,0,0],[16,"references_json","TEXT",1,"\'{}\'",0,0],[17,"projection_hash","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_events_type",0,"c",0],[1,"ix_risk_events_round",0,"c",0],[2,"ux_risk_events_source",1,"c",1]],"indexes":{"ix_risk_events_type":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,3,"type",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ix_risk_events_round":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,5,"round_key",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ux_risk_events_source":{"unique":1,"origin":"c","partial":1,"xinfo":[[0,9,"source",0,"BINARY",1],[1,10,"source_seq",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock":{"table_info":[[0,"lock_id","TEXT",0,null,1],[1,"rule","TEXT",1,null,0],[2,"mode","TEXT",1,null,0],[3,"metric_value","TEXT",0,null,0],[4,"threshold","TEXT",0,null,0],[5,"snapshot_ref","TEXT",0,null,0],[6,"risk_policy_version","INTEGER",1,null,0],[7,"trading_day","TEXT",1,null,0],[8,"triggered_at","TEXT",1,null,0],[9,"recovery","TEXT",1,null,0],[10,"status","TEXT",1,null,0],[11,"released_at","TEXT",0,null,0],[12,"release_evidence","TEXT",0,null,0]],"table_xinfo":[[0,"lock_id","TEXT",0,null,1,0],[1,"rule","TEXT",1,null,0,0],[2,"mode","TEXT",1,null,0,0],[3,"metric_value","TEXT",0,null,0,0],[4,"threshold","TEXT",0,null,0,0],[5,"snapshot_ref","TEXT",0,null,0,0],[6,"risk_policy_version","INTEGER",1,null,0,0],[7,"trading_day","TEXT",1,null,0,0],[8,"triggered_at","TEXT",1,null,0,0],[9,"recovery","TEXT",1,null,0,0],[10,"status","TEXT",1,null,0,0],[11,"released_at","TEXT",0,null,0,0],[12,"release_evidence","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_lock_status",0,"c",0],[1,"sqlite_autoindex_risk_lock_1",1,"pk",0]],"indexes":{"ix_risk_lock_status":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,10,"status",0,"BINARY",1],[1,8,"triggered_at",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"sqlite_autoindex_risk_lock_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"lock_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_lock_events":{"table_info":[[0,"seq","INTEGER",0,null,1],[1,"lock_id","TEXT",1,null,0],[2,"phase","TEXT",1,null,0],[3,"payload","TEXT",1,null,0],[4,"digest","TEXT",1,null,0]],"table_xinfo":[[0,"seq","INTEGER",0,null,1,0],[1,"lock_id","TEXT",1,null,0,0],[2,"phase","TEXT",1,null,0,0],[3,"payload","TEXT",1,null,0,0],[4,"digest","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_events_1",1,"u",0]],"indexes":{"sqlite_autoindex_risk_lock_events_1":{"unique":1,"origin":"u","partial":0,"xinfo":[[0,1,"lock_id",0,"BINARY",1],[1,2,"phase",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock_safety_contracts":{"table_info":[[0,"lock_id","TEXT",0,null,1],[1,"payload","TEXT",1,null,0],[2,"digest","TEXT",1,null,0]],"table_xinfo":[[0,"lock_id","TEXT",0,null,1,0],[1,"payload","TEXT",1,null,0,0],[2,"digest","TEXT",1,null,0,0]],"foreign_keys":[[0,0,"risk_lock","lock_id","lock_id","NO ACTION","NO ACTION","NONE"]],"index_list":[[0,"sqlite_autoindex_risk_lock_safety_contracts_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_lock_safety_contracts_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"lock_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_lock_safety_observations":{"table_info":[[0,"lock_id","TEXT",1,null,1],[1,"ordinal","INTEGER",1,null,2],[2,"previous_digest","TEXT",0,null,0],[3,"payload","TEXT",1,null,0],[4,"digest","TEXT",1,null,0]],"table_xinfo":[[0,"lock_id","TEXT",1,null,1,0],[1,"ordinal","INTEGER",1,null,2,0],[2,"previous_digest","TEXT",0,null,0,0],[3,"payload","TEXT",1,null,0,0],[4,"digest","TEXT",1,null,0,0]],"foreign_keys":[[0,0,"risk_lock","lock_id","lock_id","NO ACTION","NO ACTION","NONE"]],"index_list":[[0,"sqlite_autoindex_risk_lock_safety_observations_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_lock_safety_observations_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"lock_id",0,"BINARY",1],[1,1,"ordinal",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock_trigger_seq":{"table_info":[[0,"rule","TEXT",1,null,1],[1,"trading_day","TEXT",1,null,2],[2,"last_seq","INTEGER",1,null,0]],"table_xinfo":[[0,"rule","TEXT",1,null,1,0],[1,"trading_day","TEXT",1,null,2,0],[2,"last_seq","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_trigger_seq_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_lock_trigger_seq_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"rule",0,"BINARY",1],[1,1,"trading_day",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_policy_audit":{"table_info":[[0,"audit_id","INTEGER",0,null,1],[1,"account_id","TEXT",1,null,0],[2,"version","INTEGER",1,null,0],[3,"actor","TEXT",1,null,0],[4,"patch_digest","TEXT",1,null,0],[5,"created_at","TEXT",1,null,0],[6,"confirmation","TEXT",0,null,0]],"table_xinfo":[[0,"audit_id","INTEGER",0,null,1,0],[1,"account_id","TEXT",1,null,0,0],[2,"version","INTEGER",1,null,0,0],[3,"actor","TEXT",1,null,0,0],[4,"patch_digest","TEXT",1,null,0,0],[5,"created_at","TEXT",1,null,0,0],[6,"confirmation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"risk_policy_store":{"table_info":[[0,"account_id","TEXT",0,null,1],[1,"policy_json","TEXT",1,null,0],[2,"risk_policy_version","INTEGER",1,null,0],[3,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_id","TEXT",0,null,1,0],[1,"policy_json","TEXT",1,null,0,0],[2,"risk_policy_version","INTEGER",1,null,0,0],[3,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_policy_store_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_policy_store_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"sqlite_sequence":{"table_info":[[0,"name","",0,null,0],[1,"seq","",0,null,0]],"table_xinfo":[[0,"name","",0,null,0,0],[1,"seq","",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}}}},"CURRENT_SAFE15_WITH_LEGACY_QUOTA":{"groups":["RiskLockCore","Policy","EventCurrent","NavCurrent","Safe15","QuotaCurrent"],"objects":[{"type":"index","name":"ix_quota_reservation_round","table_name":"round_quota_reservation","sql":"CREATE INDEX ix_quota_reservation_round ON round_quota_reservation(round_key, state)"},{"type":"index","name":"ix_risk_events_round","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_round ON risk_events(round_key, event_id)"},{"type":"index","name":"ix_risk_events_type","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_type ON risk_events(type, event_id)"},{"type":"index","name":"ix_risk_lock_status","table_name":"risk_lock","sql":"CREATE INDEX ix_risk_lock_status ON risk_lock(status, triggered_at)"},{"type":"index","name":"sqlite_autoindex_daily_nav_snapshot_1","table_name":"daily_nav_snapshot","sql":null},{"type":"index","name":"sqlite_autoindex_event_projection_cursors_1","table_name":"event_projection_cursors","sql":null},{"type":"index","name":"sqlite_autoindex_high_water_mark_1","table_name":"high_water_mark","sql":null},{"type":"index","name":"sqlite_autoindex_nav_snapshot_recovery_1","table_name":"nav_snapshot_recovery","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_1","table_name":"risk_lock","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_events_1","table_name":"risk_lock_events","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_safety_contracts_1","table_name":"risk_lock_safety_contracts","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_safety_observations_1","table_name":"risk_lock_safety_observations","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_trigger_seq_1","table_name":"risk_lock_trigger_seq","sql":null},{"type":"index","name":"sqlite_autoindex_risk_policy_store_1","table_name":"risk_policy_store","sql":null},{"type":"index","name":"sqlite_autoindex_round_quota_1","table_name":"round_quota","sql":null},{"type":"index","name":"sqlite_autoindex_round_quota_reservation_1","table_name":"round_quota_reservation","sql":null},{"type":"index","name":"ux_risk_events_source","table_name":"risk_events","sql":"CREATE UNIQUE INDEX ux_risk_events_source ON risk_events(source, source_seq) WHERE source_seq IS NOT NULL"},{"type":"table","name":"daily_nav_snapshot","table_name":"daily_nav_snapshot","sql":"CREATE TABLE daily_nav_snapshot (\\n  trading_day   TEXT PRIMARY KEY,     -- YYYY-MM-DD，交易日历锚（D1）\\n  nav           TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  cash          TEXT NOT NULL,\\n  market_value  TEXT NOT NULL,\\n  status        TEXT NOT NULL CHECK (status IN (\'INDICATIVE\',\'INCOMPLETE\',\'UNAVAILABLE\')),\\n  marks_digest  TEXT,\\n  source        TEXT NOT NULL DEFAULT \'PORTFOLIO_VIEW\',\\n  created_at    TEXT NOT NULL\\n, observation TEXT)"},{"type":"table","name":"event_projection_cursors","table_name":"event_projection_cursors","sql":"CREATE TABLE event_projection_cursors(source TEXT PRIMARY KEY,seq INTEGER NOT NULL,digest TEXT)"},{"type":"table","name":"event_projection_meta","table_name":"event_projection_meta","sql":"CREATE TABLE event_projection_meta(id INTEGER PRIMARY KEY CHECK(id=1),generation TEXT NOT NULL,last_id INTEGER NOT NULL)"},{"type":"table","name":"high_water_mark","table_name":"high_water_mark","sql":"CREATE TABLE high_water_mark (\\n  account_key   TEXT PRIMARY KEY,\\n  value         TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  updated_at    TEXT NOT NULL\\n)"},{"type":"table","name":"nav_snapshot_recovery","table_name":"nav_snapshot_recovery","sql":"CREATE TABLE nav_snapshot_recovery (\\n  trading_day   TEXT PRIMARY KEY,     -- 缺口交易日（YYYY-MM-DD）\\n  reason        TEXT NOT NULL,\\n  created_at    TEXT NOT NULL\\n)"},{"type":"table","name":"risk_events","table_name":"risk_events","sql":"CREATE TABLE risk_events (\\n  event_id      INTEGER PRIMARY KEY AUTOINCREMENT,\\n  ts_utc        TEXT NOT NULL,\\n  trading_day   TEXT NOT NULL,\\n  type          TEXT NOT NULL,\\n  severity      TEXT NOT NULL CHECK (severity IN (\'INFO\',\'WARN\',\'BLOCK\')),\\n  round_key     TEXT,\\n  task_key      TEXT,\\n  symbol        TEXT,\\n  payload_json  TEXT NOT NULL,\\n  source        TEXT NOT NULL,\\n  source_seq    INTEGER,\\n  digest        TEXT,\\n  created_at    TEXT NOT NULL\\n, account_id TEXT NOT NULL DEFAULT \'\', time_basis TEXT NOT NULL DEFAULT \'LEGACY_TIME_UNCLASSIFIED\', occurred_at TEXT, references_json TEXT NOT NULL DEFAULT \'{}\', projection_hash TEXT)"},{"type":"table","name":"risk_lock","table_name":"risk_lock","sql":"CREATE TABLE risk_lock (\\n                  lock_id             TEXT PRIMARY KEY,   -- risk-lock- + sha256(rule+trading_day+指标快照摘要)[:32]\\n                  rule                TEXT NOT NULL,      -- R1..R14\\n                  mode                TEXT NOT NULL CHECK (mode IN (\'RESEARCH_ONLY\',\'REDUCE_ONLY\')),\\n                  metric_value        TEXT,               -- 触发时指标值（Decimal 字符串/JSON）\\n                  threshold           TEXT,\\n                  snapshot_ref        TEXT,               -- 行情/账户快照引用\\n                  risk_policy_version INTEGER NOT NULL,\\n                  trading_day         TEXT NOT NULL,\\n                  triggered_at        TEXT NOT NULL,\\n                  recovery            TEXT NOT NULL CHECK (recovery IN (\'USER_ACKNOWLEDGE\',\'NEXT_TRADING_DAY_RECHECK\',\'EXPLICIT_RELEASE_RECHECK\')),\\n                  status              TEXT NOT NULL CHECK (status IN (\'ACTIVE\',\'RELEASED\')),\\n                  released_at         TEXT,\\n                  release_evidence    TEXT\\n                )"},{"type":"table","name":"risk_lock_events","table_name":"risk_lock_events","sql":"CREATE TABLE risk_lock_events (\\n                  seq INTEGER PRIMARY KEY AUTOINCREMENT,\\n                  lock_id TEXT NOT NULL,\\n                  phase TEXT NOT NULL CHECK(phase IN (\'TRIGGER\',\'RELEASE\')),\\n                  payload TEXT NOT NULL,\\n                  digest TEXT NOT NULL,\\n                  UNIQUE(lock_id,phase)\\n                )"},{"type":"table","name":"risk_lock_safety_contracts","table_name":"risk_lock_safety_contracts","sql":"CREATE TABLE risk_lock_safety_contracts (lock_id TEXT PRIMARY KEY REFERENCES risk_lock(lock_id),payload TEXT NOT NULL,digest TEXT NOT NULL)"},{"type":"table","name":"risk_lock_safety_observations","table_name":"risk_lock_safety_observations","sql":"CREATE TABLE risk_lock_safety_observations (lock_id TEXT NOT NULL REFERENCES risk_lock(lock_id),ordinal INTEGER NOT NULL,previous_digest TEXT,payload TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(lock_id,ordinal))"},{"type":"table","name":"risk_lock_trigger_seq","table_name":"risk_lock_trigger_seq","sql":"CREATE TABLE risk_lock_trigger_seq (\\n                  rule        TEXT NOT NULL,\\n                  trading_day TEXT NOT NULL,\\n                  last_seq    INTEGER NOT NULL,\\n                  PRIMARY KEY (rule, trading_day)\\n                )"},{"type":"table","name":"risk_policy_audit","table_name":"risk_policy_audit","sql":"CREATE TABLE risk_policy_audit (\\n  audit_id     INTEGER PRIMARY KEY AUTOINCREMENT,\\n  account_id   TEXT NOT NULL,\\n  version      INTEGER NOT NULL,\\n  actor        TEXT NOT NULL CHECK (actor IN (\'USER_SESSION\',\'SYSTEM_RECOVERY\')),\\n  patch_digest TEXT NOT NULL,\\n  created_at   TEXT NOT NULL,\\n  confirmation TEXT CHECK (confirmation IS NULL OR confirmation = \'USER_INTENT\')\\n)"},{"type":"table","name":"risk_policy_store","table_name":"risk_policy_store","sql":"CREATE TABLE risk_policy_store (\\n  account_id          TEXT PRIMARY KEY,\\n  policy_json         TEXT NOT NULL,\\n  risk_policy_version INTEGER NOT NULL,\\n  updated_at          TEXT NOT NULL\\n)"},{"type":"table","name":"round_quota","table_name":"round_quota","sql":"CREATE TABLE round_quota (  round_key           TEXT PRIMARY KEY,  trading_day         TEXT NOT NULL,  risk_policy_version INTEGER NOT NULL,  bought_qty          INTEGER NOT NULL DEFAULT 0,  sold_qty            INTEGER NOT NULL DEFAULT 0,  total_qty           INTEGER NOT NULL DEFAULT 0,  orders_used         INTEGER NOT NULL DEFAULT 0,  buy_amount          TEXT NOT NULL DEFAULT \'0\',  updated_at          TEXT NOT NULL)"},{"type":"table","name":"round_quota_reservation","table_name":"round_quota_reservation","sql":"CREATE TABLE round_quota_reservation (  reservation_key TEXT PRIMARY KEY,  round_key       TEXT NOT NULL,  symbol          TEXT NOT NULL,  side            TEXT NOT NULL CHECK (side IN (\'BUY\',\'SELL\')),  qty             INTEGER NOT NULL,  amount          TEXT NOT NULL DEFAULT \'0\',  state           TEXT NOT NULL CHECK (state IN (\'ACTIVE\',\'SETTLED\',\'RELEASED\',\'UNKNOWN\')),  created_at      TEXT NOT NULL,  updated_at      TEXT NOT NULL)"},{"type":"table","name":"sqlite_sequence","table_name":"sqlite_sequence","sql":"CREATE TABLE sqlite_sequence(name,seq)"},{"type":"trigger","name":"trg_risk_lock_events_no_delete","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_delete BEFORE DELETE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_events_no_update","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_update BEFORE UPDATE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_safety_contracts_no_delete","table_name":"risk_lock_safety_contracts","sql":"CREATE TRIGGER trg_risk_lock_safety_contracts_no_delete BEFORE DELETE ON risk_lock_safety_contracts BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_safety_contracts_no_update","table_name":"risk_lock_safety_contracts","sql":"CREATE TRIGGER trg_risk_lock_safety_contracts_no_update BEFORE UPDATE ON risk_lock_safety_contracts BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_safety_observations_no_delete","table_name":"risk_lock_safety_observations","sql":"CREATE TRIGGER trg_risk_lock_safety_observations_no_delete BEFORE DELETE ON risk_lock_safety_observations BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_safety_observations_no_update","table_name":"risk_lock_safety_observations","sql":"CREATE TRIGGER trg_risk_lock_safety_observations_no_update BEFORE UPDATE ON risk_lock_safety_observations BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_policy_audit_no_delete","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_delete\\nBEFORE DELETE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"},{"type":"trigger","name":"trg_risk_policy_audit_no_update","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_update\\nBEFORE UPDATE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"}],"tables":{"daily_nav_snapshot":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"nav","TEXT",1,null,0],[2,"cash","TEXT",1,null,0],[3,"market_value","TEXT",1,null,0],[4,"status","TEXT",1,null,0],[5,"marks_digest","TEXT",0,null,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0],[7,"created_at","TEXT",1,null,0],[8,"observation","TEXT",0,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"nav","TEXT",1,null,0,0],[2,"cash","TEXT",1,null,0,0],[3,"market_value","TEXT",1,null,0,0],[4,"status","TEXT",1,null,0,0],[5,"marks_digest","TEXT",0,null,0,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0,0],[7,"created_at","TEXT",1,null,0,0],[8,"observation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_daily_nav_snapshot_1",1,"pk",0]],"indexes":{"sqlite_autoindex_daily_nav_snapshot_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"event_projection_cursors":{"table_info":[[0,"source","TEXT",0,null,1],[1,"seq","INTEGER",1,null,0],[2,"digest","TEXT",0,null,0]],"table_xinfo":[[0,"source","TEXT",0,null,1,0],[1,"seq","INTEGER",1,null,0,0],[2,"digest","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_event_projection_cursors_1",1,"pk",0]],"indexes":{"sqlite_autoindex_event_projection_cursors_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"source",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"event_projection_meta":{"table_info":[[0,"id","INTEGER",0,null,1],[1,"generation","TEXT",1,null,0],[2,"last_id","INTEGER",1,null,0]],"table_xinfo":[[0,"id","INTEGER",0,null,1,0],[1,"generation","TEXT",1,null,0,0],[2,"last_id","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"high_water_mark":{"table_info":[[0,"account_key","TEXT",0,null,1],[1,"value","TEXT",1,null,0],[2,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_key","TEXT",0,null,1,0],[1,"value","TEXT",1,null,0,0],[2,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_high_water_mark_1",1,"pk",0]],"indexes":{"sqlite_autoindex_high_water_mark_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_key",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"nav_snapshot_recovery":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"reason","TEXT",1,null,0],[2,"created_at","TEXT",1,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"reason","TEXT",1,null,0,0],[2,"created_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_nav_snapshot_recovery_1",1,"pk",0]],"indexes":{"sqlite_autoindex_nav_snapshot_recovery_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_events":{"table_info":[[0,"event_id","INTEGER",0,null,1],[1,"ts_utc","TEXT",1,null,0],[2,"trading_day","TEXT",1,null,0],[3,"type","TEXT",1,null,0],[4,"severity","TEXT",1,null,0],[5,"round_key","TEXT",0,null,0],[6,"task_key","TEXT",0,null,0],[7,"symbol","TEXT",0,null,0],[8,"payload_json","TEXT",1,null,0],[9,"source","TEXT",1,null,0],[10,"source_seq","INTEGER",0,null,0],[11,"digest","TEXT",0,null,0],[12,"created_at","TEXT",1,null,0],[13,"account_id","TEXT",1,"\'\'",0],[14,"time_basis","TEXT",1,"\'LEGACY_TIME_UNCLASSIFIED\'",0],[15,"occurred_at","TEXT",0,null,0],[16,"references_json","TEXT",1,"\'{}\'",0],[17,"projection_hash","TEXT",0,null,0]],"table_xinfo":[[0,"event_id","INTEGER",0,null,1,0],[1,"ts_utc","TEXT",1,null,0,0],[2,"trading_day","TEXT",1,null,0,0],[3,"type","TEXT",1,null,0,0],[4,"severity","TEXT",1,null,0,0],[5,"round_key","TEXT",0,null,0,0],[6,"task_key","TEXT",0,null,0,0],[7,"symbol","TEXT",0,null,0,0],[8,"payload_json","TEXT",1,null,0,0],[9,"source","TEXT",1,null,0,0],[10,"source_seq","INTEGER",0,null,0,0],[11,"digest","TEXT",0,null,0,0],[12,"created_at","TEXT",1,null,0,0],[13,"account_id","TEXT",1,"\'\'",0,0],[14,"time_basis","TEXT",1,"\'LEGACY_TIME_UNCLASSIFIED\'",0,0],[15,"occurred_at","TEXT",0,null,0,0],[16,"references_json","TEXT",1,"\'{}\'",0,0],[17,"projection_hash","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_events_type",0,"c",0],[1,"ix_risk_events_round",0,"c",0],[2,"ux_risk_events_source",1,"c",1]],"indexes":{"ix_risk_events_type":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,3,"type",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ix_risk_events_round":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,5,"round_key",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ux_risk_events_source":{"unique":1,"origin":"c","partial":1,"xinfo":[[0,9,"source",0,"BINARY",1],[1,10,"source_seq",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock":{"table_info":[[0,"lock_id","TEXT",0,null,1],[1,"rule","TEXT",1,null,0],[2,"mode","TEXT",1,null,0],[3,"metric_value","TEXT",0,null,0],[4,"threshold","TEXT",0,null,0],[5,"snapshot_ref","TEXT",0,null,0],[6,"risk_policy_version","INTEGER",1,null,0],[7,"trading_day","TEXT",1,null,0],[8,"triggered_at","TEXT",1,null,0],[9,"recovery","TEXT",1,null,0],[10,"status","TEXT",1,null,0],[11,"released_at","TEXT",0,null,0],[12,"release_evidence","TEXT",0,null,0]],"table_xinfo":[[0,"lock_id","TEXT",0,null,1,0],[1,"rule","TEXT",1,null,0,0],[2,"mode","TEXT",1,null,0,0],[3,"metric_value","TEXT",0,null,0,0],[4,"threshold","TEXT",0,null,0,0],[5,"snapshot_ref","TEXT",0,null,0,0],[6,"risk_policy_version","INTEGER",1,null,0,0],[7,"trading_day","TEXT",1,null,0,0],[8,"triggered_at","TEXT",1,null,0,0],[9,"recovery","TEXT",1,null,0,0],[10,"status","TEXT",1,null,0,0],[11,"released_at","TEXT",0,null,0,0],[12,"release_evidence","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_lock_status",0,"c",0],[1,"sqlite_autoindex_risk_lock_1",1,"pk",0]],"indexes":{"ix_risk_lock_status":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,10,"status",0,"BINARY",1],[1,8,"triggered_at",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"sqlite_autoindex_risk_lock_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"lock_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_lock_events":{"table_info":[[0,"seq","INTEGER",0,null,1],[1,"lock_id","TEXT",1,null,0],[2,"phase","TEXT",1,null,0],[3,"payload","TEXT",1,null,0],[4,"digest","TEXT",1,null,0]],"table_xinfo":[[0,"seq","INTEGER",0,null,1,0],[1,"lock_id","TEXT",1,null,0,0],[2,"phase","TEXT",1,null,0,0],[3,"payload","TEXT",1,null,0,0],[4,"digest","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_events_1",1,"u",0]],"indexes":{"sqlite_autoindex_risk_lock_events_1":{"unique":1,"origin":"u","partial":0,"xinfo":[[0,1,"lock_id",0,"BINARY",1],[1,2,"phase",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock_safety_contracts":{"table_info":[[0,"lock_id","TEXT",0,null,1],[1,"payload","TEXT",1,null,0],[2,"digest","TEXT",1,null,0]],"table_xinfo":[[0,"lock_id","TEXT",0,null,1,0],[1,"payload","TEXT",1,null,0,0],[2,"digest","TEXT",1,null,0,0]],"foreign_keys":[[0,0,"risk_lock","lock_id","lock_id","NO ACTION","NO ACTION","NONE"]],"index_list":[[0,"sqlite_autoindex_risk_lock_safety_contracts_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_lock_safety_contracts_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"lock_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_lock_safety_observations":{"table_info":[[0,"lock_id","TEXT",1,null,1],[1,"ordinal","INTEGER",1,null,2],[2,"previous_digest","TEXT",0,null,0],[3,"payload","TEXT",1,null,0],[4,"digest","TEXT",1,null,0]],"table_xinfo":[[0,"lock_id","TEXT",1,null,1,0],[1,"ordinal","INTEGER",1,null,2,0],[2,"previous_digest","TEXT",0,null,0,0],[3,"payload","TEXT",1,null,0,0],[4,"digest","TEXT",1,null,0,0]],"foreign_keys":[[0,0,"risk_lock","lock_id","lock_id","NO ACTION","NO ACTION","NONE"]],"index_list":[[0,"sqlite_autoindex_risk_lock_safety_observations_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_lock_safety_observations_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"lock_id",0,"BINARY",1],[1,1,"ordinal",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock_trigger_seq":{"table_info":[[0,"rule","TEXT",1,null,1],[1,"trading_day","TEXT",1,null,2],[2,"last_seq","INTEGER",1,null,0]],"table_xinfo":[[0,"rule","TEXT",1,null,1,0],[1,"trading_day","TEXT",1,null,2,0],[2,"last_seq","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_trigger_seq_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_lock_trigger_seq_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"rule",0,"BINARY",1],[1,1,"trading_day",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_policy_audit":{"table_info":[[0,"audit_id","INTEGER",0,null,1],[1,"account_id","TEXT",1,null,0],[2,"version","INTEGER",1,null,0],[3,"actor","TEXT",1,null,0],[4,"patch_digest","TEXT",1,null,0],[5,"created_at","TEXT",1,null,0],[6,"confirmation","TEXT",0,null,0]],"table_xinfo":[[0,"audit_id","INTEGER",0,null,1,0],[1,"account_id","TEXT",1,null,0,0],[2,"version","INTEGER",1,null,0,0],[3,"actor","TEXT",1,null,0,0],[4,"patch_digest","TEXT",1,null,0,0],[5,"created_at","TEXT",1,null,0,0],[6,"confirmation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"risk_policy_store":{"table_info":[[0,"account_id","TEXT",0,null,1],[1,"policy_json","TEXT",1,null,0],[2,"risk_policy_version","INTEGER",1,null,0],[3,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_id","TEXT",0,null,1,0],[1,"policy_json","TEXT",1,null,0,0],[2,"risk_policy_version","INTEGER",1,null,0,0],[3,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_policy_store_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_policy_store_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"round_quota":{"table_info":[[0,"round_key","TEXT",0,null,1],[1,"trading_day","TEXT",1,null,0],[2,"risk_policy_version","INTEGER",1,null,0],[3,"bought_qty","INTEGER",1,"0",0],[4,"sold_qty","INTEGER",1,"0",0],[5,"total_qty","INTEGER",1,"0",0],[6,"orders_used","INTEGER",1,"0",0],[7,"buy_amount","TEXT",1,"\'0\'",0],[8,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"round_key","TEXT",0,null,1,0],[1,"trading_day","TEXT",1,null,0,0],[2,"risk_policy_version","INTEGER",1,null,0,0],[3,"bought_qty","INTEGER",1,"0",0,0],[4,"sold_qty","INTEGER",1,"0",0,0],[5,"total_qty","INTEGER",1,"0",0,0],[6,"orders_used","INTEGER",1,"0",0,0],[7,"buy_amount","TEXT",1,"\'0\'",0,0],[8,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_round_quota_1",1,"pk",0]],"indexes":{"sqlite_autoindex_round_quota_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"round_key",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"round_quota_reservation":{"table_info":[[0,"reservation_key","TEXT",0,null,1],[1,"round_key","TEXT",1,null,0],[2,"symbol","TEXT",1,null,0],[3,"side","TEXT",1,null,0],[4,"qty","INTEGER",1,null,0],[5,"amount","TEXT",1,"\'0\'",0],[6,"state","TEXT",1,null,0],[7,"created_at","TEXT",1,null,0],[8,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"reservation_key","TEXT",0,null,1,0],[1,"round_key","TEXT",1,null,0,0],[2,"symbol","TEXT",1,null,0,0],[3,"side","TEXT",1,null,0,0],[4,"qty","INTEGER",1,null,0,0],[5,"amount","TEXT",1,"\'0\'",0,0],[6,"state","TEXT",1,null,0,0],[7,"created_at","TEXT",1,null,0,0],[8,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_quota_reservation_round",0,"c",0],[1,"sqlite_autoindex_round_quota_reservation_1",1,"pk",0]],"indexes":{"ix_quota_reservation_round":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,1,"round_key",0,"BINARY",1],[1,6,"state",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"sqlite_autoindex_round_quota_reservation_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"reservation_key",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"sqlite_sequence":{"table_info":[[0,"name","",0,null,0],[1,"seq","",0,null,0]],"table_xinfo":[[0,"name","",0,null,0,0],[1,"seq","",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}}}},"LEGACY_EVENT_PRE_PROJECTION":{"groups":["RiskLockCore","Policy","EventPreProjection","NavCurrent"],"objects":[{"type":"index","name":"ix_risk_events_round","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_round ON risk_events(round_key, event_id)"},{"type":"index","name":"ix_risk_events_type","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_type ON risk_events(type, event_id)"},{"type":"index","name":"ix_risk_lock_status","table_name":"risk_lock","sql":"CREATE INDEX ix_risk_lock_status ON risk_lock(status, triggered_at)"},{"type":"index","name":"sqlite_autoindex_daily_nav_snapshot_1","table_name":"daily_nav_snapshot","sql":null},{"type":"index","name":"sqlite_autoindex_high_water_mark_1","table_name":"high_water_mark","sql":null},{"type":"index","name":"sqlite_autoindex_nav_snapshot_recovery_1","table_name":"nav_snapshot_recovery","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_1","table_name":"risk_lock","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_events_1","table_name":"risk_lock_events","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_trigger_seq_1","table_name":"risk_lock_trigger_seq","sql":null},{"type":"index","name":"sqlite_autoindex_risk_policy_store_1","table_name":"risk_policy_store","sql":null},{"type":"index","name":"ux_risk_events_source","table_name":"risk_events","sql":"CREATE UNIQUE INDEX ux_risk_events_source ON risk_events(source, source_seq) WHERE source_seq IS NOT NULL"},{"type":"table","name":"daily_nav_snapshot","table_name":"daily_nav_snapshot","sql":"CREATE TABLE daily_nav_snapshot (\\n  trading_day   TEXT PRIMARY KEY,     -- YYYY-MM-DD，交易日历锚（D1）\\n  nav           TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  cash          TEXT NOT NULL,\\n  market_value  TEXT NOT NULL,\\n  status        TEXT NOT NULL CHECK (status IN (\'INDICATIVE\',\'INCOMPLETE\',\'UNAVAILABLE\')),\\n  marks_digest  TEXT,\\n  source        TEXT NOT NULL DEFAULT \'PORTFOLIO_VIEW\',\\n  created_at    TEXT NOT NULL\\n, observation TEXT)"},{"type":"table","name":"high_water_mark","table_name":"high_water_mark","sql":"CREATE TABLE high_water_mark (\\n  account_key   TEXT PRIMARY KEY,\\n  value         TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  updated_at    TEXT NOT NULL\\n)"},{"type":"table","name":"nav_snapshot_recovery","table_name":"nav_snapshot_recovery","sql":"CREATE TABLE nav_snapshot_recovery (\\n  trading_day   TEXT PRIMARY KEY,     -- 缺口交易日（YYYY-MM-DD）\\n  reason        TEXT NOT NULL,\\n  created_at    TEXT NOT NULL\\n)"},{"type":"table","name":"risk_events","table_name":"risk_events","sql":"CREATE TABLE risk_events (\\n  event_id      INTEGER PRIMARY KEY AUTOINCREMENT,\\n  ts_utc        TEXT NOT NULL,\\n  trading_day   TEXT NOT NULL,\\n  type          TEXT NOT NULL,\\n  severity      TEXT NOT NULL CHECK (severity IN (\'INFO\',\'WARN\',\'BLOCK\')),\\n  round_key     TEXT,\\n  task_key      TEXT,\\n  symbol        TEXT,\\n  payload_json  TEXT NOT NULL,\\n  source        TEXT NOT NULL,\\n  source_seq    INTEGER,\\n  digest        TEXT,\\n  created_at    TEXT NOT NULL\\n)"},{"type":"table","name":"risk_lock","table_name":"risk_lock","sql":"CREATE TABLE risk_lock (\\n                  lock_id             TEXT PRIMARY KEY,   -- risk-lock- + sha256(rule+trading_day+指标快照摘要)[:32]\\n                  rule                TEXT NOT NULL,      -- R1..R14\\n                  mode                TEXT NOT NULL CHECK (mode IN (\'RESEARCH_ONLY\',\'REDUCE_ONLY\')),\\n                  metric_value        TEXT,               -- 触发时指标值（Decimal 字符串/JSON）\\n                  threshold           TEXT,\\n                  snapshot_ref        TEXT,               -- 行情/账户快照引用\\n                  risk_policy_version INTEGER NOT NULL,\\n                  trading_day         TEXT NOT NULL,\\n                  triggered_at        TEXT NOT NULL,\\n                  recovery            TEXT NOT NULL CHECK (recovery IN (\'USER_ACKNOWLEDGE\',\'NEXT_TRADING_DAY_RECHECK\',\'EXPLICIT_RELEASE_RECHECK\')),\\n                  status              TEXT NOT NULL CHECK (status IN (\'ACTIVE\',\'RELEASED\')),\\n                  released_at         TEXT,\\n                  release_evidence    TEXT\\n                )"},{"type":"table","name":"risk_lock_events","table_name":"risk_lock_events","sql":"CREATE TABLE risk_lock_events (\\n                  seq INTEGER PRIMARY KEY AUTOINCREMENT,\\n                  lock_id TEXT NOT NULL,\\n                  phase TEXT NOT NULL CHECK(phase IN (\'TRIGGER\',\'RELEASE\')),\\n                  payload TEXT NOT NULL,\\n                  digest TEXT NOT NULL,\\n                  UNIQUE(lock_id,phase)\\n                )"},{"type":"table","name":"risk_lock_trigger_seq","table_name":"risk_lock_trigger_seq","sql":"CREATE TABLE risk_lock_trigger_seq (\\n                  rule        TEXT NOT NULL,\\n                  trading_day TEXT NOT NULL,\\n                  last_seq    INTEGER NOT NULL,\\n                  PRIMARY KEY (rule, trading_day)\\n                )"},{"type":"table","name":"risk_policy_audit","table_name":"risk_policy_audit","sql":"CREATE TABLE risk_policy_audit (\\n  audit_id     INTEGER PRIMARY KEY AUTOINCREMENT,\\n  account_id   TEXT NOT NULL,\\n  version      INTEGER NOT NULL,\\n  actor        TEXT NOT NULL CHECK (actor IN (\'USER_SESSION\',\'SYSTEM_RECOVERY\')),\\n  patch_digest TEXT NOT NULL,\\n  created_at   TEXT NOT NULL,\\n  confirmation TEXT CHECK (confirmation IS NULL OR confirmation = \'USER_INTENT\')\\n)"},{"type":"table","name":"risk_policy_store","table_name":"risk_policy_store","sql":"CREATE TABLE risk_policy_store (\\n  account_id          TEXT PRIMARY KEY,\\n  policy_json         TEXT NOT NULL,\\n  risk_policy_version INTEGER NOT NULL,\\n  updated_at          TEXT NOT NULL\\n)"},{"type":"table","name":"sqlite_sequence","table_name":"sqlite_sequence","sql":"CREATE TABLE sqlite_sequence(name,seq)"},{"type":"trigger","name":"trg_risk_lock_events_no_delete","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_delete BEFORE DELETE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_events_no_update","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_update BEFORE UPDATE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_policy_audit_no_delete","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_delete\\nBEFORE DELETE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"},{"type":"trigger","name":"trg_risk_policy_audit_no_update","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_update\\nBEFORE UPDATE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"}],"tables":{"daily_nav_snapshot":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"nav","TEXT",1,null,0],[2,"cash","TEXT",1,null,0],[3,"market_value","TEXT",1,null,0],[4,"status","TEXT",1,null,0],[5,"marks_digest","TEXT",0,null,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0],[7,"created_at","TEXT",1,null,0],[8,"observation","TEXT",0,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"nav","TEXT",1,null,0,0],[2,"cash","TEXT",1,null,0,0],[3,"market_value","TEXT",1,null,0,0],[4,"status","TEXT",1,null,0,0],[5,"marks_digest","TEXT",0,null,0,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0,0],[7,"created_at","TEXT",1,null,0,0],[8,"observation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_daily_nav_snapshot_1",1,"pk",0]],"indexes":{"sqlite_autoindex_daily_nav_snapshot_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"high_water_mark":{"table_info":[[0,"account_key","TEXT",0,null,1],[1,"value","TEXT",1,null,0],[2,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_key","TEXT",0,null,1,0],[1,"value","TEXT",1,null,0,0],[2,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_high_water_mark_1",1,"pk",0]],"indexes":{"sqlite_autoindex_high_water_mark_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_key",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"nav_snapshot_recovery":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"reason","TEXT",1,null,0],[2,"created_at","TEXT",1,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"reason","TEXT",1,null,0,0],[2,"created_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_nav_snapshot_recovery_1",1,"pk",0]],"indexes":{"sqlite_autoindex_nav_snapshot_recovery_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_events":{"table_info":[[0,"event_id","INTEGER",0,null,1],[1,"ts_utc","TEXT",1,null,0],[2,"trading_day","TEXT",1,null,0],[3,"type","TEXT",1,null,0],[4,"severity","TEXT",1,null,0],[5,"round_key","TEXT",0,null,0],[6,"task_key","TEXT",0,null,0],[7,"symbol","TEXT",0,null,0],[8,"payload_json","TEXT",1,null,0],[9,"source","TEXT",1,null,0],[10,"source_seq","INTEGER",0,null,0],[11,"digest","TEXT",0,null,0],[12,"created_at","TEXT",1,null,0]],"table_xinfo":[[0,"event_id","INTEGER",0,null,1,0],[1,"ts_utc","TEXT",1,null,0,0],[2,"trading_day","TEXT",1,null,0,0],[3,"type","TEXT",1,null,0,0],[4,"severity","TEXT",1,null,0,0],[5,"round_key","TEXT",0,null,0,0],[6,"task_key","TEXT",0,null,0,0],[7,"symbol","TEXT",0,null,0,0],[8,"payload_json","TEXT",1,null,0,0],[9,"source","TEXT",1,null,0,0],[10,"source_seq","INTEGER",0,null,0,0],[11,"digest","TEXT",0,null,0,0],[12,"created_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_events_type",0,"c",0],[1,"ix_risk_events_round",0,"c",0],[2,"ux_risk_events_source",1,"c",1]],"indexes":{"ix_risk_events_type":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,3,"type",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ix_risk_events_round":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,5,"round_key",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ux_risk_events_source":{"unique":1,"origin":"c","partial":1,"xinfo":[[0,9,"source",0,"BINARY",1],[1,10,"source_seq",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock":{"table_info":[[0,"lock_id","TEXT",0,null,1],[1,"rule","TEXT",1,null,0],[2,"mode","TEXT",1,null,0],[3,"metric_value","TEXT",0,null,0],[4,"threshold","TEXT",0,null,0],[5,"snapshot_ref","TEXT",0,null,0],[6,"risk_policy_version","INTEGER",1,null,0],[7,"trading_day","TEXT",1,null,0],[8,"triggered_at","TEXT",1,null,0],[9,"recovery","TEXT",1,null,0],[10,"status","TEXT",1,null,0],[11,"released_at","TEXT",0,null,0],[12,"release_evidence","TEXT",0,null,0]],"table_xinfo":[[0,"lock_id","TEXT",0,null,1,0],[1,"rule","TEXT",1,null,0,0],[2,"mode","TEXT",1,null,0,0],[3,"metric_value","TEXT",0,null,0,0],[4,"threshold","TEXT",0,null,0,0],[5,"snapshot_ref","TEXT",0,null,0,0],[6,"risk_policy_version","INTEGER",1,null,0,0],[7,"trading_day","TEXT",1,null,0,0],[8,"triggered_at","TEXT",1,null,0,0],[9,"recovery","TEXT",1,null,0,0],[10,"status","TEXT",1,null,0,0],[11,"released_at","TEXT",0,null,0,0],[12,"release_evidence","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_lock_status",0,"c",0],[1,"sqlite_autoindex_risk_lock_1",1,"pk",0]],"indexes":{"ix_risk_lock_status":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,10,"status",0,"BINARY",1],[1,8,"triggered_at",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"sqlite_autoindex_risk_lock_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"lock_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_lock_events":{"table_info":[[0,"seq","INTEGER",0,null,1],[1,"lock_id","TEXT",1,null,0],[2,"phase","TEXT",1,null,0],[3,"payload","TEXT",1,null,0],[4,"digest","TEXT",1,null,0]],"table_xinfo":[[0,"seq","INTEGER",0,null,1,0],[1,"lock_id","TEXT",1,null,0,0],[2,"phase","TEXT",1,null,0,0],[3,"payload","TEXT",1,null,0,0],[4,"digest","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_events_1",1,"u",0]],"indexes":{"sqlite_autoindex_risk_lock_events_1":{"unique":1,"origin":"u","partial":0,"xinfo":[[0,1,"lock_id",0,"BINARY",1],[1,2,"phase",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock_trigger_seq":{"table_info":[[0,"rule","TEXT",1,null,1],[1,"trading_day","TEXT",1,null,2],[2,"last_seq","INTEGER",1,null,0]],"table_xinfo":[[0,"rule","TEXT",1,null,1,0],[1,"trading_day","TEXT",1,null,2,0],[2,"last_seq","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_trigger_seq_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_lock_trigger_seq_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"rule",0,"BINARY",1],[1,1,"trading_day",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_policy_audit":{"table_info":[[0,"audit_id","INTEGER",0,null,1],[1,"account_id","TEXT",1,null,0],[2,"version","INTEGER",1,null,0],[3,"actor","TEXT",1,null,0],[4,"patch_digest","TEXT",1,null,0],[5,"created_at","TEXT",1,null,0],[6,"confirmation","TEXT",0,null,0]],"table_xinfo":[[0,"audit_id","INTEGER",0,null,1,0],[1,"account_id","TEXT",1,null,0,0],[2,"version","INTEGER",1,null,0,0],[3,"actor","TEXT",1,null,0,0],[4,"patch_digest","TEXT",1,null,0,0],[5,"created_at","TEXT",1,null,0,0],[6,"confirmation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"risk_policy_store":{"table_info":[[0,"account_id","TEXT",0,null,1],[1,"policy_json","TEXT",1,null,0],[2,"risk_policy_version","INTEGER",1,null,0],[3,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_id","TEXT",0,null,1,0],[1,"policy_json","TEXT",1,null,0,0],[2,"risk_policy_version","INTEGER",1,null,0,0],[3,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_policy_store_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_policy_store_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"sqlite_sequence":{"table_info":[[0,"name","",0,null,0],[1,"seq","",0,null,0]],"table_xinfo":[[0,"name","",0,null,0,0],[1,"seq","",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}}}},"LEGACY_NAV_PRE_OBSERVATION":{"groups":["RiskLockCore","Policy","EventCurrent","NavPreObservation"],"objects":[{"type":"index","name":"ix_risk_events_round","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_round ON risk_events(round_key, event_id)"},{"type":"index","name":"ix_risk_events_type","table_name":"risk_events","sql":"CREATE INDEX ix_risk_events_type ON risk_events(type, event_id)"},{"type":"index","name":"ix_risk_lock_status","table_name":"risk_lock","sql":"CREATE INDEX ix_risk_lock_status ON risk_lock(status, triggered_at)"},{"type":"index","name":"sqlite_autoindex_daily_nav_snapshot_1","table_name":"daily_nav_snapshot","sql":null},{"type":"index","name":"sqlite_autoindex_event_projection_cursors_1","table_name":"event_projection_cursors","sql":null},{"type":"index","name":"sqlite_autoindex_high_water_mark_1","table_name":"high_water_mark","sql":null},{"type":"index","name":"sqlite_autoindex_nav_snapshot_recovery_1","table_name":"nav_snapshot_recovery","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_1","table_name":"risk_lock","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_events_1","table_name":"risk_lock_events","sql":null},{"type":"index","name":"sqlite_autoindex_risk_lock_trigger_seq_1","table_name":"risk_lock_trigger_seq","sql":null},{"type":"index","name":"sqlite_autoindex_risk_policy_store_1","table_name":"risk_policy_store","sql":null},{"type":"index","name":"ux_risk_events_source","table_name":"risk_events","sql":"CREATE UNIQUE INDEX ux_risk_events_source ON risk_events(source, source_seq) WHERE source_seq IS NOT NULL"},{"type":"table","name":"daily_nav_snapshot","table_name":"daily_nav_snapshot","sql":"CREATE TABLE daily_nav_snapshot (\\n  trading_day   TEXT PRIMARY KEY,     -- YYYY-MM-DD，交易日历锚（D1）\\n  nav           TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  cash          TEXT NOT NULL,\\n  market_value  TEXT NOT NULL,\\n  status        TEXT NOT NULL CHECK (status IN (\'INDICATIVE\',\'INCOMPLETE\',\'UNAVAILABLE\')),\\n  marks_digest  TEXT,\\n  source        TEXT NOT NULL DEFAULT \'PORTFOLIO_VIEW\',\\n  created_at    TEXT NOT NULL\\n)"},{"type":"table","name":"event_projection_cursors","table_name":"event_projection_cursors","sql":"CREATE TABLE event_projection_cursors(source TEXT PRIMARY KEY,seq INTEGER NOT NULL,digest TEXT)"},{"type":"table","name":"event_projection_meta","table_name":"event_projection_meta","sql":"CREATE TABLE event_projection_meta(id INTEGER PRIMARY KEY CHECK(id=1),generation TEXT NOT NULL,last_id INTEGER NOT NULL)"},{"type":"table","name":"high_water_mark","table_name":"high_water_mark","sql":"CREATE TABLE high_water_mark (\\n  account_key   TEXT PRIMARY KEY,\\n  value         TEXT NOT NULL,        -- Decimal 字符串，元（CNY）\\n  updated_at    TEXT NOT NULL\\n)"},{"type":"table","name":"nav_snapshot_recovery","table_name":"nav_snapshot_recovery","sql":"CREATE TABLE nav_snapshot_recovery (\\n  trading_day   TEXT PRIMARY KEY,     -- 缺口交易日（YYYY-MM-DD）\\n  reason        TEXT NOT NULL,\\n  created_at    TEXT NOT NULL\\n)"},{"type":"table","name":"risk_events","table_name":"risk_events","sql":"CREATE TABLE risk_events (\\n  event_id      INTEGER PRIMARY KEY AUTOINCREMENT,\\n  ts_utc        TEXT NOT NULL,\\n  trading_day   TEXT NOT NULL,\\n  type          TEXT NOT NULL,\\n  severity      TEXT NOT NULL CHECK (severity IN (\'INFO\',\'WARN\',\'BLOCK\')),\\n  round_key     TEXT,\\n  task_key      TEXT,\\n  symbol        TEXT,\\n  payload_json  TEXT NOT NULL,\\n  source        TEXT NOT NULL,\\n  source_seq    INTEGER,\\n  digest        TEXT,\\n  created_at    TEXT NOT NULL\\n, account_id TEXT NOT NULL DEFAULT \'\', time_basis TEXT NOT NULL DEFAULT \'LEGACY_TIME_UNCLASSIFIED\', occurred_at TEXT, references_json TEXT NOT NULL DEFAULT \'{}\', projection_hash TEXT)"},{"type":"table","name":"risk_lock","table_name":"risk_lock","sql":"CREATE TABLE risk_lock (\\n                  lock_id             TEXT PRIMARY KEY,   -- risk-lock- + sha256(rule+trading_day+指标快照摘要)[:32]\\n                  rule                TEXT NOT NULL,      -- R1..R14\\n                  mode                TEXT NOT NULL CHECK (mode IN (\'RESEARCH_ONLY\',\'REDUCE_ONLY\')),\\n                  metric_value        TEXT,               -- 触发时指标值（Decimal 字符串/JSON）\\n                  threshold           TEXT,\\n                  snapshot_ref        TEXT,               -- 行情/账户快照引用\\n                  risk_policy_version INTEGER NOT NULL,\\n                  trading_day         TEXT NOT NULL,\\n                  triggered_at        TEXT NOT NULL,\\n                  recovery            TEXT NOT NULL CHECK (recovery IN (\'USER_ACKNOWLEDGE\',\'NEXT_TRADING_DAY_RECHECK\',\'EXPLICIT_RELEASE_RECHECK\')),\\n                  status              TEXT NOT NULL CHECK (status IN (\'ACTIVE\',\'RELEASED\')),\\n                  released_at         TEXT,\\n                  release_evidence    TEXT\\n                )"},{"type":"table","name":"risk_lock_events","table_name":"risk_lock_events","sql":"CREATE TABLE risk_lock_events (\\n                  seq INTEGER PRIMARY KEY AUTOINCREMENT,\\n                  lock_id TEXT NOT NULL,\\n                  phase TEXT NOT NULL CHECK(phase IN (\'TRIGGER\',\'RELEASE\')),\\n                  payload TEXT NOT NULL,\\n                  digest TEXT NOT NULL,\\n                  UNIQUE(lock_id,phase)\\n                )"},{"type":"table","name":"risk_lock_trigger_seq","table_name":"risk_lock_trigger_seq","sql":"CREATE TABLE risk_lock_trigger_seq (\\n                  rule        TEXT NOT NULL,\\n                  trading_day TEXT NOT NULL,\\n                  last_seq    INTEGER NOT NULL,\\n                  PRIMARY KEY (rule, trading_day)\\n                )"},{"type":"table","name":"risk_policy_audit","table_name":"risk_policy_audit","sql":"CREATE TABLE risk_policy_audit (\\n  audit_id     INTEGER PRIMARY KEY AUTOINCREMENT,\\n  account_id   TEXT NOT NULL,\\n  version      INTEGER NOT NULL,\\n  actor        TEXT NOT NULL CHECK (actor IN (\'USER_SESSION\',\'SYSTEM_RECOVERY\')),\\n  patch_digest TEXT NOT NULL,\\n  created_at   TEXT NOT NULL,\\n  confirmation TEXT CHECK (confirmation IS NULL OR confirmation = \'USER_INTENT\')\\n)"},{"type":"table","name":"risk_policy_store","table_name":"risk_policy_store","sql":"CREATE TABLE risk_policy_store (\\n  account_id          TEXT PRIMARY KEY,\\n  policy_json         TEXT NOT NULL,\\n  risk_policy_version INTEGER NOT NULL,\\n  updated_at          TEXT NOT NULL\\n)"},{"type":"table","name":"sqlite_sequence","table_name":"sqlite_sequence","sql":"CREATE TABLE sqlite_sequence(name,seq)"},{"type":"trigger","name":"trg_risk_lock_events_no_delete","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_delete BEFORE DELETE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_lock_events_no_update","table_name":"risk_lock_events","sql":"CREATE TRIGGER trg_risk_lock_events_no_update BEFORE UPDATE ON risk_lock_events\\n                BEGIN SELECT RAISE(ABORT,\'SOURCE_FACTS_APPEND_ONLY\'); END"},{"type":"trigger","name":"trg_risk_policy_audit_no_delete","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_delete\\nBEFORE DELETE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"},{"type":"trigger","name":"trg_risk_policy_audit_no_update","table_name":"risk_policy_audit","sql":"CREATE TRIGGER trg_risk_policy_audit_no_update\\nBEFORE UPDATE ON risk_policy_audit\\nBEGIN\\n  SELECT RAISE(ABORT, \'RISK_POLICY_AUDIT_APPEND_ONLY\');\\nEND"}],"tables":{"daily_nav_snapshot":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"nav","TEXT",1,null,0],[2,"cash","TEXT",1,null,0],[3,"market_value","TEXT",1,null,0],[4,"status","TEXT",1,null,0],[5,"marks_digest","TEXT",0,null,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0],[7,"created_at","TEXT",1,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"nav","TEXT",1,null,0,0],[2,"cash","TEXT",1,null,0,0],[3,"market_value","TEXT",1,null,0,0],[4,"status","TEXT",1,null,0,0],[5,"marks_digest","TEXT",0,null,0,0],[6,"source","TEXT",1,"\'PORTFOLIO_VIEW\'",0,0],[7,"created_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_daily_nav_snapshot_1",1,"pk",0]],"indexes":{"sqlite_autoindex_daily_nav_snapshot_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"event_projection_cursors":{"table_info":[[0,"source","TEXT",0,null,1],[1,"seq","INTEGER",1,null,0],[2,"digest","TEXT",0,null,0]],"table_xinfo":[[0,"source","TEXT",0,null,1,0],[1,"seq","INTEGER",1,null,0,0],[2,"digest","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_event_projection_cursors_1",1,"pk",0]],"indexes":{"sqlite_autoindex_event_projection_cursors_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"source",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"event_projection_meta":{"table_info":[[0,"id","INTEGER",0,null,1],[1,"generation","TEXT",1,null,0],[2,"last_id","INTEGER",1,null,0]],"table_xinfo":[[0,"id","INTEGER",0,null,1,0],[1,"generation","TEXT",1,null,0,0],[2,"last_id","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"high_water_mark":{"table_info":[[0,"account_key","TEXT",0,null,1],[1,"value","TEXT",1,null,0],[2,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_key","TEXT",0,null,1,0],[1,"value","TEXT",1,null,0,0],[2,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_high_water_mark_1",1,"pk",0]],"indexes":{"sqlite_autoindex_high_water_mark_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_key",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"nav_snapshot_recovery":{"table_info":[[0,"trading_day","TEXT",0,null,1],[1,"reason","TEXT",1,null,0],[2,"created_at","TEXT",1,null,0]],"table_xinfo":[[0,"trading_day","TEXT",0,null,1,0],[1,"reason","TEXT",1,null,0,0],[2,"created_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_nav_snapshot_recovery_1",1,"pk",0]],"indexes":{"sqlite_autoindex_nav_snapshot_recovery_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"trading_day",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_events":{"table_info":[[0,"event_id","INTEGER",0,null,1],[1,"ts_utc","TEXT",1,null,0],[2,"trading_day","TEXT",1,null,0],[3,"type","TEXT",1,null,0],[4,"severity","TEXT",1,null,0],[5,"round_key","TEXT",0,null,0],[6,"task_key","TEXT",0,null,0],[7,"symbol","TEXT",0,null,0],[8,"payload_json","TEXT",1,null,0],[9,"source","TEXT",1,null,0],[10,"source_seq","INTEGER",0,null,0],[11,"digest","TEXT",0,null,0],[12,"created_at","TEXT",1,null,0],[13,"account_id","TEXT",1,"\'\'",0],[14,"time_basis","TEXT",1,"\'LEGACY_TIME_UNCLASSIFIED\'",0],[15,"occurred_at","TEXT",0,null,0],[16,"references_json","TEXT",1,"\'{}\'",0],[17,"projection_hash","TEXT",0,null,0]],"table_xinfo":[[0,"event_id","INTEGER",0,null,1,0],[1,"ts_utc","TEXT",1,null,0,0],[2,"trading_day","TEXT",1,null,0,0],[3,"type","TEXT",1,null,0,0],[4,"severity","TEXT",1,null,0,0],[5,"round_key","TEXT",0,null,0,0],[6,"task_key","TEXT",0,null,0,0],[7,"symbol","TEXT",0,null,0,0],[8,"payload_json","TEXT",1,null,0,0],[9,"source","TEXT",1,null,0,0],[10,"source_seq","INTEGER",0,null,0,0],[11,"digest","TEXT",0,null,0,0],[12,"created_at","TEXT",1,null,0,0],[13,"account_id","TEXT",1,"\'\'",0,0],[14,"time_basis","TEXT",1,"\'LEGACY_TIME_UNCLASSIFIED\'",0,0],[15,"occurred_at","TEXT",0,null,0,0],[16,"references_json","TEXT",1,"\'{}\'",0,0],[17,"projection_hash","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_events_type",0,"c",0],[1,"ix_risk_events_round",0,"c",0],[2,"ux_risk_events_source",1,"c",1]],"indexes":{"ix_risk_events_type":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,3,"type",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ix_risk_events_round":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,5,"round_key",0,"BINARY",1],[1,0,"event_id",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"ux_risk_events_source":{"unique":1,"origin":"c","partial":1,"xinfo":[[0,9,"source",0,"BINARY",1],[1,10,"source_seq",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock":{"table_info":[[0,"lock_id","TEXT",0,null,1],[1,"rule","TEXT",1,null,0],[2,"mode","TEXT",1,null,0],[3,"metric_value","TEXT",0,null,0],[4,"threshold","TEXT",0,null,0],[5,"snapshot_ref","TEXT",0,null,0],[6,"risk_policy_version","INTEGER",1,null,0],[7,"trading_day","TEXT",1,null,0],[8,"triggered_at","TEXT",1,null,0],[9,"recovery","TEXT",1,null,0],[10,"status","TEXT",1,null,0],[11,"released_at","TEXT",0,null,0],[12,"release_evidence","TEXT",0,null,0]],"table_xinfo":[[0,"lock_id","TEXT",0,null,1,0],[1,"rule","TEXT",1,null,0,0],[2,"mode","TEXT",1,null,0,0],[3,"metric_value","TEXT",0,null,0,0],[4,"threshold","TEXT",0,null,0,0],[5,"snapshot_ref","TEXT",0,null,0,0],[6,"risk_policy_version","INTEGER",1,null,0,0],[7,"trading_day","TEXT",1,null,0,0],[8,"triggered_at","TEXT",1,null,0,0],[9,"recovery","TEXT",1,null,0,0],[10,"status","TEXT",1,null,0,0],[11,"released_at","TEXT",0,null,0,0],[12,"release_evidence","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[[0,"ix_risk_lock_status",0,"c",0],[1,"sqlite_autoindex_risk_lock_1",1,"pk",0]],"indexes":{"ix_risk_lock_status":{"unique":0,"origin":"c","partial":0,"xinfo":[[0,10,"status",0,"BINARY",1],[1,8,"triggered_at",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]},"sqlite_autoindex_risk_lock_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"lock_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"risk_lock_events":{"table_info":[[0,"seq","INTEGER",0,null,1],[1,"lock_id","TEXT",1,null,0],[2,"phase","TEXT",1,null,0],[3,"payload","TEXT",1,null,0],[4,"digest","TEXT",1,null,0]],"table_xinfo":[[0,"seq","INTEGER",0,null,1,0],[1,"lock_id","TEXT",1,null,0,0],[2,"phase","TEXT",1,null,0,0],[3,"payload","TEXT",1,null,0,0],[4,"digest","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_events_1",1,"u",0]],"indexes":{"sqlite_autoindex_risk_lock_events_1":{"unique":1,"origin":"u","partial":0,"xinfo":[[0,1,"lock_id",0,"BINARY",1],[1,2,"phase",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_lock_trigger_seq":{"table_info":[[0,"rule","TEXT",1,null,1],[1,"trading_day","TEXT",1,null,2],[2,"last_seq","INTEGER",1,null,0]],"table_xinfo":[[0,"rule","TEXT",1,null,1,0],[1,"trading_day","TEXT",1,null,2,0],[2,"last_seq","INTEGER",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_lock_trigger_seq_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_lock_trigger_seq_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"rule",0,"BINARY",1],[1,1,"trading_day",0,"BINARY",1],[2,-1,null,0,"BINARY",0]]}}},"risk_policy_audit":{"table_info":[[0,"audit_id","INTEGER",0,null,1],[1,"account_id","TEXT",1,null,0],[2,"version","INTEGER",1,null,0],[3,"actor","TEXT",1,null,0],[4,"patch_digest","TEXT",1,null,0],[5,"created_at","TEXT",1,null,0],[6,"confirmation","TEXT",0,null,0]],"table_xinfo":[[0,"audit_id","INTEGER",0,null,1,0],[1,"account_id","TEXT",1,null,0,0],[2,"version","INTEGER",1,null,0,0],[3,"actor","TEXT",1,null,0,0],[4,"patch_digest","TEXT",1,null,0,0],[5,"created_at","TEXT",1,null,0,0],[6,"confirmation","TEXT",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}},"risk_policy_store":{"table_info":[[0,"account_id","TEXT",0,null,1],[1,"policy_json","TEXT",1,null,0],[2,"risk_policy_version","INTEGER",1,null,0],[3,"updated_at","TEXT",1,null,0]],"table_xinfo":[[0,"account_id","TEXT",0,null,1,0],[1,"policy_json","TEXT",1,null,0,0],[2,"risk_policy_version","INTEGER",1,null,0,0],[3,"updated_at","TEXT",1,null,0,0]],"foreign_keys":[],"index_list":[[0,"sqlite_autoindex_risk_policy_store_1",1,"pk",0]],"indexes":{"sqlite_autoindex_risk_policy_store_1":{"unique":1,"origin":"pk","partial":0,"xinfo":[[0,0,"account_id",0,"BINARY",1],[1,-1,null,0,"BINARY",0]]}}},"sqlite_sequence":{"table_info":[[0,"name","",0,null,0],[1,"seq","",0,null,0]],"table_xinfo":[[0,"name","",0,null,0,0],[1,"seq","",0,null,0,0]],"foreign_keys":[],"index_list":[],"indexes":{}}}}}'
_RISK_CLOSED_VARIANTS = json.loads(_RISK_CLOSED_VARIANTS_JSON)
_RISK_CLOSED_GROUP_TABLES = {
    "RiskLockCore": frozenset({"risk_lock", "risk_lock_events", "risk_lock_trigger_seq", "sqlite_sequence"}),
    "Policy": frozenset({"risk_policy_store", "risk_policy_audit"}),
    "Event": frozenset({"risk_events", "event_projection_cursors", "event_projection_meta"}),
    "Nav": frozenset({"daily_nav_snapshot", "nav_snapshot_recovery", "high_water_mark"}),
    "Safe15": frozenset({"risk_lock_safety_contracts", "risk_lock_safety_observations"}),
    "Quota": frozenset({"round_quota", "round_quota_reservation"}),
}
_RISK_CLOSED_GROUP_VARIANTS = {
    "RiskLockCore": ("CURRENT_NO_SAFE15_NO_LEGACY_QUOTA",),
    "Policy": ("CURRENT_NO_SAFE15_NO_LEGACY_QUOTA",),
    "Event": ("CURRENT_NO_SAFE15_NO_LEGACY_QUOTA", "LEGACY_EVENT_PRE_PROJECTION"),
    "Nav": ("CURRENT_NO_SAFE15_NO_LEGACY_QUOTA", "LEGACY_NAV_PRE_OBSERVATION"),
    "Safe15": ("CURRENT_SAFE15_NO_LEGACY_QUOTA",),
    "Quota": ("CURRENT_NO_SAFE15_WITH_LEGACY_QUOTA",),
}


def _risk_closed_empty_facts(sqlite_version: str | None = None) -> dict[str, Any]:
    return {
        "sqlite_version": sqlite_version,
        "schema_objects_checked": [],
        "unexpected_owned_objects": [],
        "unclassified_objects": [],
        "owner_scope": "CLOSED",
        "database_scope_result": "UNVERIFIED",
        "database_scope_detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED",
    }


def _risk_closed_result(
    result: str,
    detail_code: str,
    facts: dict[str, Any] | None = None,
    *,
    schema_id: str = _RISK_CLOSED_NAMESPACE_SCHEMA_ID,
    validator_id: str = "SQLiteOwnerSchema/1",
) -> dict[str, Any]:
    values = facts if facts is not None else _risk_closed_empty_facts()
    values["database_scope_result"] = result
    values["database_scope_detail_code"] = detail_code
    return {
        "validator_id": validator_id,
        "schema_id": schema_id,
        "result": result,
        "detail_code": detail_code,
        "facts": values,
    }


def _risk_v8_empty_facts(sqlite_version: str | None = None) -> dict[str, Any]:
    facts = _risk_closed_empty_facts(sqlite_version)
    facts["owner_scope"] = "CLOSED_V8_OWNER_NAMESPACE_SET"
    facts["owner_namespace_states"] = {}
    return facts


def _risk_v8_result(
    result: str,
    detail_code: str,
    facts: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return _risk_closed_result(
        result,
        detail_code,
        facts if facts is not None else _risk_v8_empty_facts(),
        schema_id=_RISK_V8_NAMESPACE_SCHEMA_ID,
        validator_id="SQLiteOwnerSchema/2",
    )


def _risk_closed_group_descriptor(group: str, variant_id: str) -> dict[str, Any]:
    variant = _RISK_CLOSED_VARIANTS[variant_id]
    group_tables = _RISK_CLOSED_GROUP_TABLES[group]
    objects = [obj for obj in variant["objects"] if obj["table_name"] in group_tables]
    tables = {name: value for name, value in variant["tables"].items() if name in group_tables}
    names = {obj["name"] for candidate in _RISK_CLOSED_VARIANTS.values()
             for obj in candidate["objects"] if obj["table_name"] in group_tables}
    return {"objects": objects, "tables": tables, "names": names}


def _risk_closed_set_mismatch_code(missing: set[tuple[str, str, str]],
                                   extra: set[tuple[str, str, str]]) -> str:
    types = {item[0] for item in missing | extra}
    if "table" in types or "view" in types:
        return "SQLITE_SCHEMA_OBJECT_SET_MISMATCH"
    if "index" in types:
        names = {item[1] for item in missing | extra if item[0] == "index"}
        if any(name.startswith("sqlite_autoindex_") for name in names):
            return "SQLITE_SCHEMA_AUTOINDEX_MISMATCH"
        return "SQLITE_SCHEMA_INDEX_SET_MISMATCH"
    if "trigger" in types:
        return "SQLITE_SCHEMA_TRIGGER_SET_MISMATCH"
    return "SQLITE_SCHEMA_OBJECT_SET_MISMATCH"


def _risk_closed_read_pragma(db: sqlite3.Connection, pragma: str, identifier: str,
                             expected_count: int) -> list[list[Any]] | None:
    cursor = db.execute(f"PRAGMA main.{pragma}({_quote_identifier(identifier)})")
    rows = [list(row) for row in cursor.fetchmany(expected_count + 1)]
    cursor.close()
    return rows


def _risk_closed_group_check(db: sqlite3.Connection, actual: list[dict[str, Any]],
                             group: str, variant_id: str) -> str | None:
    descriptor = _risk_closed_group_descriptor(group, variant_id)
    group_tables = _RISK_CLOSED_GROUP_TABLES[group]
    actual_group = [obj for obj in actual if obj["table_name"] in group_tables or obj["name"] in descriptor["names"]]
    expected_group = descriptor["objects"]
    expected_signatures = {_signature(obj) for obj in expected_group}
    actual_signatures = {_signature(obj) for obj in actual_group}
    if actual_signatures != expected_signatures:
        return _risk_closed_set_mismatch_code(expected_signatures - actual_signatures,
                                              actual_signatures - expected_signatures)
    by_key = {(obj["type"], obj["name"]): obj for obj in actual_group}
    for expected in expected_group:
        observed = by_key.get((expected["type"], expected["name"]))
        if observed is None or observed["table_name"] != expected["table_name"]:
            return "SQLITE_SCHEMA_OBJECT_SET_MISMATCH"
        if expected["sql"] is None or observed["sql"] is None:
            if expected["sql"] != observed["sql"]:
                return "SQLITE_SCHEMA_AUTOINDEX_MISMATCH" if expected["name"].startswith("sqlite_autoindex_") else "SQLITE_SCHEMA_DDL_MISMATCH"
        else:
            try:
                if _tokenize_sql(expected["sql"]) != _tokenize_sql(observed["sql"]):
                    return "SQLITE_SCHEMA_DDL_MISMATCH"
            except _SqlTokenizationError:
                return "SQLITE_SCHEMA_UNCLASSIFIED_OBJECT"
    try:
        for table_name, expected_table in descriptor["tables"].items():
            table_info = _risk_closed_read_pragma(db, "table_info", table_name, len(expected_table["table_info"]))
            if table_info is None or table_info != expected_table["table_info"]:
                return "SQLITE_SCHEMA_COLUMN_MISMATCH"
            table_xinfo = _risk_closed_read_pragma(db, "table_xinfo", table_name, len(expected_table["table_xinfo"]))
            if table_xinfo is None or table_xinfo != expected_table["table_xinfo"]:
                return "SQLITE_SCHEMA_COLUMN_MISMATCH"
            foreign_keys = _risk_closed_read_pragma(db, "foreign_key_list", table_name, len(expected_table["foreign_keys"]))
            if foreign_keys is None or foreign_keys != expected_table["foreign_keys"]:
                return "SQLITE_SCHEMA_FOREIGN_KEY_MISMATCH"
            index_list = _risk_closed_read_pragma(db, "index_list", table_name, len(expected_table["index_list"]))
            if index_list is None or index_list != expected_table["index_list"]:
                observed_names = {row[1] for row in index_list or [] if len(row) > 1 and type(row[1]) is str}
                expected_names = {row[1] for row in expected_table["index_list"] if len(row) > 1 and type(row[1]) is str}
                if any(name.startswith("sqlite_autoindex_") for name in observed_names ^ expected_names):
                    return "SQLITE_SCHEMA_AUTOINDEX_MISMATCH"
                return "SQLITE_SCHEMA_INDEX_SET_MISMATCH"
            for index_name, expected_index in expected_table["indexes"].items():
                actual_xinfo = _risk_closed_read_pragma(db, "index_xinfo", index_name, len(expected_index["xinfo"]))
                if actual_xinfo is None or actual_xinfo != expected_index["xinfo"]:
                    return "SQLITE_SCHEMA_AUTOINDEX_MISMATCH" if index_name.startswith("sqlite_autoindex_") else "SQLITE_SCHEMA_INDEX_SET_MISMATCH"
    except sqlite3.Error:
        return "SQLITE_SCHEMA_READ_FAILED"
    except (UnicodeError, TypeError, ValueError):
        return "SQLITE_SCHEMA_READ_FAILED"
    return None


def _risk_closed_schema_check(
    db: sqlite3.Connection,
    sqlite_version: str,
    *,
    v8_owner_absence: bool = False,
) -> dict[str, Any]:
    facts = (
        _risk_v8_empty_facts(sqlite_version)
        if v8_owner_absence
        else _risk_closed_empty_facts(sqlite_version)
    )

    def finish(result: str, detail_code: str, values: dict[str, Any] | None = None) -> dict[str, Any]:
        if v8_owner_absence:
            return _risk_v8_result(result, detail_code, values if values is not None else facts)
        return _risk_closed_result(result, detail_code, values if values is not None else facts)

    try:
        cursor = db.execute("SELECT type,name,tbl_name,sql FROM main.sqlite_master")
        rows = cursor.fetchmany(_MAX_SCHEMA_OBJECTS + 1)
        cursor.close()
        if len(rows) > _MAX_SCHEMA_OBJECTS:
            return finish("UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED", facts)
        actual: list[dict[str, Any]] = []
        total_ddl = 0
        for row in rows:
            if len(row) != 4:
                return finish("UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
            kind, name, table_name, sql = row
            if type(kind) is not str or type(name) is not str or type(table_name) is not str:
                return finish("UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
            if len(name.encode("utf-8")) > _MAX_IDENTIFIER_BYTES or len(table_name.encode("utf-8")) > _MAX_IDENTIFIER_BYTES:
                return finish("UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED", facts)
            if sql is not None:
                if type(sql) is not str:
                    return finish("UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
                size = len(sql.encode("utf-8"))
                if size > _MAX_OBJECT_DDL_BYTES:
                    return finish("UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED", facts)
                total_ddl += size
                if total_ddl > _MAX_TOTAL_DDL_BYTES:
                    return finish("UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED", facts)
            actual.append({"type": kind, "name": name, "table_name": table_name, "sql": sql})
    except sqlite3.Error:
        return finish("UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
    except (UnicodeError, TypeError, ValueError):
        return finish("UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)

    all_expected = [obj for variant in _RISK_CLOSED_VARIANTS.values() for obj in variant["objects"]]
    known_signatures = {_signature(obj) for obj in all_expected}
    known_names = {obj["name"] for obj in all_expected}
    known_tables = set().union(*_RISK_CLOSED_GROUP_TABLES.values())
    extras = [obj for obj in actual if _signature(obj) not in known_signatures]
    facts["schema_objects_checked"] = sorted(f"{obj['type']}:{obj['name']}" for obj in actual)
    facts["unexpected_owned_objects"] = sorted(
        (_display_object(obj) for obj in extras if obj["table_name"] in known_tables or obj["name"] in known_names),
        key=lambda item: (item["type"], item["name"], item["table_name"]),
    )
    facts["unclassified_objects"] = sorted(
        (_display_object(obj) for obj in extras if obj["table_name"] not in known_tables and obj["name"] not in known_names),
        key=lambda item: (item["type"], item["name"], item["table_name"]),
    )

    current_variant = "CURRENT_NO_SAFE15_NO_LEGACY_QUOTA"
    presence = {}
    for group, table_names in _RISK_CLOSED_GROUP_TABLES.items():
        marker_tables = table_names - {"sqlite_sequence"} if v8_owner_absence else table_names
        group_names = {obj["name"] for variant in _RISK_CLOSED_VARIANTS.values()
                       for obj in variant["objects"] if obj["table_name"] in marker_tables}
        presence[group] = any(
            obj["table_name"] in marker_tables or obj["name"] in group_names
            for obj in actual
        )

    if v8_owner_absence:
        namespace_state = lambda present: "PRESENT" if present else "SHARED_NAMESPACE_ABSENT"
        facts["owner_namespace_states"] = {
            "RiskLockStore": namespace_state(presence["RiskLockCore"] or presence["Safe15"]),
            "RiskPolicyStore": namespace_state(presence["Policy"]),
            "RiskEventStream": namespace_state(presence["Event"]),
            "DailyNavSnapshotStore": namespace_state(presence["Nav"]),
            "RoundQuotaLedger": namespace_state(presence["Quota"]),
        }

    failures: list[str] = []
    if presence["RiskLockCore"]:
        code = _risk_closed_group_check(db, actual, "RiskLockCore", current_variant)
        if code:
            failures.append(code)
    elif not v8_owner_absence:
        failures.append("SQLITE_SCHEMA_OBJECT_SET_MISMATCH")
    if presence["Policy"]:
        code = _risk_closed_group_check(db, actual, "Policy", current_variant)
        if code:
            failures.append(code)
    elif v8_owner_absence:
        failures.append("SQLITE_SCHEMA_OBJECT_SET_MISMATCH")

    legacy_seen = False
    if presence["Event"]:
        current_error = _risk_closed_group_check(db, actual, "Event", current_variant)
        if current_error is None:
            pass
        else:
            legacy_error = _risk_closed_group_check(db, actual, "Event", "LEGACY_EVENT_PRE_PROJECTION")
            if legacy_error is None:
                legacy_seen = True
            else:
                failures.append(current_error)
    if presence["Nav"]:
        current_error = _risk_closed_group_check(db, actual, "Nav", current_variant)
        if current_error is None:
            pass
        else:
            legacy_error = _risk_closed_group_check(db, actual, "Nav", "LEGACY_NAV_PRE_OBSERVATION")
            if legacy_error is None:
                legacy_seen = True
            else:
                failures.append(current_error)
    for group, variant_id in (("Safe15", "CURRENT_SAFE15_NO_LEGACY_QUOTA"),
                              ("Quota", "CURRENT_NO_SAFE15_WITH_LEGACY_QUOTA")):
        if presence[group]:
            code = _risk_closed_group_check(db, actual, group, variant_id)
            if code:
                failures.append(code)
    if v8_owner_absence and presence["Safe15"] and not presence["RiskLockCore"]:
        failures.append("SQLITE_SCHEMA_OBJECT_SET_MISMATCH")

    if extras:
        extra_types = {obj["type"] for obj in extras}
        if "table" in extra_types or "view" in extra_types:
            failures.append("SQLITE_SCHEMA_OBJECT_SET_MISMATCH")
        elif "index" in extra_types:
            if any(obj["name"].startswith("sqlite_autoindex_") for obj in extras if obj["type"] == "index"):
                failures.append("SQLITE_SCHEMA_AUTOINDEX_MISMATCH")
            else:
                failures.append("SQLITE_SCHEMA_INDEX_SET_MISMATCH")
        elif "trigger" in extra_types:
            failures.append("SQLITE_SCHEMA_TRIGGER_SET_MISMATCH")
        else:
            failures.append("SQLITE_SCHEMA_OBJECT_SET_MISMATCH")
    if failures:
        return finish("FAIL", failures[0], facts)
    if legacy_seen:
        return finish("UNVERIFIED", "SQLITE_SCHEMA_LEGACY_VARIANT_UNQUALIFIED", facts)
    if not v8_owner_absence and (not presence["Policy"] or not presence["Event"] or not presence["Nav"]):
        return finish("UNVERIFIED", "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED", facts)
    return finish("PASS", "SQLITE_SCHEMA_MATCH", facts)


class _SqlTokenizationError(ValueError):
    pass


def _base_facts(schema_id: str | None, sqlite_version: str | None = None) -> dict[str, Any]:
    definition = _FROZEN_DESCRIPTORS.get(schema_id) if type(schema_id) is str else None
    owner_scope = definition["owner_scope"] if definition else None
    if owner_scope == "COMPONENT_ONLY":
        database_scope_detail_code = "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED"
    else:
        database_scope_detail_code = "SQLITE_SCHEMA_UNCLASSIFIED_OBJECT"
    return {
        "sqlite_version": sqlite_version,
        "schema_objects_checked": [],
        "unexpected_owned_objects": [],
        "unclassified_objects": [],
        "owner_scope": owner_scope,
        "database_scope_result": "UNVERIFIED",
        "database_scope_detail_code": database_scope_detail_code,
    }


def _result(
    schema_id: str | None,
    result: str,
    detail_code: str,
    facts: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "validator_id": "SQLiteOwnerSchema/1",
        "schema_id": schema_id,
        "result": result,
        "detail_code": detail_code,
        "facts": facts if facts is not None else _base_facts(schema_id),
    }


def _is_ident_start(ch: str) -> bool:
    return ch == "_" or ch == "$" or ch.isalpha() or ord(ch) >= 128


def _is_ident_continue(ch: str) -> bool:
    return _is_ident_start(ch) or ch.isdigit()


def _scan_quoted(sql: str, start: int, opener: str, closer: str) -> int:
    index = start + 1
    while index < len(sql):
        if sql[index] == closer:
            if opener != "[" and index + 1 < len(sql) and sql[index + 1] == closer:
                index += 2
                continue
            if opener == "[" and index + 1 < len(sql) and sql[index + 1] == closer:
                index += 2
                continue
            return index + 1
        index += 1
    raise _SqlTokenizationError("unterminated opaque token")


def _tokenize_sql(sql: str) -> tuple[tuple[str, str], ...]:
    """Tokenize bounded DDL, retaining opaque tokens byte-for-byte as text."""
    if type(sql) is not str:
        raise _SqlTokenizationError("DDL is not text")
    tokens: list[tuple[str, str]] = []
    i = 0
    size = len(sql)
    while i < size:
        ch = sql[i]
        if ch.isspace():
            i += 1
            continue
        if sql.startswith("--", i):
            end = i + 2
            while end < size and sql[end] not in "\r\n":
                end += 1
            tokens.append(("comment", sql[i:end]))
            i = end
            continue
        if sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            if end < 0:
                raise _SqlTokenizationError("unterminated block comment")
            end += 2
            tokens.append(("comment", sql[i:end]))
            i = end
            continue
        if ch == "'":
            end = _scan_quoted(sql, i, "'", "'")
            tokens.append(("string", sql[i:end]))
            i = end
            continue
        if ch in {'"', "`", "["}:
            closer = "]" if ch == "[" else ch
            end = _scan_quoted(sql, i, ch, closer)
            tokens.append(("quoted_identifier", sql[i:end]))
            i = end
            continue
        if _is_ident_start(ch):
            end = i + 1
            while end < size and _is_ident_continue(sql[end]):
                end += 1
            word = sql[i:end]
            if word.isascii() and word.upper() in _KEYWORDS:
                tokens.append(("keyword", word.upper()))
            else:
                tokens.append(("identifier", word))
            i = end
            continue
        if ch.isdigit():
            end = i + 1
            while end < size and (sql[end].isdigit() or sql[end] in ".eE+-"):
                # A sign is only part of a number immediately after an exponent.
                if sql[end] in "+-" and sql[end - 1] not in "eE":
                    break
                end += 1
            tokens.append(("number", sql[i:end]))
            i = end
            continue
        if ch in "(),;.+-*/%<>=!|&~^?:":
            two = sql[i:i + 2]
            if two in {"<=", ">=", "<>", "!=", "==", "||", "<<", ">>"}:
                tokens.append(("symbol", two))
                i += 2
            else:
                tokens.append(("symbol", ch))
                i += 1
            continue
        raise _SqlTokenizationError("unsupported SQL character")
    return tuple(tokens)


def _quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _pragma_rows(db: sqlite3.Connection, pragma: str, identifier: str) -> list[list[Any]]:
    # identifiers are drawn only from the frozen code-owned descriptor.
    sql = f"PRAGMA main.{pragma}({_quote_identifier(identifier)})"
    return [list(row) for row in db.execute(sql).fetchall()]


def _object_record(row: tuple[Any, ...]) -> dict[str, Any]:
    return {"type": row[0], "name": row[1], "table_name": row[2], "sql": row[3]}


def _signature(obj: dict[str, Any]) -> tuple[str, str, str]:
    return obj["type"], obj["name"], obj["table_name"]


def _display_object(obj: dict[str, Any]) -> dict[str, str]:
    return {"type": obj["type"], "name": obj["name"], "table_name": obj["table_name"]}


def _selected_variant(
    schema_id: str,
    definition: dict[str, Any],
    object_names: set[str],
) -> dict[str, Any]:
    variants = definition["variants"]
    if schema_id == _RISK_LOCK_CORE_SCHEMA_ID and len(variants) > 1:
        if object_names & set(definition["safe15_activation_names"]):
            return variants[1]
    return variants[0]


def _schema_check(
    db: sqlite3.Connection,
    schema_id: str,
    sqlite_version: str,
    definition: dict[str, Any],
) -> dict[str, Any]:
    facts = _base_facts(schema_id, sqlite_version)
    try:
        cursor = db.execute(
            "SELECT type,name,tbl_name,"
            "CASE WHEN sql IS NULL THEN NULL ELSE length(CAST(sql AS BLOB)) END "
            "FROM main.sqlite_master"
        )
        metadata: list[tuple[str, str, str, int | None]] = []
        total_ddl = 0
        for row in cursor:
            if len(metadata) >= _MAX_SCHEMA_OBJECTS:
                return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED", facts)
            kind, name, table_name, ddl_bytes = row
            if type(kind) is not str or type(name) is not str or type(table_name) is not str:
                return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
            if len(name.encode("utf-8")) > _MAX_IDENTIFIER_BYTES or len(table_name.encode("utf-8")) > _MAX_IDENTIFIER_BYTES:
                return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED", facts)
            if ddl_bytes is not None:
                if type(ddl_bytes) is not int or ddl_bytes < 0:
                    return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
                if ddl_bytes > _MAX_OBJECT_DDL_BYTES:
                    return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED", facts)
                total_ddl += ddl_bytes
                if total_ddl > _MAX_TOTAL_DDL_BYTES:
                    return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED", facts)
            metadata.append((kind, name, table_name, ddl_bytes))
        cursor.close()

        fetched = db.execute("SELECT type,name,tbl_name,sql FROM main.sqlite_master").fetchall()
        if len(fetched) != len(metadata):
            return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
        actual: list[dict[str, Any]] = []
        by_key: dict[tuple[str, str], dict[str, Any]] = {}
        for meta, row in zip(metadata, fetched):
            kind, name, table_name, ddl_bytes = meta
            if (row[0], row[1], row[2]) != (kind, name, table_name):
                return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
            sql = row[3]
            if sql is not None:
                if type(sql) is not str:
                    return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
                encoded_len = len(sql.encode("utf-8"))
                if ddl_bytes != encoded_len:
                    return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
            obj = _object_record(row)
            actual.append(obj)
            by_key[(kind, name)] = obj
    except sqlite3.Error:
        return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
    except (UnicodeError, TypeError, ValueError):
        return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)

    object_names = {obj["name"] for obj in actual}
    variant = _selected_variant(schema_id, definition, object_names)
    expected_objects = variant["objects"]
    expected_signatures = {_signature(obj) for obj in expected_objects}
    known_names: set[str] = set()
    known_table_names: set[str] = set(definition["owner_tables"])
    for candidate_variant in definition["variants"]:
        known_names.update(obj["name"] for obj in candidate_variant["objects"])
        known_table_names.update(candidate_variant["tables"])
    if definition["kind"] == "session":
        owner_objects = actual
        unclassified: list[dict[str, str]] = []
    else:
        owner_objects = [
            obj for obj in actual
            if obj["name"] in known_names
            or obj["table_name"] in known_table_names
            or obj["name"] in known_table_names
        ]
        unclassified = [
            _display_object(obj) for obj in actual if obj not in owner_objects
        ]
    actual_signatures = {_signature(obj) for obj in owner_objects}
    missing = expected_signatures - actual_signatures
    extra = actual_signatures - expected_signatures
    unexpected_objects = sorted(
        (_display_object(obj) for obj in owner_objects if _signature(obj) in extra),
        key=lambda item: (item["type"], item["name"], item["table_name"]),
    )
    facts["schema_objects_checked"] = sorted(
        f"{obj['type']}:{obj['name']}" for obj in expected_objects
    )
    facts["unexpected_owned_objects"] = unexpected_objects
    facts["unclassified_objects"] = sorted(
        unclassified, key=lambda item: (item["type"], item["name"], item["table_name"])
    )

    expected_sequence = any(obj["name"] == "sqlite_sequence" for obj in expected_objects)
    actual_sequence = any(obj["name"] == "sqlite_sequence" for obj in actual)
    if expected_sequence != actual_sequence:
        return _result(schema_id, "FAIL", "SQLITE_SCHEMA_SEQUENCE_MISMATCH", facts)

    missing_types = {sig[0] for sig in missing}
    extra_types = {sig[0] for sig in extra}
    if missing or extra:
        if "table" in missing_types or "table" in extra_types or "view" in missing_types or "view" in extra_types:
            return _result(schema_id, "FAIL", "SQLITE_SCHEMA_OBJECT_SET_MISMATCH", facts)
        index_names = {sig[1] for sig in missing | extra if sig[0] == "index"}
        if index_names:
            if any(name.startswith("sqlite_autoindex_") for name in index_names):
                return _result(schema_id, "FAIL", "SQLITE_SCHEMA_AUTOINDEX_MISMATCH", facts)
            return _result(schema_id, "FAIL", "SQLITE_SCHEMA_INDEX_SET_MISMATCH", facts)
        if "trigger" in missing_types or "trigger" in extra_types:
            return _result(schema_id, "FAIL", "SQLITE_SCHEMA_TRIGGER_SET_MISMATCH", facts)
        return _result(schema_id, "FAIL", "SQLITE_SCHEMA_OBJECT_SET_MISMATCH", facts)

    expected_by_key = {(obj["type"], obj["name"]): obj for obj in expected_objects}
    for key, expected in expected_by_key.items():
        observed = by_key.get(key)
        if observed is None or observed["table_name"] != expected["table_name"]:
            return _result(schema_id, "FAIL", "SQLITE_SCHEMA_OBJECT_SET_MISMATCH", facts)
        if expected["sql"] is None or observed["sql"] is None:
            if expected["sql"] != observed["sql"]:
                code = "SQLITE_SCHEMA_AUTOINDEX_MISMATCH" if expected["name"].startswith("sqlite_autoindex_") else "SQLITE_SCHEMA_DDL_MISMATCH"
                return _result(schema_id, "FAIL", code, facts)
        else:
            try:
                expected_tokens = _tokenize_sql(expected["sql"])
                observed_tokens = _tokenize_sql(observed["sql"])
            except _SqlTokenizationError:
                return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_UNCLASSIFIED_OBJECT", facts)
            if expected_tokens != observed_tokens:
                return _result(schema_id, "FAIL", "SQLITE_SCHEMA_DDL_MISMATCH", facts)

    try:
        for table_name, expected_table in variant["tables"].items():
            xinfo = _pragma_rows(db, "table_xinfo", table_name)
            if any(type(row[1]) is str and len(row[1].encode("utf-8")) > _MAX_IDENTIFIER_BYTES for row in xinfo):
                return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED", facts)
            if xinfo != expected_table["table_xinfo"]:
                return _result(schema_id, "FAIL", "SQLITE_SCHEMA_COLUMN_MISMATCH", facts)
            foreign_keys = _pragma_rows(db, "foreign_key_list", table_name)
            if foreign_keys != expected_table["foreign_keys"]:
                return _result(schema_id, "FAIL", "SQLITE_SCHEMA_FOREIGN_KEY_MISMATCH", facts)
            expected_indexes = variant["indexes"].get(table_name, {})
            actual_index_rows = _pragma_rows(db, "index_list", table_name)
            actual_indexes: dict[str, dict[str, Any]] = {}
            for row in actual_index_rows:
                if len(row) != 5:
                    return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
                _sequence, name, unique, origin, partial = row
                if type(name) is not str:
                    return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
                actual_indexes[name] = {"unique": unique, "origin": origin, "partial": partial}
            if set(actual_indexes) != set(expected_indexes):
                difference = set(actual_indexes) ^ set(expected_indexes)
                if any(name.startswith("sqlite_autoindex_") for name in difference):
                    return _result(schema_id, "FAIL", "SQLITE_SCHEMA_AUTOINDEX_MISMATCH", facts)
                return _result(schema_id, "FAIL", "SQLITE_SCHEMA_INDEX_SET_MISMATCH", facts)
            for index_name, expected_index in expected_indexes.items():
                if actual_indexes[index_name] != {
                    "unique": expected_index["unique"],
                    "origin": expected_index["origin"],
                    "partial": expected_index["partial"],
                }:
                    return _result(schema_id, "FAIL", "SQLITE_SCHEMA_INDEX_SET_MISMATCH", facts)
                index_xinfo = _pragma_rows(db, "index_xinfo", index_name)
                if index_xinfo != expected_index["xinfo"]:
                    return _result(schema_id, "FAIL", "SQLITE_SCHEMA_AUTOINDEX_MISMATCH" if index_name.startswith("sqlite_autoindex_") else "SQLITE_SCHEMA_INDEX_SET_MISMATCH", facts)
    except sqlite3.Error:
        return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)
    except (UnicodeError, TypeError, ValueError):
        return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED", facts)

    facts["database_scope_result"] = "PASS" if definition["owner_scope"] == "CLOSED" else "UNVERIFIED"
    facts["database_scope_detail_code"] = (
        "SQLITE_SCHEMA_MATCH"
        if definition["owner_scope"] == "CLOSED"
        else "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED"
    )
    return _result(schema_id, "PASS", "SQLITE_SCHEMA_MATCH", facts)


@contextmanager
def _encode_v8_risk_witness_for_archive(sqlite_version: str | None):
    """Replay the hash-bound archive's version on successful V8 risk checks."""
    if sqlite_version is not None and sqlite_version not in _SUPPORTED_SQLITE_VERSIONS:
        raise ValueError("SQLITE_SCHEMA_ARCHIVED_VERSION_UNSUPPORTED")
    token = _ARCHIVED_RISK_SQLITE_VERSION.set(sqlite_version)
    try:
        yield
    finally:
        _ARCHIVED_RISK_SQLITE_VERSION.reset(token)


def verify_registered_owner_schema(
    db: sqlite3.Connection,
    schema_id: str,
) -> dict[str, Any]:
    """Verify a frozen owner schema on an already read-only snapshot connection.

    The V8 Paper Risk ID requires the exact RiskPolicyStore namespace and
    admits only exact registered peer namespaces or their whole-namespace
    absence inside an existing shared database. Its
    ``SHARED_NAMESPACE_ABSENT`` facts do not mean that the database file is
    absent or that an owner has been initialized.
    """
    if type(schema_id) is str and schema_id in {
        _RISK_CLOSED_NAMESPACE_SCHEMA_ID,
        _RISK_V8_NAMESPACE_SCHEMA_ID,
    }:
        v8_owner_absence = schema_id == _RISK_V8_NAMESPACE_SCHEMA_ID
        result = _risk_v8_result if v8_owner_absence else _risk_closed_result
        empty_facts = _risk_v8_empty_facts if v8_owner_absence else _risk_closed_empty_facts
        if type(db) is not sqlite3.Connection:
            return result("FAIL", "SQLITE_SCHEMA_INPUT_INVALID")
        try:
            query_only = db.execute("PRAGMA query_only").fetchone()
        except sqlite3.Error:
            return result("UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED")
        if query_only is None or query_only[0] != 1:
            return result("FAIL", "SQLITE_SCHEMA_QUERY_ONLY_REQUIRED")
        if db.in_transaction is not True:
            return result("FAIL", "SQLITE_SCHEMA_SNAPSHOT_REQUIRED")
        try:
            version_row = db.execute("SELECT sqlite_version()").fetchone()
        except sqlite3.Error:
            return result("UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED")
        if version_row is None or type(version_row[0]) is not str:
            return result("UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED")
        if version_row[0] not in _SUPPORTED_SQLITE_VERSIONS:
            return result("UNVERIFIED", "SQLITE_SCHEMA_VERSION_UNSUPPORTED",
                          empty_facts(version_row[0]))
        validation = _risk_closed_schema_check(
            db,
            version_row[0],
            v8_owner_absence=v8_owner_absence,
        )
        archived_sqlite_version = _ARCHIVED_RISK_SQLITE_VERSION.get()
        if v8_owner_absence and archived_sqlite_version is not None and validation["result"] == "PASS":
            validation["facts"]["sqlite_version"] = archived_sqlite_version
        return validation
    if type(db) is not sqlite3.Connection:
        return _result(schema_id if type(schema_id) is str else None, "FAIL", "SQLITE_SCHEMA_INPUT_INVALID")
    if type(schema_id) is not str:
        return _result(None, "FAIL", "SQLITE_SCHEMA_INPUT_INVALID")
    definition = _FROZEN_DESCRIPTORS.get(schema_id)
    if definition is None:
        return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_ID_UNSUPPORTED")
    try:
        query_only = db.execute("PRAGMA query_only").fetchone()
    except sqlite3.Error:
        return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED")
    if query_only is None or query_only[0] != 1:
        return _result(schema_id, "FAIL", "SQLITE_SCHEMA_QUERY_ONLY_REQUIRED")
    if db.in_transaction is not True:
        return _result(schema_id, "FAIL", "SQLITE_SCHEMA_SNAPSHOT_REQUIRED")
    try:
        version_row = db.execute("SELECT sqlite_version()").fetchone()
    except sqlite3.Error:
        return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED")
    if version_row is None or type(version_row[0]) is not str:
        return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED")
    sqlite_version = version_row[0]
    facts = _base_facts(schema_id, sqlite_version)
    if sqlite_version not in _SUPPORTED_SQLITE_VERSIONS:
        return _result(schema_id, "UNVERIFIED", "SQLITE_SCHEMA_VERSION_UNSUPPORTED", facts)
    return _schema_check(db, schema_id, sqlite_version, definition)
