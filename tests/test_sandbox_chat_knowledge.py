from contextlib import closing
import sqlite3

from aq_next.persistence.document_library import verify_profile_backup_connection
from aq_next.sandbox_chat_knowledge import knowledge_command, list_knowledge


def test_notes_reopen_remember_search_forget_and_verify_backup(tmp_path):
    note = "先核对现金流，然后评估行业。"
    account = "sandbox:one"
    remember = lambda: knowledge_command(tmp_path, account, f"记住：{note}")
    assert list_knowledge(tmp_path, account) == []
    assert remember()["knowledge"] == remember()["knowledge"]
    assert knowledge_command(tmp_path, account, "在自选里添加紫金矿业") is None
    assert [row["text"] for row in knowledge_command(tmp_path, account, "查找知识：现金流")["knowledge"]] == [note]
    assert knowledge_command(tmp_path, "sandbox:two", "查看知识库")["knowledge"] == []
    with closing(sqlite3.connect(tmp_path / "research-documents.sqlite3")) as db:
        count, _ = verify_profile_backup_connection(db, check_deadline=lambda: None)
        assert count == 1
    assert knowledge_command(tmp_path, "sandbox:two", f"忘记：{note}")["summary"] == "未找到原文匹配的笔记。"
    assert knowledge_command(tmp_path, account, "查看知识库")["knowledge"]
    assert "已从" in knowledge_command(tmp_path, account, f"忘记：{note}")["summary"]
    assert list_knowledge(tmp_path, account) == []
