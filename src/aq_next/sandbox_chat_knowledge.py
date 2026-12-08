"""Explicit long-term research notes in the account's existing document index."""

from pathlib import Path
import re

from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.persistence.document_library import DocumentLibrary
from aq_next.persistence.path_guard import assert_sqlite_owned_paths


def _library(root, account_id, *, create=False):
    path = Path(root) / "research-documents.sqlite3"
    if assert_sqlite_owned_paths(path, allow_missing=True) is None and not create:
        return None
    return DocumentLibrary(path, account_id=account_id)


def list_knowledge(profile_root, account_id, limit=8, query=""):
    library = _library(profile_root, account_id)
    return library.notes(query, limit) if library else []


def knowledge_command(profile_root, account_id, message):
    question = message.strip()
    save = re.fullmatch(r"(?:请|帮我)?(?:记住[：:,，]\s*|(?:保存到|记入|加入)(?:长期)?知识库[：:,，\s]+)(.+)", question, re.S)
    if save:
        text = save[1].strip()
        if not 1 <= len(text) <= 4000 or contains_sensitive_home_text(text):
            return {"kind": "STATUS", "summary": "请提供 1 至 4,000 字的研究笔记，并移除其中的凭据。"}
        note_id = _library(profile_root, account_id, create=True).save_note(text)
        return {"kind": "STATUS", "summary": "已存入当前账户的长期知识库，新对话也可以读取。",
                "knowledge": [{"id": note_id, "title": text.splitlines()[0][:50], "text": text}]}
    forget = re.fullmatch(r"(?:请)?(?:忘记|删除笔记)[：:,，]\s*(.+)", question, re.S)
    if forget:
        library = _library(profile_root, account_id)
        removed = library and library.delete(DocumentLibrary.note_id(forget[1].strip()))
        return {"kind": "STATUS", "summary": "已从账户知识库移除这条笔记。" if removed else "未找到原文匹配的笔记。"}
    read = re.fullmatch(r"(?:请|帮我)?(?:查看|读取|打开|搜索|查询|查找)(?:我的|账户)?(?:长期)?知识(?:库|笔记)?(?:[：:,，\s]+(.+?))?[。！？?]?", question, re.S)
    if not read:
        return None
    result = list_knowledge(profile_root, account_id, query=(read[1] or "").strip())
    summary = "\n".join(f"• {note['text']}" for note in result)
    return {"kind": "STATUS", "summary": summary or "当前账户没有匹配的研究笔记。", "knowledge": result}
