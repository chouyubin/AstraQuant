"""Local, account-scoped document snippets for research conversations only."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
import hashlib
from io import BytesIO
from itertools import groupby
import json
from pathlib import Path
import re
import sqlite3
from uuid import uuid4


MAX_DOCUMENT_BYTES = 8 * 1024 * 1024
_MAX_TEXT = 512 * 1024
_MAX_PAGES = 64
_MAX_STREAM = 16 * 1024 * 1024
_MAX_CHUNKS = 2048
_CHUNK = 900
_OVERLAP = 160
_MAX_DOCS = 128
_NOTE_TITLE = "沙盒研究笔记.md"
_SCHEMA = """
    CREATE TABLE IF NOT EXISTS documents (
        account_id TEXT NOT NULL,
        id TEXT NOT NULL,
        title TEXT NOT NULL,
        PRIMARY KEY (account_id, id)
    );
    CREATE TABLE IF NOT EXISTS document_chunks (
        account_id TEXT NOT NULL,
        document_id TEXT NOT NULL,
        page INTEGER,
        first_line INTEGER,
        last_line INTEGER,
        body TEXT NOT NULL,
        searchable TEXT NOT NULL,
        FOREIGN KEY (account_id, document_id)
            REFERENCES documents(account_id, id) ON DELETE CASCADE
    );
    CREATE INDEX IF NOT EXISTS document_chunks_owner
        ON document_chunks (account_id, document_id);
"""


class DocumentLibraryError(ValueError):
    """A stable import error code suitable for translating in the application."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def document_suffix(name: str) -> str:
    """Validate a display-only file name; never interpret it as a local path."""
    if (type(name) is not str or not 1 <= len(name) <= 255 or name != name.strip()
            or any(char in '<>:"/\\|?*' or ord(char) < 32 or ord(char) == 127 for char in name)):
        raise DocumentLibraryError("DOCUMENT_FILENAME_INVALID")
    suffix = Path(name).suffix.lower()
    if suffix not in {".txt", ".md", ".pdf"}:
        raise DocumentLibraryError("DOCUMENT_TYPE_UNSUPPORTED")
    return suffix


@dataclass(frozen=True)
class Document:
    id: str
    title: str


@dataclass(frozen=True)
class DocumentReference:
    document_id: str
    title: str
    page: int | None
    first_line: int | None
    last_line: int | None
    snippet: str


def _pdf_pages(raw: bytes):
    from pypdf import PdfReader, apply_configuration
    from pypdf.errors import LimitReachedError, PdfReadError

    try:
        with apply_configuration(
            maximum_declared_stream_length=_MAX_STREAM,
            array_based_stream_maximum_output_length=_MAX_STREAM,
            lzw_maximum_output_length=_MAX_STREAM,
            zlib_maximum_output_length=_MAX_STREAM,
            run_length_maximum_output_length=_MAX_STREAM,
            image_maximum_buffer_size=_MAX_STREAM,
            jbig2_maximum_output_length=_MAX_STREAM,
            brotli_maximum_output_length=_MAX_STREAM,
        ):
            reader = PdfReader(BytesIO(raw), strict=True)
            if reader.is_encrypted:
                raise DocumentLibraryError("PDF_ENCRYPTED")
            if len(reader.pages) > _MAX_PAGES:
                raise DocumentLibraryError("PDF_PAGE_LIMIT")
            stream_size = text_size = 0
            for page_number, page in enumerate(reader.pages, 1):
                contents = page.get_contents()
                stream_size += len(contents.get_data()) if contents is not None else 0
                if stream_size > _MAX_STREAM:
                    raise DocumentLibraryError("PDF_STREAM_LIMIT")
                text = page.extract_text()
                text_size += len(text)
                if text_size > _MAX_TEXT:
                    raise DocumentLibraryError("DOCUMENT_TEXT_LIMIT")
                yield page_number, text
    except LimitReachedError as exc:
        raise DocumentLibraryError("PDF_STREAM_LIMIT") from exc
    except (PdfReadError, RecursionError) as exc:
        raise DocumentLibraryError("INVALID_PDF") from exc


def _windows(text: str):
    for start in range(0, len(text), _CHUNK - _OVERLAP):
        window = text[start : start + _CHUNK]
        if window.strip():
            yield window
        if start + _CHUNK >= len(text):
            break


def _line_blocks(text: str):
    # Keep original physical line numbers and preserve nearby text when possible.
    first = 1
    lines: list[str] = []
    size = 0
    for number, line in enumerate(text.splitlines(), 1):
        if lines and size + len(line) + 1 > _CHUNK:
            yield first, number - 1, "\n".join(lines)
            lines, size = [], 0
        if not lines:
            first = number
        lines.append(line)
        size += len(line) + 1
    if lines:
        yield first, first + len(lines) - 1, "\n".join(lines)


def _read_chunks(suffix: str, raw: bytes):
    if not raw:
        raise DocumentLibraryError("DOCUMENT_NO_TEXT")
    if len(raw) > MAX_DOCUMENT_BYTES:
        raise DocumentLibraryError("DOCUMENT_SIZE_LIMIT")
    if suffix == ".pdf":
        for page, text in _pdf_pages(raw):
            for chunk in _windows(text):
                yield page, None, None, chunk
        return
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise DocumentLibraryError("DOCUMENT_UTF8_REQUIRED") from exc
    if len(text) > _MAX_TEXT:
        raise DocumentLibraryError("DOCUMENT_TEXT_LIMIT")
    for first, last, block in _line_blocks(text):
        for chunk in _windows(block):
            yield None, first, last, chunk


_CJK = re.compile(r"[㐀-鿿]+|(?:(?![㐀-鿿])[^\W_])+", re.UNICODE)
_CJK_CHAR = re.compile(r"[㐀-鿿]")


def _search_terms(value):
    """Use CJK bigrams and ordinary words without exposing SQLite query syntax."""
    for match in _CJK.finditer(value.casefold()):
        term = match.group()
        if _CJK_CHAR.match(term):
            if len(term) == 1:
                yield term
            else:
                for index in range(len(term) - 1):
                    yield term[index:index + 2]
                    yield term[index]
                yield term[-1]
        else:
            yield term


class DocumentLibrary:
    """Backend supplies the authenticated Paper account and a dedicated database."""

    def __init__(self, database: Path, *, account_id: str, read_only: bool = False) -> None:
        if not account_id or not account_id.strip():
            raise ValueError("authenticated account required")
        self._database = Path(database)
        self._account_id = account_id
        self._read_only = read_only
        if not read_only:
            with closing(self._connect()) as db, db:
                db.executescript(_SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        if self._read_only:
            # A completed restore contains a closed backup image, with no journal to replay.
            uri = self._database.absolute().as_uri() + "?mode=ro&immutable=1"
            return sqlite3.connect(uri, uri=True)
        db = sqlite3.connect(self._database)
        db.execute("PRAGMA foreign_keys = ON")
        return db

    def import_file(self, path: Path) -> Document:
        """Index local text; do not store the original file or its absolute path."""
        path = Path(path)
        document_suffix(path.name)
        with path.open("rb") as fp:
            return self.import_bytes(path.name, fp.read(MAX_DOCUMENT_BYTES + 1))

    def import_bytes(self, name: str, raw: bytes) -> Document:
        """Index a user-selected upload in memory, never write an original or temp file."""
        suffix = document_suffix(name)
        chunks = []
        for page, first, last, body in _read_chunks(suffix, raw):
            chunks.append((page, first, last, body, body.casefold()))
            if len(chunks) > _MAX_CHUNKS:
                raise DocumentLibraryError("DOCUMENT_CHUNK_LIMIT")
        if not chunks:
            raise DocumentLibraryError("PDF_NO_TEXT" if suffix == ".pdf" else "DOCUMENT_NO_TEXT")

        doc = Document(uuid4().hex, name)
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            count = db.execute("SELECT count(*) FROM documents WHERE account_id = ?", (self._account_id,))
            if count.fetchone()[0] >= _MAX_DOCS:
                raise DocumentLibraryError("DOCUMENT_LIBRARY_FULL")
            db.execute("INSERT INTO documents VALUES (?, ?, ?)", (self._account_id, doc.id, doc.title))
            db.executemany(
                "INSERT INTO document_chunks VALUES (?, ?, ?, ?, ?, ?, ?)",
                ((self._account_id, doc.id, *chunk) for chunk in chunks),
            )
        return doc

    def search(
        self, query: str, *, limit: int = 5, document_ids: tuple[str, ...] | None = None,
    ) -> list[DocumentReference]:
        """Search a case-insensitive literal keyword (ASCII or Chinese, no query grammar)."""
        keyword = query.strip().casefold()
        if not 0 < len(keyword) <= 160 or limit < 1 or document_ids == ():
            return []
        selected = "" if document_ids is None else " AND d.id IN (" + ",".join("?" for _ in document_ids) + ")"
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT d.id, d.title, c.page, c.first_line, c.last_line, c.body "
                "FROM document_chunks c JOIN documents d ON d.account_id = c.account_id AND d.id = c.document_id "
                "WHERE c.account_id = ? AND instr(c.searchable, ?) > 0" + selected +
                " ORDER BY d.rowid DESC, c.rowid LIMIT ?",
                (self._account_id, keyword, *(document_ids or ()), min(limit, 20)),
            ).fetchall()
        return [DocumentReference(*row) for row in rows]

    def search_relevant(self, query: str, *, symbol: str | None = None,
                        limit: int = 5, notes_only: bool = False) -> list[DocumentReference]:
        """Rank account-scoped snippets with a transient FTS5 index."""
        query = query.strip()
        if not 0 < len(query) <= 160 or limit < 1:
            return []
        tokens = tuple(dict.fromkeys(_search_terms(query)))
        words = tuple(term for term in tokens if len(term) > 1 or not _CJK_CHAR.fullmatch(term))
        terms = (words or tokens)[:32]
        if not terms:
            return self.search(query, limit=limit)
        match = " OR ".join(f'"{term}"' for term in terms)
        variants = ()
        if symbol:
            code, exchange = symbol.casefold().split(".", 1)
            variants = (code, exchange + code, symbol.casefold())
        with closing(self._connect()) as db:
            db.execute("PRAGMA temp_store=MEMORY")
            db.create_function("research_terms", 1, lambda value: " ".join(_search_terms(value)))
            try:
                db.execute("CREATE VIRTUAL TABLE temp.research_chunks USING fts5(words, heading)")
            except sqlite3.OperationalError as exc:
                if "no such module: fts5" not in str(exc):
                    raise
                return self.search(query, limit=limit) if not variants else self.search(symbol, limit=limit)
            db.execute(
                "INSERT INTO research_chunks(rowid, words, heading) "
                "SELECT c.rowid, research_terms(c.searchable), research_terms(d.title) "
                "FROM document_chunks c JOIN documents d ON d.account_id=c.account_id AND d.id=c.document_id "
                "WHERE c.account_id=?" + (" AND d.title=?" if notes_only else ""),
                (self._account_id, _NOTE_TITLE) if notes_only else (self._account_id,),
            )
            symbol_filter = (
                " AND EXISTS (SELECT 1 FROM document_chunks related "
                "WHERE related.account_id=d.account_id AND related.document_id=d.id "
                "AND (instr(related.searchable, ?) OR instr(related.searchable, ?) "
                "OR instr(related.searchable, ?) OR instr(lower(d.title), ?)))"
            ) if variants else ""
            rows = db.execute(
                "SELECT d.id,d.title,c.page,c.first_line,c.last_line,c.body "
                "FROM research_chunks f JOIN document_chunks c ON c.rowid=f.rowid "
                "JOIN documents d ON d.account_id=c.account_id AND d.id=c.document_id "
                "WHERE research_chunks MATCH ? AND c.account_id=?" + symbol_filter +
                " ORDER BY bm25(research_chunks, 1, 2),d.rowid DESC,c.rowid LIMIT ?",
                (match, self._account_id, *variants, *(variants[:1]), min(limit, 20)),
            ).fetchall()
        return [DocumentReference(*row) for row in rows]

    def save_note(self, text: str) -> str:
        """Index an explicit chat note once, including after a retried send."""
        note_id = self.note_id(text)
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM documents WHERE account_id=? AND id=?",
                          (self._account_id, note_id)).fetchone():
                return note_id
            if db.execute("SELECT count(*) FROM documents WHERE account_id=?", (self._account_id,)).fetchone()[0] >= _MAX_DOCS:
                raise DocumentLibraryError("DOCUMENT_LIBRARY_FULL")
            db.execute("INSERT INTO documents VALUES (?,?,?)", (self._account_id, note_id, _NOTE_TITLE))
            line = 1
            for start in range(0, len(text), _CHUNK):
                block = text[start:start + _CHUNK]
                last = line + block.count("\n")
                db.execute("INSERT INTO document_chunks VALUES (?,?,?,?,?,?,?)",
                           (self._account_id, note_id, None, line, last, block, block.casefold()))
                line = last
        return note_id

    @staticmethod
    def note_id(text: str) -> str:
        return hashlib.sha256(("sandbox-note\0" + text).encode()).hexdigest()[:32]

    def notes(self, query: str, limit: int) -> list[dict]:
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT d.id,c.body FROM documents d JOIN document_chunks c "
                "ON c.account_id=d.account_id AND c.document_id=d.id "
                "WHERE d.account_id=? AND d.title=? ORDER BY d.rowid DESC,c.rowid",
                (self._account_id, _NOTE_TITLE),
            )
            result = []
            for note_id, blocks in groupby(rows, key=lambda row: row[0]):
                text = "".join(block for _, block in blocks)
                if query.casefold() in text.casefold():
                    result.append({"id": note_id, "title": text.splitlines()[0][:50], "text": text})
                    if len(result) >= limit:
                        break
        return result

    def delete(self, document_id: str) -> bool:
        """Remove this account's indexed copy and snippets, not the user's original file."""
        with closing(self._connect()) as db, db:
            deleted = db.execute(
                "DELETE FROM documents WHERE account_id = ? AND id = ?", (self._account_id, document_id)
            )
            return deleted.rowcount == 1


def verify_profile_backup_connection(
    db: sqlite3.Connection, *, check_deadline: Callable[[], None],
) -> tuple[int, str]:
    """Read the captured index and verify it without initializing or repairing it."""
    db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, MAX_DOCUMENT_BYTES)
    expected = {
        " ".join(statement.split()).replace(" IF NOT EXISTS ", " ", 1)
        for statement in _SCHEMA.split(";") if statement.strip()
    }
    # Bound the number of schema objects read and include every explicit object.
    observed = db.execute(
        "SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL LIMIT ?", (len(expected) + 1,),
    ).fetchall()
    if len(observed) != len(expected) or {" ".join(sql.split()) for (sql,) in observed} != expected:
        raise DocumentLibraryError("PROFILE_BACKUP_RESEARCH_DOCUMENT_SCHEMA_INVALID")
    if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise DocumentLibraryError("PROFILE_BACKUP_RESEARCH_DOCUMENT_REFERENCE_INVALID")

    document_count = 0
    identity = hashlib.sha256()
    rows = db.execute(
        "SELECT d.account_id,d.id,d.title,c.page,c.first_line,c.last_line,c.body,c.searchable "
        "FROM documents d LEFT JOIN document_chunks c "
        "ON c.account_id=d.account_id AND c.document_id=d.id ORDER BY d.account_id,d.id"
    )
    for (account, document_id, title), chunks in groupby(rows, key=lambda row: row[:3]):
        check_deadline()
        if (type(account) is not str or not account.strip()
                or type(document_id) is not str or re.fullmatch(r"[0-9a-f]{32}", document_id) is None):
            raise DocumentLibraryError("PROFILE_BACKUP_RESEARCH_DOCUMENT_RECORD_INVALID")
        suffix = document_suffix(title)
        for count, (_, _, _, page, first, last, body, searchable) in enumerate(chunks, 1):
            check_deadline()
            if suffix == ".pdf":
                locator_ok = type(page) is int and 1 <= page <= _MAX_PAGES and first is None and last is None
            else:
                locator_ok = (
                    page is None and type(first) is int and type(last) is int
                    and 1 <= first <= last <= _MAX_TEXT
                )
            if (count > _MAX_CHUNKS or not locator_ok or type(body) is not str
                    or not 1 <= len(body) <= _CHUNK or not body.strip() or body.casefold() != searchable):
                raise DocumentLibraryError("PROFILE_BACKUP_RESEARCH_DOCUMENT_RECORD_INVALID")
        document_count += 1
        identity.update(json.dumps((account, document_id, title), ensure_ascii=False).encode("utf-8") + b"\n")
    return document_count, identity.hexdigest()
