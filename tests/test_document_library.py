from pathlib import Path

from pypdf import PdfWriter
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject
import pytest

from aq_next.persistence.document_library import DocumentLibrary, DocumentLibraryError


def _make_pdf(path: Path, *texts: str | None) -> None:
    writer = PdfWriter()
    for text in texts:
        page = writer.add_blank_page(width=200, height=200)
        if text is not None:
            page[NameObject("/Resources")] = DictionaryObject({
                NameObject("/Font"): DictionaryObject({
                    NameObject("/F1"): DictionaryObject({
                        NameObject("/Type"): NameObject("/Font"),
                        NameObject("/Subtype"): NameObject("/Type1"),
                        NameObject("/BaseFont"): NameObject("/Helvetica"),
                    }),
                }),
            })
            stream = DecodedStreamObject()
            stream.set_data(f"BT /F1 12 Tf 10 150 Td ({text}) Tj ET".encode("ascii"))
            page.replace_contents(stream)
    writer.write(path)


def test_keyword_reference_uses_original_text_lines_and_survives_reopen(tmp_path):
    path = tmp_path / "研究笔记.md"
    path.write_text("# 盘中观察\n\n海特高新 002023.SZ\n策略仅供讨论。\n", encoding="utf-8")
    db = tmp_path / "documents.sqlite3"
    doc = DocumentLibrary(db, account_id="alpha").import_file(path)

    library = DocumentLibrary(db, account_id="alpha")
    hit, = library.search("002023.sz")
    assert (hit.document_id, hit.title, hit.page) == (doc.id, path.name, None)
    assert hit.first_line <= 3 <= hit.last_line
    assert "海特高新" in hit.snippet
    assert library.search("海特高新") == [hit]
    assert library.search("' OR 1=1 --") == []


def test_pdf_returns_one_based_page_after_an_empty_page(tmp_path):
    path = tmp_path / "dates.pdf"
    _make_pdf(path, None, "second page marker", "third page")
    library = DocumentLibrary(tmp_path / "documents.sqlite3", account_id="alpha")
    doc = library.import_file(path)

    hit, = library.search("marker")
    assert (hit.document_id, hit.title, hit.page, hit.first_line, hit.last_line) == (
        doc.id, "dates.pdf", 2, None, None
    )
    assert "second page marker" in hit.snippet


def test_pdf_without_text_is_reported_without_writing_chunks(tmp_path):
    path = tmp_path / "scan.pdf"
    _make_pdf(path, None)
    library = DocumentLibrary(tmp_path / "documents.sqlite3", account_id="alpha")
    with pytest.raises(DocumentLibraryError, match="^PDF_NO_TEXT$"):
        library.import_file(path)
    assert library.search("scan") == []


def test_ownership_and_deletion(tmp_path):
    db = tmp_path / "documents.sqlite3"
    a, b = (DocumentLibrary(db, account_id=account) for account in ("alpha", "beta"))
    path = tmp_path / "info.txt"
    path.write_text("归档资料", encoding="utf-8")
    doc_a = a.import_file(path)

    assert b.search("归档") == []
    assert not b.delete(doc_a.id)
    doc_b = b.import_file(path)
    assert [hit.document_id for hit in a.search("归档")] == [doc_a.id]
    assert [hit.document_id for hit in b.search("归档")] == [doc_b.id]
    assert a.delete(doc_a.id)
    assert a.search("归档") == []
    assert b.search("归档")
    assert path.is_file()
