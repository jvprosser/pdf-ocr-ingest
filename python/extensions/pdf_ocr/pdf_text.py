"""PDF text-layer and OCR helpers shared by the NiFi processors."""

import io
import json

from pypdf import PdfReader
from pypdf.errors import PdfReadError


class PdfTextError(Exception):
    """The PDF could not be read or a processor property is invalid."""


def character_count(text):
    """Count characters that are not whitespace."""
    return sum(1 for char in text or "" if not char.isspace())


def extract_text_layer(pdf_bytes):
    """Return extracted text and the page count from the PDF text layer."""
    if not pdf_bytes:
        raise PdfTextError("FlowFile is empty")

    try:
        reader = PdfReader(io.BytesIO(pdf_bytes))
    except PdfReadError as exc:
        raise PdfTextError("PDF could not be read: " + str(exc)) from exc

    if reader.is_encrypted and reader.decrypt("") == 0:
        raise PdfTextError("PDF is encrypted and no password was provided")

    pages = []
    for page in reader.pages:
        pages.append(page.extract_text() or "")
    return "\n\n".join(pages).strip(), len(reader.pages)


def needs_ocr(text, minimum_characters):
    """True when the text layer is shorter than the configured minimum."""
    if minimum_characters < 0:
        raise PdfTextError("Minimum Text Characters must be at least 0")
    return character_count(text) < minimum_characters


def parse_int(raw, name, default, minimum, maximum=None):
    """Parse a processor property, falling back to default when it is blank."""
    if raw is None or str(raw).strip() == "":
        value = default
    else:
        try:
            value = int(str(raw).strip())
        except ValueError as exc:
            raise PdfTextError(name + " must be an integer") from exc

    if value < minimum or (maximum is not None and value > maximum):
        limit = "at least " + str(minimum)
        if maximum is not None:
            limit += " and at most " + str(maximum)
        raise PdfTextError(name + " must be " + limit)
    return value


def ocr_pdf(pdf_bytes, language, dpi, tesseract_command):
    """Render each page and return Tesseract text plus the page count."""
    if not pdf_bytes:
        raise PdfTextError("FlowFile is empty")

    language = (language or "").strip()
    if not language:
        raise PdfTextError("OCR Language is required")
    command = (tesseract_command or "").strip() or "tesseract"

    try:
        import pypdfium2 as pdfium
        import pytesseract
    except ImportError as exc:
        raise PdfTextError(
            "OCR dependencies are not installed. NiFi installs python/extensions/pdf_ocr/requirements.txt "
            "the first time these processors run."
        ) from exc

    pytesseract.pytesseract.tesseract_cmd = command
    pdf = pdfium.PdfDocument(pdf_bytes)
    chunks = []
    try:
        page_count = len(pdf)
        scale = dpi / 72.0
        for index in range(page_count):
            page = pdf[index]
            bitmap = page.render(scale=scale)
            try:
                image = bitmap.to_pil()
                chunks.append(pytesseract.image_to_string(image, lang=language) or "")
            finally:
                bitmap.close()
                page.close()
    finally:
        pdf.close()

    return "\n\n".join(chunks).strip(), page_count


def json_filename(filename):
    """Replace the source extension with .json."""
    name = filename or "document.pdf"
    stem = name.rsplit(".", 1)[0] if "." in name else name
    return stem + ".json"


def build_ingest_document(text, attributes):
    """Build the JSON document and the output filename."""
    method = str((attributes or {}).get("pdf.extraction.method") or "").strip()
    if not method:
        raise PdfTextError("pdf.extraction.method attribute is missing")

    filename = (attributes or {}).get("filename") or "document.pdf"
    page_count = _optional_int((attributes or {}).get("pdf.page.count"))
    document = {
        "filename": filename,
        "absolute_path": (attributes or {}).get("absolute.path"),
        "extraction_method": method,
        "page_count": page_count,
        "character_count": character_count(text),
        "text": text or "",
    }
    body = json.dumps(document, ensure_ascii=False, indent=2)
    return body, json_filename(filename)


def flowfile_bytes(raw):
    """Normalize NiFi FlowFile contents to bytes."""
    if raw is None:
        return b""
    if isinstance(raw, bytes):
        return raw
    if isinstance(raw, bytearray):
        return bytes(raw)
    return bytes(bytearray(raw))


def _optional_int(raw):
    if raw is None or str(raw).strip() == "":
        return None
    try:
        return int(str(raw).strip())
    except ValueError:
        return None
