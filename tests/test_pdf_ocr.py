import ast
import io
import json
import shutil
from pathlib import Path

import pytest
from reportlab.pdfgen import canvas

from pdf_text import (
    PdfTextError,
    build_ingest_document,
    character_count,
    extract_text_layer,
    json_filename,
    needs_ocr,
    ocr_pdf,
    parse_int,
)

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "python" / "extensions" / "pdf_ocr"
FLOW = ROOT / "flow" / "pdf-ocr-ingest.json"
PROCESSORS = ("DetectPdfText.py", "OcrPdf.py", "PackageIngestDocument.py")
PYTHON_BUNDLE = {
    "group": "org.apache.nifi",
    "artifact": "python-extensions",
    "version": "1.0.0",
}
IMPLICIT_RELATIONSHIPS = {"success", "failure", "original"}


def _text_pdf(text):
    buffer = io.BytesIO()
    pdf = canvas.Canvas(buffer)
    pdf.drawString(72, 720, text)
    pdf.save()
    return buffer.getvalue()


def _blank_pdf():
    buffer = io.BytesIO()
    pdf = canvas.Canvas(buffer)
    pdf.showPage()
    pdf.save()
    return buffer.getvalue()


def test_text_layer_is_kept_when_it_is_long_enough():
    pdf_bytes = _text_pdf("Hello from the text layer")
    text, pages = extract_text_layer(pdf_bytes)

    assert pages == 1
    assert "Hello from the text layer" in text
    assert needs_ocr(text, 20) is False


def test_blank_pdf_needs_ocr():
    text, pages = extract_text_layer(_blank_pdf())

    assert pages == 1
    assert text == ""
    assert needs_ocr(text, 20) is True


def test_corrupt_pdf_is_rejected():
    with pytest.raises(PdfTextError):
        extract_text_layer(b"this is not a pdf")


def test_parse_int_rejects_out_of_range_dpi():
    with pytest.raises(PdfTextError):
        parse_int("10", "Render DPI", default=200, minimum=72, maximum=600)


def test_ingest_document_uses_json_filename_and_method():
    body, output_name = build_ingest_document(
        "Hello from the text layer",
        {
            "filename": "claim.pdf",
            "absolute.path": "/tmp/pdf-ocr/incoming/claim.pdf",
            "pdf.extraction.method": "text-layer",
            "pdf.page.count": "1",
        },
    )
    document = json.loads(body)

    assert output_name == "claim.json"
    assert json_filename("claim.pdf") == "claim.json"
    assert document["extraction_method"] == "text-layer"
    assert document["page_count"] == 1
    assert document["character_count"] == character_count("Hello from the text layer")
    assert document["absolute_path"] == "/tmp/pdf-ocr/incoming/claim.pdf"


def test_ingest_document_requires_extraction_method():
    with pytest.raises(PdfTextError):
        build_ingest_document("hello", {"filename": "claim.pdf"})


def test_ocr_reads_an_image_only_pdf():
    if shutil.which("tesseract") is None:
        pytest.skip("tesseract is not installed")

    font_path = _font_path()
    if font_path is None:
        pytest.skip("no TrueType font available for the OCR fixture")

    from PIL import Image, ImageDraw, ImageFont

    image = Image.new("RGB", (1400, 360), "white")
    draw = ImageDraw.Draw(image)
    draw.text((40, 120), "HELLO OCR", fill="black", font=ImageFont.truetype(str(font_path), 96))
    buffer = io.BytesIO()
    image.save(buffer, format="PDF")

    text, pages = ocr_pdf(buffer.getvalue(), "eng", 200, "tesseract")

    assert pages == 1
    assert "HELLO" in text.upper()


def test_processors_are_nifi2_python_processors():
    for filename in PROCESSORS:
        module = ast.parse((PACKAGE / filename).read_text())
        processor = _processor_class(module)
        details = _class_named(processor, "ProcessorDetails")
        java = _class_named(processor, "Java")

        assert processor.name == filename[:-3]
        assert _assigned(details, "version") == "1.0.0"
        assert "org.apache.nifi.python.processor.FlowFileTransform" in _assigned(java, "implements")
        assert isinstance(_assigned(details, "description"), str)
        assert _assigned(details, "description")


def test_flow_definition_wires_the_python_processors():
    flow = json.loads(FLOW.read_text())
    group = flow["flowContents"]
    processors = {item["name"]: item for item in group["processors"]}
    by_id = {}
    for item in group["processors"]:
        by_id[item["identifier"]] = item
    for item in group["funnels"]:
        by_id[item["identifier"]] = item

    assert group["name"] == "PDF OCR Ingest"
    assert group["parameterContextName"] == "pdf-ocr-ingest"
    assert set(processors) == {
        "List PDF",
        "Fetch PDF",
        "Detect PDF Text",
        "OCR PDF",
        "Package Ingest Document",
        "Put JSON",
        "Put Failure",
        "Log Failure",
    }

    python_processors = {
        "Detect PDF Text": "DetectPdfText",
        "OCR PDF": "OcrPdf",
        "Package Ingest Document": "PackageIngestDocument",
    }
    for name, class_name in python_processors.items():
        processor = processors[name]
        assert processor["type"] == class_name
        assert processor["bundle"] == PYTHON_BUNDLE
        declared = _property_names(PACKAGE / (class_name + ".py"))
        assert set(processor["properties"]) <= declared
        _assert_relationships(processor, group, class_name)

    parameters = {
        item["name"]
        for item in flow["parameterContexts"]["pdf-ocr-ingest"]["parameters"]
    }
    for processor in processors.values():
        for value in processor["properties"].values():
            if isinstance(value, str) and value.startswith("#{") and value.endswith("}"):
                assert value[2:-1] in parameters

    for connection in group["connections"]:
        assert connection["source"]["id"] in by_id
        assert connection["destination"]["id"] in by_id
        source = by_id[connection["source"]["id"]]
        selected = set(connection["selectedRelationships"])
        assert selected.isdisjoint(set(source.get("autoTerminatedRelationships", [])))
        if source.get("componentType") == "FUNNEL":
            assert connection["selectedRelationships"] == [""]


def _processor_class(module):
    for node in module.body:
        if isinstance(node, ast.ClassDef) and _class_named(node, "Java") is not None:
            return node
    raise AssertionError("processor class not found")


def _class_named(class_node, name):
    for node in class_node.body:
        if isinstance(node, ast.ClassDef) and node.name == name:
            return node
    return None


def _assigned(class_node, name):
    for node in class_node.body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target, ast.Name) and target.id == name:
                return ast.literal_eval(node.value)
    raise AssertionError(name + " was not assigned")


def _property_names(path):
    module = ast.parse(path.read_text())
    names = set()
    for node in ast.walk(module):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not isinstance(func, ast.Name) or func.id != "PropertyDescriptor":
            continue
        for keyword in node.keywords:
            if keyword.arg == "name":
                names.add(ast.literal_eval(keyword.value))
    return names


def _declared_relationships(class_name):
    module = ast.parse((PACKAGE / (class_name + ".py")).read_text())
    processor = _processor_class(module)
    for node in processor.body:
        if isinstance(node, ast.FunctionDef) and node.name == "getRelationships":
            names = set()
            for child in ast.walk(node):
                if not isinstance(child, ast.Call):
                    continue
                func = child.func
                if isinstance(func, ast.Name) and func.id == "Relationship":
                    for keyword in child.keywords:
                        if keyword.arg == "name":
                            names.add(ast.literal_eval(keyword.value))
            return names | {"failure", "original"}
    return set(IMPLICIT_RELATIONSHIPS)


def _assert_relationships(processor, group, class_name):
    declared = _declared_relationships(class_name)
    used = set(processor["autoTerminatedRelationships"])
    for connection in group["connections"]:
        if connection["source"]["id"] == processor["identifier"]:
            used.update(connection["selectedRelationships"])
    assert used <= declared
    assert "failure" in used
    assert "original" in processor["autoTerminatedRelationships"]


def _font_path():
    candidates = [
        "/System/Library/Fonts/Supplemental/Arial.ttf",
        "/Library/Fonts/Arial.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    ]
    for candidate in candidates:
        path = Path(candidate)
        if path.is_file():
            return path
    return None
