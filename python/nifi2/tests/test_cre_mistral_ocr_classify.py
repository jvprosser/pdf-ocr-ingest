import hashlib
import json
import sys
import types
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

PROCESSORS = Path(__file__).resolve().parents[1] / "processors"
sys.path.insert(0, str(PROCESSORS))


def _install_nifi_stubs():
    if "nifiapi.flowfiletransform" in sys.modules:
        return

    flow = types.ModuleType("nifiapi.flowfiletransform")

    class FlowFileTransform:
        def __init__(self, **kwargs):
            pass

    class FlowFileTransformResult:
        def __init__(self, relationship, contents=None, attributes=None):
            self.relationship = relationship
            self.contents = contents
            self.attributes = attributes or {}

    flow.FlowFileTransform = FlowFileTransform
    flow.FlowFileTransformResult = FlowFileTransformResult

    props = types.ModuleType("nifiapi.properties")

    class PropertyDescriptor:
        def __init__(self, name, description="", required=False, sensitive=False, default_value=None, **kwargs):
            self.name = name
            self.description = description
            self.required = required
            self.sensitive = sensitive
            self.default_value = default_value

    class StandardValidators:
        NON_EMPTY_VALIDATOR = object()
        POSITIVE_INTEGER_VALIDATOR = object()
        NON_NEGATIVE_INTEGER_VALIDATOR = object()

    props.PropertyDescriptor = PropertyDescriptor
    props.StandardValidators = StandardValidators
    sys.modules["nifiapi"] = types.ModuleType("nifiapi")
    sys.modules["nifiapi.flowfiletransform"] = flow
    sys.modules["nifiapi.properties"] = props


_install_nifi_stubs()

import CREMistralOCRClassify as processor_module  # noqa: E402

Processor = processor_module.CREMistralOCRClassify
CREDocumentClassification = processor_module.CREDocumentClassification


class HttpError(Exception):
    def __init__(self, status_code):
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code


class FakeFlowFile:
    def __init__(self, data, attributes=None):
        self._data = data
        self._attributes = attributes or {}

    def getContentsAsBytes(self):
        return self._data

    def getAttribute(self, name):
        return self._attributes.get(name)

    def getAttributes(self):
        return dict(self._attributes)


class PropertyValue:
    def __init__(self, value):
        self._value = value

    def getValue(self):
        return self._value


class FakeContext:
    def __init__(self, overrides=None):
        self.overrides = overrides or {}

    def getProperty(self, descriptor):
        if descriptor.name in self.overrides:
            value = self.overrides[descriptor.name]
        elif descriptor.name == "Mistral API Key":
            value = "test-key"
        else:
            value = descriptor.default_value
        return PropertyValue(value)


class FakePage:
    def __init__(self, text, images=None):
        self._text = text
        self._images = images or []

    def extract_text(self):
        return self._text

    def get(self, key, default=None):
        if key == "/Resources" and self._images:
            xobjects = {
                f"/Im{index}": {"/Subtype": "/Image", "/Width": width, "/Height": height}
                for index, (width, height) in enumerate(self._images)
            }
            return {"/XObject": xobjects}
        return default


class FakeReader:
    def __init__(self, pages, fields=None, encrypted=False, title=None):
        self.pages = pages
        self.is_encrypted = encrypted
        self.metadata = SimpleNamespace(title=title) if title else None
        self._fields = fields

    def get_fields(self):
        return self._fields


def _processor(client=None):
    proc = Processor()
    proc.logger = MagicMock()
    if client is not None:
        proc._client = client
        proc._api_key = "test-key"
        proc._server_url = "https://api.mistral.ai"
    return proc


def _classification(**overrides):
    payload = {
        "doc_type": "document",
        "doc_category": "other",
        "form_name": None,
        "summary": "A commercial lease.",
        "fields": [],
    }
    payload.update(overrides)
    return CREDocumentClassification.model_validate(payload)


def _chat_response(classification):
    message = SimpleNamespace(content=classification.model_dump_json())
    return SimpleNamespace(choices=[SimpleNamespace(message=message)])


def _ocr_response(classification, page_count):
    pages = [SimpleNamespace(markdown=f"# page {index}", index=index) for index in range(page_count)]
    return SimpleNamespace(pages=pages, document_annotation=classification.model_dump_json())


def _run(proc, data, attributes=None, overrides=None, reader=None):
    context = FakeContext(overrides)
    flowfile = FakeFlowFile(data, attributes)
    if reader is None:
        return proc.transform(context, flowfile)
    with patch.object(processor_module, "PdfReader", return_value=reader):
        return proc.transform(context, flowfile)


def _body(result):
    return json.loads(result.contents)


def test_property_defaults_and_sensitive_api_key():
    assert Processor.MISTRAL_API_KEY.sensitive is True
    assert Processor.MISTRAL_API_KEY.required is True
    assert Processor.MISTRAL_SERVER_URL.default_value == "https://api.mistral.ai"
    assert Processor.MAX_FILE_SIZE_MB.default_value == "50"
    assert "Document URL" not in [item.name for item in Processor().descriptors]


def test_s3_paths_and_stable_doc_id_ignore_flowfile_uuid():
    pdf_bytes = b"%PDF-1.4 same-bytes"
    expected = hashlib.sha256(pdf_bytes).hexdigest()
    reader = FakeReader(
        pages=[FakePage("short")],
        fields={"/NamedInsured": {"/TU": "Named Insured", "/V": "Harbor Plaza LLC"}},
    )
    client = MagicMock()
    proc = _processor(client)
    cases = [
        ("cre-intake/SUB-001/file.pdf", "SUB-001", "file.pdf"),
        ("SUB-001/file.pdf", "SUB-001", "file.pdf"),
        ("file.pdf", "UNASSIGNED", "file.pdf"),
    ]
    seen = []
    for index, (key, submission_id, filename) in enumerate(cases):
        result = _run(
            proc,
            pdf_bytes,
            {"s3.key": key, "uuid": f"uuid-{index}"},
            reader=reader,
        )
        body = _body(result)
        assert result.relationship == "success"
        assert body["document"]["submission_id"] == submission_id
        assert body["document"]["filename"] == filename
        assert body["document"]["doc_id"] == expected
        assert body["document"]["doc_id"] != f"uuid-{index}"
        seen.append(body["document"]["doc_id"])
    assert seen[0] == seen[1] == seen[2]
    assert client.ocr.process.call_count == 0
    assert client.chat.complete.call_count == 0


def test_explicit_submission_and_doc_id_attributes_win():
    reader = FakeReader(
        pages=[FakePage("short")],
        fields={"/NamedInsured": {"/T": "Named Insured", "/V": "Harbor"}},
    )
    result = _run(
        _processor(MagicMock()),
        b"%PDF-1.4 explicit",
        {
            "s3.key": "cre-intake/SUB-001/file.pdf",
            "submission_id": " SUB-OVERRIDE ",
            "document_id": " explicit-doc ",
            "uuid": "flowfile-uuid",
        },
        reader=reader,
    )
    body = _body(result)
    assert body["document"]["submission_id"] == "SUB-OVERRIDE"
    assert body["document"]["doc_id"] == "explicit-doc"


def test_tier1_acroform_with_600px_logo_and_underscore_filename():
    reader = FakeReader(
        pages=[
            FakePage("ACORD application", images=[(600, 600)]),
            FakePage("Sign"),
        ],
        fields={"/NamedInsured": {"/TU": "Named Insured", "/V": "/Yes"}},
    )
    client = MagicMock()
    result = _run(
        _processor(client),
        b"%PDF-1.4 acord",
        {"s3.key": "SUB-2026-8841/ACORD_125_Signed.pdf"},
        reader=reader,
    )
    body = _body(result)
    document = body["document"]
    assert result.relationship == "success"
    assert document["doc_category"] == "acord_125"
    assert document["form_name"] == "ACORD 125"
    assert document["extraction_method"] == "pypdf_acroform"
    assert document["summary"] == (
        "Interactive ACORD 125 AcroForm (ACORD_125_Signed.pdf) with 1 populated fields."
    )
    assert "Named Insured" in body["pages"][0]["markdown_content"]
    assert body["fields"][0]["field_label"] == "Named Insured"
    assert body["fields"][0]["field_value"] == "Yes"
    assert result.attributes["pdf.field_count"] == "1"
    assert result.attributes["mime.type"] == "application/json"
    assert client.ocr.process.call_count == 0
    assert client.chat.complete.call_count == 0


def test_proof_of_insurance_is_not_a_roof_certificate():
    reader = FakeReader(
        pages=[FakePage("proof")],
        fields={"/Holder": {"/TU": "Certificate Holder", "/V": "Harbor Plaza LLC"}},
    )
    result = _run(
        _processor(MagicMock()),
        b"%PDF-1.4 proof",
        {"s3.key": "SUB-1/proof_of_insurance.pdf"},
        reader=reader,
    )
    assert _body(result)["document"]["doc_category"] == "other"


def test_hybrid_acroform_with_full_page_scan_uses_ocr():
    pages = [FakePage("page")] * 4 + [FakePage("scan", images=[(2550, 3300)])]
    reader = FakeReader(
        pages=pages,
        fields={"/NamedInsured": {"/TU": "Named Insured", "/V": "Harbor Plaza LLC"}},
    )
    client = MagicMock()
    client.ocr.process.return_value = _ocr_response(
        _classification(doc_type="form", doc_category="acord_125", form_name="ACORD 125", summary="Scanned ACORD."),
        page_count=5,
    )
    result = _run(
        _processor(client),
        b"%PDF-1.4 hybrid",
        {"filename": "ACORD_125_Signed.pdf"},
        reader=reader,
    )
    assert result.relationship == "success"
    assert _body(result)["document"]["extraction_method"] == "mistral_ocr"
    assert client.ocr.process.call_count == 1
    assert client.chat.complete.call_count == 0
    assert client.files.upload.call_count == 0


def test_tier2_native_text_classifies_without_ocr():
    reader = FakeReader(
        pages=[FakePage("A" * 220, images=[(600, 600)]), FakePage("B" * 220)],
        fields={},
    )
    client = MagicMock()
    client.chat.complete.return_value = _chat_response(
        _classification(doc_type="document", doc_category="other", summary="A commercial lease.")
    )
    result = _run(_processor(client), b"%PDF-1.4 lease", {"filename": "lease.pdf"}, reader=reader)
    body = _body(result)
    assert body["document"]["extraction_method"] == "pypdf_native_text"
    assert body["document"]["summary"] == "A commercial lease."
    assert len(body["pages"]) == 2
    assert client.chat.complete.call_count == 1
    assert client.ocr.process.call_count == 0
    assert client.chat.complete.call_args.kwargs["temperature"] == 0.0


def test_tier2_form_classification_falls_through_to_one_ocr_call():
    reader = FakeReader(pages=[FakePage("C" * 220), FakePage("D" * 220)], fields={"/Box": {"/V": "/Off"}})
    client = MagicMock()
    client.chat.complete.return_value = _chat_response(
        _classification(doc_type="form", doc_category="acord_125", form_name="ACORD 125", summary="Flattened form.")
    )
    client.ocr.process.return_value = _ocr_response(
        _classification(doc_type="form", doc_category="acord_125", form_name="ACORD 125", summary="OCR form."),
        page_count=2,
    )
    result = _run(_processor(client), b"%PDF-1.4 flat", {"filename": "flat.pdf"}, reader=reader)
    assert _body(result)["document"]["extraction_method"] == "mistral_ocr"
    assert _body(result)["document"]["summary"] == "OCR form."
    assert client.chat.complete.call_count == 1
    assert client.ocr.process.call_count == 1


def test_tier3_single_ocr_call_parses_annotation_string():
    reader = FakeReader(pages=[FakePage("x")] * 25, fields=None)
    client = MagicMock()
    client.ocr.process.return_value = _ocr_response(
        _classification(doc_type="document", doc_category="loss_run", summary="Twenty-five page loss run."),
        page_count=25,
    )
    result = _run(
        _processor(client),
        b"%PDF-1.4 scanned",
        {"s3.key": "SUB-9/loss_runs_5yr.pdf"},
        reader=reader,
    )
    body = _body(result)
    assert client.ocr.process.call_count == 1
    kwargs = client.ocr.process.call_args.kwargs
    assert kwargs["document"]["document_url"].startswith("data:application/pdf;base64,")
    assert kwargs["include_image_base64"] is False
    assert kwargs["document_annotation_format"] is not None
    assert "pages" not in kwargs
    assert client.files.upload.call_count == 0
    assert body["document"]["extraction_method"] == "mistral_ocr"
    assert body["document"]["doc_category"] == "loss_run"
    assert len(body["pages"]) == 25
    assert body["pages"][0]["page_index"] == 0
    assert isinstance(client.ocr.process.return_value.document_annotation, str)


def test_empty_and_oversize_make_zero_api_calls():
    client = MagicMock()
    proc = _processor(client)
    empty = _run(proc, b"")
    assert empty.relationship == "failure"
    assert empty.attributes["error.type"] == "EmptyFlowFileError"
    oversize = _run(proc, b"x" * (1024 * 1024 + 1), overrides={"Max File Size MB": "1"})
    assert oversize.relationship == "failure"
    assert oversize.attributes["error.type"] == "FileTooLargeError"
    assert client.ocr.process.call_count == 0
    assert client.chat.complete.call_count == 0


def test_too_many_pages_fails_before_api_calls():
    client = MagicMock()
    reader = FakeReader(pages=[FakePage("x")] * 1001, fields=None)
    result = _run(_processor(client), b"%PDF-1.4 huge", {"filename": "huge.pdf"}, reader=reader)
    assert result.relationship == "failure"
    assert result.attributes["error.type"] == "TooManyPagesError"
    assert client.ocr.process.call_count == 0


def test_http_400_fails_immediately_and_429_retries(monkeypatch):
    sleeps = []
    monkeypatch.setattr(processor_module.time, "sleep", sleeps.append)
    reader = FakeReader(pages=[FakePage("x")], fields=None)

    client = MagicMock()
    client.ocr.process.side_effect = HttpError(400)
    failed = _run(_processor(client), b"%PDF-1.4 bad", {"filename": "bad.pdf"}, reader=reader)
    assert failed.relationship == "failure"
    assert failed.attributes["error.message"] == "HTTP 400"
    assert client.ocr.process.call_count == 1
    assert sleeps == []

    client = MagicMock()
    client.ocr.process.side_effect = [
        HttpError(429),
        HttpError(429),
        _ocr_response(_classification(summary="Recovered after rate limit."), page_count=1),
    ]
    recovered = _run(
        _processor(client),
        b"%PDF-1.4 retry",
        {"filename": "retry.pdf"},
        overrides={"Max API Retries": "2"},
        reader=reader,
    )
    assert recovered.relationship == "success"
    assert client.ocr.process.call_count == 3
    assert sleeps == [1.0, 2.0]


def test_http_422_does_not_retry(monkeypatch):
    monkeypatch.setattr(processor_module.time, "sleep", lambda delay: None)
    reader = FakeReader(pages=[FakePage("x")], fields=None)
    client = MagicMock()
    client.ocr.process.side_effect = HttpError(422)
    result = _run(_processor(client), b"%PDF-1.4 invalid", {"filename": "invalid.pdf"}, reader=reader)
    assert result.relationship == "failure"
    assert client.ocr.process.call_count == 1
