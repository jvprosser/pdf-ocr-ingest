import base64
import hashlib
import inspect
import json
import re
import time
from io import BytesIO
from pathlib import PurePosixPath
from typing import Any, Dict, List, Optional, Tuple

from mistralai import Mistral
from mistralai.extra import response_format_from_pydantic_model
from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import PropertyDescriptor, StandardValidators
from pydantic import BaseModel, Field
from pypdf import PdfReader
from typing_extensions import Literal

CREDocCategory = Literal[
    "acord_125",
    "acord_140",
    "acord_126",
    "sov",
    "loss_run",
    "cope_system_updates",
    "roof_or_fire_cert",
    "tenant_roster_coi",
    "engineering_cat_rcv",
    "other",
]

DOCUMENT_ANNOTATION_PROMPT = (
    "Classify this Commercial Real Estate insurance underwriting PDF. "
    "If doc_type is 'form', extract header and question key-value fields into fields "
    "with their 1-based page_number. Do not explode multi-row repeating table schedules "
    "(Statement of Values property rows, loss-run claim rows, rent-roll unit rows) into "
    "fields; leave those tables in the page Markdown."
)

_CLASSIFICATION_FORMAT = None


class ExtractedField(BaseModel):
    page_number: Optional[int] = Field(
        default=None,
        description="1-based page number where the field appears, if known.",
    )
    field_label: str = Field(
        description=(
            "Exact field label or underwriting question on the form "
            "(exclude repeating schedule table cells)."
        )
    )
    field_value: Optional[str] = Field(
        default=None,
        description=(
            "Entered value, selected checkbox state ('Yes'/'No'/'Checked'/'Unchecked'), "
            "or null if blank."
        ),
    )


class CREDocumentClassification(BaseModel):
    doc_type: Literal["form", "document"] = Field(
        description=(
            "'form' for structured applications, ACORD forms, certificates, or questionnaires "
            "with header/question key-value fields. 'document' for narrative reports, inspections, "
            "leases, appraisals, loss runs, standalone SOV tables, or prose."
        )
    )
    doc_category: CREDocCategory = Field(
        description="Specific Commercial Real Estate insurance underwriting document category."
    )
    form_name: Optional[str] = Field(
        default=None,
        description=(
            "Specific form title/number (e.g., 'ACORD 125 (2016/03)', 'NFPA 25 Tag') "
            "when doc_type is 'form', else null."
        ),
    )
    summary: str = Field(description="Concise one-sentence underwriting summary of the document.")
    fields: List[ExtractedField] = Field(
        default_factory=list,
        description=(
            "Header and question key-value pairs when doc_type is 'form'. Do NOT explode repeating "
            "multi-row schedule tables (such as SOV property rows or loss-run claim lines) into fields; "
            "return an empty list when doc_type is 'document'."
        ),
    )


class _Reject(Exception):
    def __init__(self, error_type: str, message: str):
        super().__init__(message)
        self.error_type = error_type


def _classification_format():
    global _CLASSIFICATION_FORMAT
    if _CLASSIFICATION_FORMAT is None:
        _CLASSIFICATION_FORMAT = response_format_from_pydantic_model(CREDocumentClassification)
    return _CLASSIFICATION_FORMAT


def _attr(flowfile, name: str) -> str:
    value = None
    getter = getattr(flowfile, "getAttribute", None)
    if getter is not None:
        value = getter(name)
    if value is None:
        attrs = getattr(flowfile, "getAttributes", lambda: {})() or {}
        value = attrs.get(name)
    if value is None:
        return ""
    return str(value).strip()


def _pdf_text(value: Any) -> str:
    text = str(value).strip()
    if text.startswith("/"):
        text = text[1:]
    return text


def _is_populated(value: Any) -> bool:
    if value is None:
        return False
    text = _pdf_text(value)
    return text not in ("", "Off")


def _resolve(obj: Any) -> Any:
    if hasattr(obj, "get_object"):
        return obj.get_object()
    return obj


def _pdf_title(reader) -> Optional[str]:
    try:
        meta = reader.metadata
        if not meta:
            return None
        title = getattr(meta, "title", None)
        if title is None and hasattr(meta, "get"):
            title = meta.get("/Title")
        title = str(title).strip() if title else ""
        return title or None
    except Exception:
        return None


def category_from_filename(filename: str, pdf_title: Optional[str]) -> Tuple[str, str]:
    """Map a normalized filename and PDF title to (doc_category, form_name).

    'roof' is matched as a token. The substring 'roof' is inside 'proof', which
    would mark a proof of insurance as a roof certificate.
    """
    combined = re.sub(r"[^a-z0-9]+", " ", f"{filename} {pdf_title or ''}".lower()).strip()
    tokens = set(combined.split())
    if "acord 125" in combined:
        return "acord_125", "ACORD 125"
    if "acord 140" in combined:
        return "acord_140", "ACORD 140"
    if "acord 126" in combined:
        return "acord_126", "ACORD 126"
    if "sov" in tokens or "statement of values" in combined:
        return "sov", "Statement of Values"
    if "loss run" in combined or "loss runs" in combined:
        return "loss_run", "Loss Run"
    if "4 point" in combined or "cope" in tokens:
        return "cope_system_updates", "COPE / 4-Point Form"
    if "nfpa" in combined or "sprinkler" in combined or "roof" in tokens or "roofing" in tokens:
        return "roof_or_fire_cert", pdf_title or filename
    if "rent roll" in combined or "tenant" in combined or "acord 25" in combined:
        return "tenant_roster_coi", pdf_title or filename
    if "elevation" in combined or "fema" in combined or "rcv" in tokens:
        return "engineering_cat_rcv", pdf_title or filename
    return "other", pdf_title or filename


def _page_has_full_scan(page) -> bool:
    """True when an embedded image is at least 1000 px on both sides.

    Pixel dimensions are not compared with the mediabox. A 600x600 image,
    including a 2 inch logo at 300 DPI, is not a scan. An error while reading
    image dictionaries counts as a scan so a broken XObject is not treated as
    native text.
    """
    try:
        resources = None
        if hasattr(page, "get"):
            resources = _resolve(page.get("/Resources"))
        xobjects = None
        if resources is not None and hasattr(resources, "get"):
            xobjects = _resolve(resources.get("/XObject"))
        if xobjects:
            for key in list(xobjects.keys()):
                image = _resolve(xobjects[key])
                if not hasattr(image, "get"):
                    continue
                subtype = str(image.get("/Subtype", ""))
                if "Image" not in subtype:
                    continue
                width = int(image.get("/Width"))
                height = int(image.get("/Height"))
                if width >= 1000 and height >= 1000:
                    return True
            return False
        images = getattr(page, "images", None) or []
        for image in images:
            width = int(getattr(image, "width", 0) or 0)
            height = int(getattr(image, "height", 0) or 0)
            if width >= 1000 and height >= 1000:
                return True
        return False
    except Exception:
        return True


def _page_text(page) -> str:
    try:
        return page.extract_text() or ""
    except Exception:
        return ""


def _page_number(reader, field) -> Optional[int]:
    try:
        candidates = []
        direct = field.get("/P") if hasattr(field, "get") else None
        if direct is not None:
            candidates.append(direct)
        kids = field.get("/Kids") if hasattr(field, "get") else None
        for kid in kids or []:
            kid_obj = _resolve(kid)
            if hasattr(kid_obj, "get") and kid_obj.get("/P") is not None:
                candidates.append(kid_obj.get("/P"))
        pages = list(reader.pages)
        for candidate in candidates:
            candidate_obj = _resolve(candidate)
            candidate_ref = getattr(candidate, "indirect_reference", None)
            for index, page in enumerate(pages):
                if candidate_obj is page or candidate is page:
                    return index + 1
                page_ref = getattr(page, "indirect_reference", None)
                if page_ref is not None and page_ref == candidate_ref:
                    return index + 1
        return None
    except Exception:
        return None


def _populated_fields(reader) -> List[ExtractedField]:
    raw = reader.get_fields() or {}
    fields = []
    for key, field in raw.items():
        if not hasattr(field, "get"):
            continue
        value = field.get("/V")
        if not _is_populated(value):
            continue
        label = field.get("/TU") or field.get("/T") or key
        fields.append(
            ExtractedField(
                page_number=_page_number(reader, field),
                field_label=_pdf_text(label),
                field_value=_pdf_text(value),
            )
        )
    return fields


def _http_status(exc: BaseException) -> Optional[int]:
    for obj in (exc, getattr(exc, "response", None), getattr(exc, "raw_response", None)):
        if obj is None:
            continue
        status = getattr(obj, "status_code", None)
        if isinstance(status, int):
            return status
    return None


def _is_transient(exc: BaseException) -> bool:
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return True
    name = type(exc).__name__.lower()
    if "timeout" in name or name.startswith("connect"):
        return True
    status = _http_status(exc)
    if status is None:
        return False
    return status == 429 or 500 <= status <= 599


def _safe_message(exc: BaseException) -> str:
    status = _http_status(exc)
    if status is not None:
        return f"HTTP {status}"
    text = " ".join(str(exc).split())
    return text[:300] if text else type(exc).__name__


def _utc_timestamp() -> str:
    now = time.time()
    millis = int(now * 1000) % 1000
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now)) + f".{millis:03d}Z"


def _parse_classification(payload: Any) -> CREDocumentClassification:
    if payload is None or payload == "":
        raise ValueError("Mistral document annotation was empty")
    if isinstance(payload, str):
        return CREDocumentClassification.model_validate_json(payload)
    if isinstance(payload, CREDocumentClassification):
        return payload
    if isinstance(payload, dict):
        return CREDocumentClassification.model_validate(payload)
    if hasattr(payload, "model_dump"):
        return CREDocumentClassification.model_validate(payload.model_dump())
    raise ValueError("Mistral document annotation was not JSON")


def _resolve_s3_key(flowfile) -> str:
    s3_key = _attr(flowfile, "s3.key").strip("/")
    if s3_key:
        return s3_key
    path = _attr(flowfile, "path").strip("/")
    filename = _attr(flowfile, "filename").strip("/")
    if path in ("", "."):
        path = ""
    if path and filename:
        return f"{path}/{filename}"
    if filename:
        return filename
    return "unknown.pdf"


class CREMistralOCRClassify(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "2.2.1"
        description = (
            "Classifies a CRE underwriting PDF locally when it can, and calls Mistral OCR "
            "once when the PDF is scanned, hybrid, or a flattened form."
        )
        tags = ["cre", "mistral", "ocr", "pdf", "underwriting"]
        dependencies = ["mistralai>=1.5.0", "pydantic>=2.0.0", "pypdf>=4.0.0"]

    MISTRAL_API_KEY = PropertyDescriptor(
        name="Mistral API Key",
        description="Sensitive Mistral API key. The processor never logs this value.",
        required=True,
        sensitive=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    MISTRAL_SERVER_URL = PropertyDescriptor(
        name="Mistral Server URL",
        description="Mistral API base URL. Use the US or EU host when the account requires it.",
        required=True,
        sensitive=False,
        default_value="https://api.mistral.ai",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    OCR_MODEL = PropertyDescriptor(
        name="OCR Model",
        description="Mistral OCR model used for a single full-document OCR call.",
        required=True,
        default_value="mistral-ocr-latest",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    TEXT_CLASSIFIER_MODEL = PropertyDescriptor(
        name="Text Classifier Model",
        description="Mistral chat model used to classify native digital text.",
        required=True,
        default_value="mistral-small-latest",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    ENABLE_PYPDF_TRIAGE = PropertyDescriptor(
        name="Enable Local pypdf Triage",
        description="When true, classify AcroForm and native-text PDFs locally before calling Mistral.",
        required=True,
        allowable_values=["true", "false"],
        default_value="true",
    )
    MIN_NATIVE_CHARS_PER_PAGE = PropertyDescriptor(
        name="Min Native Chars Per Page",
        description="Minimum extracted characters required on every page for the native-text tier.",
        required=True,
        default_value="200",
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
    )
    FALLBACK_OCR_ON_FLATTENED_FORMS = PropertyDescriptor(
        name="Fallback to OCR on Flattened Digital Forms",
        description="When true, a native-text PDF classified as a form is sent to OCR.",
        required=True,
        allowable_values=["true", "false"],
        default_value="true",
    )
    MAX_TEXT_CLASSIFICATION_PAGES = PropertyDescriptor(
        name="Max Text Classification Pages",
        description="How many leading pages of extracted text are sent to the text classifier.",
        required=True,
        default_value="8",
        validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR],
    )
    MAX_FILE_SIZE_MB = PropertyDescriptor(
        name="Max File Size MB",
        description="Reject the FlowFile before Base64 encoding when the PDF exceeds this size.",
        required=True,
        default_value="50",
        validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR],
    )
    MAX_API_RETRIES = PropertyDescriptor(
        name="Max API Retries",
        description="Extra attempts after the first call for HTTP 429, HTTP 5xx, and network timeouts.",
        required=True,
        default_value="3",
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
    )
    INCLUDE_IMAGE_BASE64 = PropertyDescriptor(
        name="Include Image Base64",
        description="When true, ask Mistral OCR to return extracted image bytes.",
        required=True,
        allowable_values=["true", "false"],
        default_value="false",
    )

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._client = None
        self._api_key = None
        self._server_url = None
        self.descriptors = [
            self.MISTRAL_API_KEY,
            self.MISTRAL_SERVER_URL,
            self.OCR_MODEL,
            self.TEXT_CLASSIFIER_MODEL,
            self.ENABLE_PYPDF_TRIAGE,
            self.MIN_NATIVE_CHARS_PER_PAGE,
            self.FALLBACK_OCR_ON_FLATTENED_FORMS,
            self.MAX_TEXT_CLASSIFICATION_PAGES,
            self.MAX_FILE_SIZE_MB,
            self.MAX_API_RETRIES,
            self.INCLUDE_IMAGE_BASE64,
        ]

    def getPropertyDescriptors(self):
        return self.descriptors

    def onScheduled(self, context):
        self._ensure_client(context)

    def _prop(self, context, descriptor) -> str:
        value = context.getProperty(descriptor).getValue()
        if value is None:
            return "" if descriptor.default_value is None else str(descriptor.default_value)
        return str(value)

    def _ensure_client(self, context):
        api_key = self._prop(context, self.MISTRAL_API_KEY)
        server_url = self._prop(context, self.MISTRAL_SERVER_URL)
        if (
            self._client is not None
            and self._api_key == api_key
            and self._server_url == server_url
        ):
            return self._client
        self._client = Mistral(api_key=api_key, server_url=server_url)
        self._api_key = api_key
        self._server_url = server_url
        return self._client

    def _call(self, context, fn):
        retries = int(self._prop(context, self.MAX_API_RETRIES) or "0")
        last = None
        for attempt in range(retries + 1):
            try:
                return fn()
            except Exception as exc:
                if not _is_transient(exc):
                    raise
                last = exc
                if attempt >= retries:
                    break
                time.sleep(1.0 * (2 ** attempt))
        raise last

    def _failure(self, error_type: str, message: str):
        message = " ".join(str(message).split())[:300]
        logger = getattr(self, "logger", None)
        if logger is not None:
            logger.error("%s: %s", error_type, message)
        return FlowFileTransformResult(
            relationship="failure",
            attributes={"error.type": error_type, "error.message": message},
        )

    def transform(self, context, flowfile):
        try:
            pdf_bytes = flowfile.getContentsAsBytes()
            if not pdf_bytes:
                raise _Reject("EmptyFlowFileError", "FlowFile has no PDF bytes")
            if isinstance(pdf_bytes, bytearray):
                pdf_bytes = bytes(pdf_bytes)
            max_bytes = int(self._prop(context, self.MAX_FILE_SIZE_MB)) * 1024 * 1024
            if len(pdf_bytes) > max_bytes:
                raise _Reject(
                    "FileTooLargeError",
                    f"PDF is {len(pdf_bytes)} bytes; limit is {max_bytes} bytes",
                )
            payload = self._build_payload(context, flowfile, pdf_bytes)
        except _Reject as reject:
            return self._failure(reject.error_type, str(reject))
        except Exception as exc:
            return self._failure(type(exc).__name__, _safe_message(exc))
        return FlowFileTransformResult(
            relationship="success",
            contents=json.dumps(payload, ensure_ascii=False),
            attributes=self._success_attributes(payload),
        )

    def _success_attributes(self, payload: Dict[str, Any]) -> Dict[str, str]:
        document = payload["document"]
        return {
            "mime.type": "application/json",
            "submission.id": document["submission_id"],
            "doc.id": document["doc_id"],
            "pdf.type": document["doc_type"],
            "pdf.category": document["doc_category"],
            "pdf.form_name": document["form_name"] or "",
            "pdf.extraction_method": document["extraction_method"],
            "pdf.page_count": str(len(payload["pages"])),
            "pdf.field_count": str(len(payload["fields"])),
        }

    def _build_payload(self, context, flowfile, pdf_bytes: bytes) -> Dict[str, Any]:
        s3_key = _resolve_s3_key(flowfile)
        filename = PurePosixPath(s3_key).name or "unknown.pdf"
        submission_id = _attr(flowfile, "submission_id")
        if not submission_id:
            parts = PurePosixPath(s3_key).parts
            if len(parts) >= 2 and parts[-2] not in ("", ".", "/"):
                submission_id = parts[-2]
            else:
                submission_id = "UNASSIGNED"
        doc_id = _attr(flowfile, "doc_id") or _attr(flowfile, "document_id")
        if not doc_id:
            doc_id = hashlib.sha256(pdf_bytes).hexdigest()

        triage = self._prop(context, self.ENABLE_PYPDF_TRIAGE) == "true"
        reader = None
        if triage:
            try:
                reader = PdfReader(BytesIO(pdf_bytes))
            except Exception:
                reader = None
        if reader is None:
            extracted = self._tier3(context, pdf_bytes)
        else:
            extracted = self._route(context, reader, pdf_bytes)
        return self._payload(submission_id, doc_id, filename, s3_key, extracted)

    def _route(self, context, reader, pdf_bytes: bytes):
        try:
            page_count = len(reader.pages)
        except Exception:
            page_count = None
        if page_count is not None and page_count > 1000:
            raise _Reject("TooManyPagesError", f"PDF has {page_count} pages; limit is 1000")
        if getattr(reader, "is_encrypted", False):
            return self._tier3(context, pdf_bytes)

        pages = list(reader.pages)
        scans = [_page_has_full_scan(page) for page in pages]
        fields = _populated_fields(reader)
        if fields and not any(scans):
            return self._tier1(reader, pages, fields)

        texts = [_page_text(page) for page in pages]
        min_chars = int(self._prop(context, self.MIN_NATIVE_CHARS_PER_PAGE) or "0")
        native = (
            not fields
            and len(pages) >= 1
            and all(len(text.strip()) >= min_chars for text in texts)
            and not any(scans)
        )
        if native:
            limit = int(self._prop(context, self.MAX_TEXT_CLASSIFICATION_PAGES) or "8")
            classification = self._classify_text(context, texts[: max(limit, 0)])
            fallback = self._prop(context, self.FALLBACK_OCR_ON_FLATTENED_FORMS) == "true"
            if fallback and classification.doc_type == "form":
                return self._tier3(context, pdf_bytes)
            return {
                "method": "pypdf_native_text",
                "classification": classification,
                "pages": texts,
                "pdf_title": None,
            }
        return self._tier3(context, pdf_bytes)

    def _tier1(self, reader, pages, fields: List[ExtractedField]):
        texts = [_page_text(page) for page in pages]
        if texts:
            bullets = "\n".join(
                f"- **{field.field_label}**: {field.field_value or ''}" for field in fields
            )
            texts[0] = f"{texts[0]}\n\n### Extracted Interactive Form Fields\n{bullets}"
        return {
            "method": "pypdf_acroform",
            "classification": None,
            "pages": texts,
            "pdf_title": _pdf_title(reader),
            "fields": fields,
        }

    def _classify_text(self, context, texts: List[str]) -> CREDocumentClassification:
        client = self._ensure_client(context)
        model = self._prop(context, self.TEXT_CLASSIFIER_MODEL)
        excerpt = "\n\n".join(texts)
        response = self._call(
            context,
            lambda: client.chat.complete(
                model=model,
                temperature=0.0,
                messages=[{"role": "user", "content": f"{DOCUMENT_ANNOTATION_PROMPT}\n\n{excerpt}"}],
                response_format=_classification_format(),
            ),
        )
        content = response.choices[0].message.content
        return _parse_classification(content)

    def _tier3(self, context, pdf_bytes: bytes):
        client = self._ensure_client(context)
        encoded = base64.b64encode(pdf_bytes).decode("ascii")
        include_images = self._prop(context, self.INCLUDE_IMAGE_BASE64) == "true"
        kwargs = {
            "model": self._prop(context, self.OCR_MODEL),
            "document": {
                "type": "document_url",
                "document_url": f"data:application/pdf;base64,{encoded}",
            },
            "include_image_base64": include_images,
            "document_annotation_format": _classification_format(),
        }
        try:
            parameters = inspect.signature(client.ocr.process).parameters
        except (TypeError, ValueError):
            parameters = {}
        if "document_annotation_prompt" in parameters:
            kwargs["document_annotation_prompt"] = DOCUMENT_ANNOTATION_PROMPT
        response = self._call(context, lambda: client.ocr.process(**kwargs))
        annotation = getattr(response, "document_annotation", None)
        if isinstance(response, dict):
            annotation = response.get("document_annotation")
        classification = _parse_classification(annotation)
        markdown_pages = []
        raw_pages = response.get("pages") if isinstance(response, dict) else getattr(response, "pages", []) or []
        for page in raw_pages:
            if isinstance(page, dict):
                markdown_pages.append(page.get("markdown") or "")
            else:
                markdown_pages.append(getattr(page, "markdown", None) or "")
        return {
            "method": "mistral_ocr",
            "classification": classification,
            "pages": markdown_pages,
            "pdf_title": None,
        }

    def _payload(
        self,
        submission_id: str,
        doc_id: str,
        filename: str,
        s3_key: str,
        extracted: Dict[str, Any],
    ) -> Dict[str, Any]:
        method = extracted["method"]
        page_markdown = extracted["pages"]
        if method == "pypdf_acroform":
            fields = extracted["fields"]
            doc_category, form_name = category_from_filename(filename, extracted.get("pdf_title"))
            classification = CREDocumentClassification(
                doc_type="form",
                doc_category=doc_category,
                form_name=form_name,
                summary=(
                    f"Interactive {form_name} AcroForm ({filename}) with "
                    f"{len(fields)} populated fields."
                ),
                fields=fields,
            )
        else:
            classification = extracted["classification"]
        ingested_at = _utc_timestamp()
        document = {
            "submission_id": submission_id,
            "doc_id": doc_id,
            "filename": filename,
            "s3_key": s3_key,
            "doc_type": classification.doc_type,
            "doc_category": classification.doc_category,
            "form_name": classification.form_name,
            "extraction_method": method,
            "summary": classification.summary,
            "page_count": len(page_markdown),
            "ingested_at": ingested_at,
        }
        pages = [
            {
                "submission_id": submission_id,
                "doc_id": doc_id,
                "page_index": index,
                "markdown_content": markdown,
                "ingested_at": ingested_at,
            }
            for index, markdown in enumerate(page_markdown)
        ]
        fields = [
            {
                "submission_id": submission_id,
                "doc_id": doc_id,
                "page_number": field.page_number,
                "field_label": field.field_label,
                "field_value": field.field_value,
                "extracted_at": ingested_at,
            }
            for field in classification.fields
        ]
        return {"document": document, "pages": pages, "fields": fields}
