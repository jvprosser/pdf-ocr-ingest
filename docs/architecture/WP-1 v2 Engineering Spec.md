# WP-1 (v2.2) Engineering Spec: `CREMistralOCRClassify` (Apache NiFi 2.x Python Processor)

## Role & Objective
You are the Lead Python Engineer implementing **WP-1** for a Commercial Real Estate (CRE) Insurance Underwriting PDF ingestion pipeline running on Cloudera DataFlow (Apache NiFi 2.x) and writing via `PutDatabaseRecord` (Trino JDBC) into Cloudera Trino catalog `"iceberg-base"`, schema `"underwriting_docs"` (`documents`, `pdf_archive`, and `form_extractions` tables).

Deliver two complete, production-ready Python files:
1. `CREMistralOCRClassify.py` — An Apache NiFi 2.x `FlowFileTransform` processor.
2. `test_cre_mistral_ocr_classify.py` — A `pytest` unit test suite mocking `pypdf` and the `mistralai` SDK.

---

## 1. Processor Properties (`PropertyDescriptor` Specification)

Define these exact `PropertyDescriptor` entries on `CREMistralOCRClassify`:

1. `MISTRAL_API_KEY`: `name="Mistral API Key"`, `required=True`, `sensitive=True`, `validators=[StandardValidators.NON_EMPTY_VALIDATOR]`
2. `MISTRAL_SERVER_URL`: `name="Mistral Server URL"`, `required=True`, `sensitive=False`, `default_value="https://" + "api.mistral.ai"` (or literal 22-char string `"[https://api.mistral.ai](https://api.mistral.ai)"` — verify `len(default_value) == 22` and `'[' not in default_value`; also supports regional endpoints `api.us.mistral.ai` and `api.eu.mistral.ai` with `https://` scheme), `validators=[StandardValidators.NON_EMPTY_VALIDATOR]`
3. `OCR_MODEL`: `name="OCR Model"`, `required=True`, `default_value="mistral-ocr-latest"`, `validators=[StandardValidators.NON_EMPTY_VALIDATOR]`
4. `TEXT_CLASSIFIER_MODEL`: `name="Text Classifier Model"`, `required=True`, `default_value="mistral-small-latest"`, `validators=[StandardValidators.NON_EMPTY_VALIDATOR]`
5. `ENABLE_PYPDF_TRIAGE`: `name="Enable Local pypdf Triage"`, `required=True`, `allowable_values=["true", "false"]`, `default_value="true"`
6. `MIN_NATIVE_CHARS_PER_PAGE`: `name="Min Native Chars Per Page"`, `required=True`, `default_value="200"`, `validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR]`
7. `FALLBACK_OCR_ON_FLATTENED_FORMS`: `name="Fallback to OCR on Flattened Digital Forms"`, `required=True`, `allowable_values=["true", "false"]`, `default_value="true"`
8. `MAX_TEXT_CLASSIFICATION_PAGES`: `name="Max Text Classification Pages"`, `required=True`, `default_value="8"`, `validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR]`
9. `MAX_FILE_SIZE_MB`: `name="Max File Size MB"`, `required=True`, `default_value="50"`, `validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR]`
10. `MAX_API_RETRIES`: `name="Max API Retries"`, `required=True`, `default_value="3"`, `validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR]`
11. `INCLUDE_IMAGE_BASE64`: `name="Include Image Base64"`, `required=True`, `allowable_values=["true", "false"]`, `default_value="false"`

---

## 2. Functional Requirements

### A. Pre-Flight Validation, Deterministic Identity & S3 Path Parsing
PDFs arrive from S3 (`ListS3` -> `FetchS3Object`) with raw PDF bytes in the FlowFile body, where the parent folder immediately preceding the PDF file name is the `submission_id`:

1. **Empty & Oversize Byte Guard (Zero API Calls):**
   - Read `pdf_bytes = flowfile.getContentsAsBytes()`.
   - If `not pdf_bytes` (`len(pdf_bytes) == 0`), route immediately to `failure` (`error.type="EmptyFlowFileError"`, zero API calls).
   - If `len(pdf_bytes) > max_file_size_mb * 1024 * 1024`, route immediately to `failure` (`error.type="FileTooLargeError"`, zero API calls).
2. **`s3_key` & `filename` resolution:**
   - Read incoming attribute `s3.key` if non-empty; else combine `path` and `filename` (stripping leading/trailing `/`, ignoring `path` if `"."` or `""`); else `filename` (fallback `"unknown.pdf"`).
   - `filename` in the output JSON is always the basename of `s3_key` (e.g., `PurePosixPath(s3_key).name`).
3. **`submission_id` resolution:**
   - First check explicit incoming attribute `submission_id` (if non-empty after `.strip()`).
   - Otherwise inspect `PurePosixPath(s3_key).parts`: if `len(parts) >= 2` and `parts[-2]` is not in `("", ".")`, set `submission_id = parts[-2]`; else `"UNASSIGNED"`.
     - `"SUB-2026-8841/ACORD_125_Signed.pdf"` -> `submission_id = "SUB-2026-8841"`, `filename = "ACORD_125_Signed.pdf"`
     - `"cre-intake/SUB-2026-8841/loss_runs_5yr.pdf"` -> `submission_id = "SUB-2026-8841"`, `filename = "loss_runs_5yr.pdf"`
     - `"single_orphan.pdf"` -> `submission_id = "UNASSIGNED"`, `filename = "single_orphan.pdf"`
4. **Deterministic `doc_id` (NEVER fall back to NiFi FlowFile `uuid`):**
   - Check explicit incoming attribute `doc_id` or `document_id` (only if non-empty after `.strip()`).
   - Otherwise compute `hashlib.sha256(pdf_bytes).hexdigest()`.

### B. Exhaustive 3-Tier `pypdf` Triage -> Mistral Routing
Inspect `pdf_bytes` locally with `pypdf.PdfReader` when `Enable Local pypdf Triage` is `"true"`. If `len(reader.pages) > 1000`, route immediately to `failure` (`error.type="TooManyPagesError"`, zero API calls).

#### Pixel-Only Full-Page Raster Scan Detection Rule (Permits 300 DPI Carrier Logos!)
Do NOT compare image pixel dimensions against `page.mediabox` points (which are 72 DPI and would misclassify a 2"x2" 300 DPI `600x600` px logo as a scan).
- Inspect embedded image XObjects on each page (via page `/Resources` -> `/XObject` dictionary entries where `/Subtype == "/Image"` reading `/Width` and `/Height` integer pixel values, or `page.images` fallback).
- Flag a page `has_full_page_scan = True` **if and only if**:
  - At least one embedded image on that page has **`img_width_px >= 1000 and img_height_px >= 1000`**, OR
  - Inspecting XObjects/images on that page raises an unexpected exception.
- Under this rule:
  - Header/carrier logos (e.g., `240x80` px or 2"x2" 300 DPI `600x600` px) -> `has_full_page_scan = False`.
  - Full US Letter page scans at >= 118 DPI (e.g., 150 DPI `1275x1650` px, 300 DPI `2550x3300` px) -> `has_full_page_scan = True`.

#### Mutually Exclusive, Exhaustive Routing Table
Evaluate in strict order `1 -> 2 -> 3`:

1. **Tier 1 (`pypdf_acroform`) — Deterministic, Zero API Calls:**
   - **Condition:** `not reader.is_encrypted` AND `len(populated_acrofields) >= 1` (`/V` is not `None`, `""`, or `"/Off"`, stripping a leading `/` on PDF Name values like `"/Yes"` -> `"Yes"`) AND **no page** in the PDF has `has_full_page_scan == True`. *(Pages in an AcroForm do NOT need >= 200 chars, and logos `< 1000x1000` px are permitted.)*
   - **Filename/Title Category Heuristic (Token-Safe & Punctuation-Normalized):**
     - Normalize `combined = re.sub(r"[^a-z0-9]+", " ", f"{filename} {pdf_title or ''}".lower()).strip()` and `tokens = set(combined.split())` so underscores/hyphens become spaces (`"ACORD_125_Signed.pdf"` -> `"acord 125 signed pdf"`) and short words match whole tokens only (preventing `"proof"` from matching `"roof"`).
     - Map in order:
       - `"acord 125"` in `combined` -> `("acord_125", "ACORD 125")`
       - `"acord 140"` in `combined` -> `("acord_140", "ACORD 140")`
       - `"acord 126"` in `combined` -> `("acord_126", "ACORD 126")`
       - `"sov"` in `tokens` or `"statement of values"` in `combined` -> `("sov", "Statement of Values")`
       - `"loss run"` in `combined` or `"loss runs"` in `combined` -> `("loss_run", "Loss Run")`
       - `"4 point"` in `combined` or `"cope"` in `tokens` -> `("cope_system_updates", "COPE / 4-Point Form")`
       - `bool({"nfpa", "sprinkler", "roof", "ul300"} & tokens)` -> `("roof_or_fire_cert", pdf_title or filename)`
       - `"rent roll"` in `combined` or `"acord 25"` in `combined` or `bool({"tenant", "coi"} & tokens)` -> `("tenant_roster_coi", pdf_title or filename)`
       - `bool({"elevation", "fema", "rcv", "pml"} & tokens)` -> `("engineering_cat_rcv", pdf_title or filename)`
       - Else -> `("other", pdf_title or filename)`
   - **Deterministic Summary (No LLM Call):**
     - `summary = f"Interactive {form_name} AcroForm ({filename}) with {len(populated_acrofields)} populated fields."`
   - **Action:**
     - Extract `ExtractedField(page_number=..., field_label=..., field_value=...)` (prefer `/TU`, then `/T`, then dict key; resolve 1-based `page_number` if widget `/P` matches a page reference, else `None`).
     - Build `pages` from `page.extract_text() or ""`, appending `\n\n### Extracted Interactive Form Fields\n` + bulleted `- **<field_label>**: <field_value>` lines to page `0` so full-text search in Trino `pdf_archive` sees filled values.
     - Make **zero** Mistral API calls.

2. **Tier 2 (`pypdf_native_text`) — Lightweight Text Classification (`mistral-small-latest`):**
   - **Condition:** Did not match Tier 1 (`len(populated_acrofields) == 0`), `not reader.is_encrypted`, `len(reader.pages) >= 1`, AND **every** page has `len(extracted_text.strip()) >= Min Native Chars Per Page` (default `200`) AND `has_full_page_scan == False`.
   - **Action:**
     - Pass up to the first `Max Text Classification Pages` (default `8`) of extracted text to `client.chat.complete()` using `Text Classifier Model` (default `"mistral-small-latest"`, `temperature=0.0`) and `response_format=response_format_from_pydantic_model(CREDocumentClassification)`.
     - **Flattened Form Safety Guard:** If `Fallback to OCR on Flattened Digital Forms` is `"true"` and `parsed_cls.doc_type == "form"`, discard the Tier 2 result and fall through to **Tier 3 (`mistral_ocr`)** so visual checkboxes (`☑`/`☐`) and layout tables are extracted via OCR.
     - Otherwise keep Tier 2 (`extraction_method = "pypdf_native_text"`) and emit all `pypdf` page texts.

3. **Tier 3 (`mistral_ocr`) — Single-Call Full-Document Mistral OCR (`mistral-ocr-latest`):**
   - **Condition:** All remaining PDFs (any page has `has_full_page_scan == True`, any non-AcroForm page has `< Min Native Chars Per Page`, encrypted/unparseable `pypdf` streams, `Enable Local pypdf Triage == "false"`, or Tier 2 flattened-form fallbacks).
   - **Single-Call Execution (NO 8-page split):** Call `client.ocr.process()` **once** for the entire PDF (up to 1,000 pages / 50 MB) with:
     - `model=ocr_model` (default `"mistral-ocr-latest"`)
     - `document={"type": "document_url", "document_url": f"data:application/pdf;base64,{b64}"}`
     - `include_image_base64=include_images` (default `False`)
     - `document_annotation_format=response_format_from_pydantic_model(CREDocumentClassification)`
     - `document_annotation_prompt` instructing Mistral to classify the CRE underwriting PDF, and when `doc_type == "form"`, extract form header/question key-value fields into `fields` while leaving multi-row repeating table schedules (Statement of Values building rows, loss-run claim tables, rent-roll unit tables) in page Markdown rather than exploding table cells into `fields`.
   - **Parsing `document_annotation`:** Mistral returns `ocr_response.document_annotation` as a JSON `str` (handle `str` via `CREDocumentClassification.model_validate_json(...)`, with `dict` fallback via `model_validate(...)`, raising `ValueError` if empty/None).

### C. ZDR Compliance & Retry Semantics
- **Strict ZDR Transport:** NEVER call `client.files.upload()`. Always send inline `data:application/pdf;base64,...` directly to `client.ocr.process()`.
- **Transient Retries Only:** Retry Mistral API calls with exponential backoff (`Max API Retries`, default `3`, base delay `1.0s`) ONLY on HTTP `429`, HTTP `5xx` (`500`–`599`), or network/timeout errors. Do NOT retry HTTP `4xx` (`400`, `401`, `403`, `422`) or local validation errors; route immediately to `failure` with FlowFile attributes `error.type` and `error.message`.

---

## 3. CRE Underwriting Pydantic Schema (1:1 Field Alignment)

```python
CREDocCategory = Literal[
    "acord_125",            # Commercial Insurance Application
    "acord_140",            # Property Section
    "acord_126",            # Commercial General Liability Section
    "sov",                  # Statement of Values / Property Schedule
    "loss_run",             # Carrier 3-5yr Loss Runs or Large Loss Narrative
    "cope_system_updates",  # 4-Point Updates (Roof, Plumbing, Electrical, HVAC) or PCA
    "roof_or_fire_cert",    # Roof inspection/warranty, NFPA sprinkler, UL-300 hood, alarm cert
    "tenant_roster_coi",    # Rent roll / occupancy list, high-hazard disclosure, COI, lease
    "engineering_cat_rcv",  # Replacement Cost Valuation appraisal, FEMA flood, seismic PML
    "other",                # Uncategorized correspondence or supplement
]

class ExtractedField(BaseModel):
    page_number: Optional[int] = Field(
        default=None,
        description="1-based page number where the field appears, if known."
    )
    field_label: str = Field(
        description="Exact field label or underwriting question on the form (exclude repeating schedule table cells)."
    )
    field_value: Optional[str] = Field(
        default=None,
        description="Entered value, selected checkbox state ('Yes'/'No'/'Checked'/'Unchecked'), or null if blank."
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
        description="Specific form title/number (e.g., 'ACORD 125 (2016/03)', 'NFPA 25 Tag') when doc_type is 'form', else null."
    )
    summary: str = Field(
        description="Concise one-sentence underwriting summary of the document."
    )
    fields: List[ExtractedField] = Field(
        default_factory=list,
        description=(
            "Header and question key-value pairs when doc_type is 'form'. Do NOT explode repeating "
            "multi-row schedule tables (such as SOV property rows or loss-run claim lines) into fields; "
            "return an empty list when doc_type is 'document'."
        )
    )
```

---

## 4. Mandatory Output JSON Contract & FlowFile Attributes

Downstream NiFi `JoltTransformJSON` + `PutDatabaseRecord` branches split this payload into three normalized tables inside Cloudera Trino catalog `"iceberg-base"`, schema `"underwriting_docs"`:
1. `"iceberg-base"."underwriting_docs".documents` (from `document`)
2. `"iceberg-base"."underwriting_docs".pdf_archive` (from `pages[*]`)
3. `"iceberg-base"."underwriting_docs".form_extractions` (from `fields[*]`, gated downstream by `${pdf.field_count:gt(0)}`)

Format timestamps as millisecond-precision UTC ISO-8601 strings (`YYYY-MM-DDTHH:MM:SS.mmmZ`, e.g., `datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"`).

### Output FlowFile JSON Body
```json
{
  "document": {
    "submission_id": "SUB-2026-8841",
    "doc_id": "4b227777d4dd1fc61c6f884f48641d02b4d121d3fd328cb08b5531fcacdabf8a",
    "filename": "ACORD_125_Signed.pdf",
    "s3_key": "cre-intake/SUB-2026-8841/ACORD_125_Signed.pdf",
    "doc_type": "form",
    "doc_category": "acord_125",
    "form_name": "ACORD 125",
    "extraction_method": "mistral_ocr",
    "summary": "ACORD 125 commercial insurance application for Harbor Plaza LLC.",
    "page_count": 4,
    "ingested_at": "2026-12-11T19:15:00.123Z"
  },
  "pages": [
    {
      "submission_id": "SUB-2026-8841",
      "doc_id": "4b227777d4dd1fc61c6f884f48641d02b4d121d3fd328cb08b5531fcacdabf8a",
      "page_index": 0,
      "markdown_content": "# ACORD 125 ...",
      "ingested_at": "2026-12-11T19:15:00.123Z"
    }
  ],
  "fields": [
    {
      "submission_id": "SUB-2026-8841",
      "doc_id": "4b227777d4dd1fc61c6f884f48641d02b4d121d3fd328cb08b5531fcacdabf8a",
      "page_number": 1,
      "field_label": "First Named Insured",
      "field_value": "Harbor Plaza LLC",
      "extracted_at": "2026-12-11T19:15:00.123Z"
    }
  ]
}
```

### Output FlowFile Attributes on `success`
- `mime.type`: `"application/json"`
- `submission.id`: `<submission_id>`
- `doc.id`: `<doc_id>`
- `pdf.type`: `<doc_type>`
- `pdf.category`: `<doc_category>`
- `pdf.form_name`: `<form_name or "">`
- `pdf.extraction_method`: `<extraction_method>`
- `pdf.page_count`: `<str(len(pages))>`
- `pdf.field_count`: `<str(len(fields))>`

---

## 5. NiFi 2.x Packaging & `pytest` Suite Requirements

1. **NiFi 2.x Processor Conventions (`CREMistralOCRClassify.py`):**
   - `class Java: implements = ["org.apache.nifi.python.processor.FlowFileTransform"]`
   - `ProcessorDetails` declaring `version = "2.2.2"`, `description`, `tags`, and `dependencies = ["mistralai>=1.5.0", "pydantic>=2.0.0", "pypdf>=4.0.0"]`.
   - Initialize and cache `Mistral(api_key=..., server_url=...)` in `onScheduled(self, context)` and re-initialize only if `api_key` or `server_url` changes.
2. **Unit Test Coverage (`test_cre_mistral_ocr_classify.py`):**
   - Provide clean fallback stubs for `nifiapi` modules so `pytest` runs locally without a NiFi runtime.
   - Include passing tests verifying:
     1. **S3 Path, Bare Server URL Default & Deterministic `doc_id`:** Assert `MISTRAL_API_KEY.sensitive is True`, assert `len(MISTRAL_SERVER_URL.default_value) == 22` and `"[" not in MISTRAL_SERVER_URL.default_value` (bare 22-char HTTPS URL), test S3 key parsing (`cre-intake/SUB-001/file.pdf`, `SUB-001/file.pdf`, `file.pdf`), and prove two FlowFiles with different NiFi `uuid`s but identical PDF bytes produce the exact same SHA-256 `doc_id`.
     2. **Tier 1 AcroForm WITH 300 DPI Logo (`600x600` px), Underscore Filename & Token Safety:** Verify a filled `"ACORD_125_Signed.pdf"` containing populated `/AcroForm` fields, `< 200` chars on a signature page, and a `600x600` px embedded logo routes to `pypdf_acroform` with `doc_category == "acord_125"`, `form_name == "ACORD 125"`, a non-empty deterministic `summary`, and **zero** Mistral API calls (`ocr_mock.call_count == 0` and `chat_mock.call_count == 0`). Also assert that `"proof_of_insurance.pdf"` maps to `"other"` (NOT `"roof_or_fire_cert"`).
     3. **Hybrid AcroForm + Full-Page Scan Attachment (`2550x3300` px):** Verify a filled AcroForm that ALSO has a `2550x3300` px scanned image on page 5 bypasses Tier 1 and routes to `mistral_ocr`.
     4. **Tier 2 Native Text (Empty AcroForm Shell + `600x600` px Logo) & Flattened-Form Fallback:** Verify a multi-page digital lease (`>= 200` chars/page, empty `/AcroForm` or all `/Off`, `600x600` px logo) calls `client.chat.complete` (`pypdf_native_text`), AND verify that when `chat.complete` returns `doc_type == "form"`, it discards Tier 2 and calls `client.ocr.process` (`mistral_ocr`).
     5. **Tier 3 Single-Call Multi-Page OCR (`> 8` Pages) with JSON-String `document_annotation`:** Verify a 25-page scanned PDF where `ocr_response.document_annotation` is returned as a raw JSON `str` calls `client.ocr.process` **exactly once** (`call_count == 1`), sends a `data:application/pdf;base64,...` URL (never `client.files.upload`), and emits matching `document`, `pages`, and `fields` objects.
     6. **Pre-Flight Zero-Call Guards & Retry vs. Fast-Fail:** Verify empty FlowFiles and files `> 50 MB` route to `failure` with **`call_count == 0`**; HTTP `400`/`422` fails immediately with **`call_count == 1`**; and HTTP `429` retries with backoff up to `Max API Retries`.