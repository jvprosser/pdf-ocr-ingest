Scope is locked. Before handing **Work Package 1 (WP-1)** to Grok, here are three architectural adjustments baked into the spec based on your four decisions and our reference documentation:

1. **Compliance Alert — Mistral Zero Data Retention (ZDR) vs. Batch API:** Mistral's `/v1/ocr` endpoint is covered by ZDR (inputs and outputs are not stored when ZDR is enabled), whereas files uploaded via the Files API for Batch jobs remain in Workspace storage outside ZDR coverage. **Impact:** WP-1 uses `/v1/ocr` directly and is ZDR-safe; when we spec WP-2 (Backfills), we will mandate immediate `files.delete()` cleanup on batch completion—or give you a throttled `/v1/ocr` backfill option if InfoSec requires strict ZDR.


2. **CRE Punchlist Classification (`doc_category`):** Because MVP is strictly **CRE Insurance Underwriting**, I added a `doc_category` enum mapped to your CRE punchlist (`acord_125`, `acord_140`, `acord_126`, `sov`, `loss_run`, `cope_system_updates`, `roof_or_fire_cert`, `tenant_roster_coi`, `engineering_cat_rcv`, `other`) so Trino can automatically audit whether a submission folder is missing required documents.


3. **`PutDatabaseRecord` Safeguards for Trino + Iceberg:**
* **JDBC Catalog Hyphen Handling:** Setting `TRINO_JDBC_URL` to `jdbc:trino://<host>:8443/iceberg-base/underwriting_docs?SSL=true` binds the hyphenated catalog at the connection level so `PutDatabaseRecord` writes cleanly to `pdf_archive` and `form_extractions`.


* **Micro-Batching & Empty-Array Guard:** Downstream of Grok's processor, we will gate the form branch on `${pdf.field_count:gt(0)}` (so prose documents with `fields: []` never hit `PutDatabaseRecord`) and place a `MergeRecord` buffer (max 500 records / 30 sec window) ahead of `PutDatabaseRecord` so Trino doesn't create one tiny Iceberg Parquet snapshot per PDF.





---

### Copy-Paste Implementation Spec for Grok (WP-1)

Copy everything inside the block below and paste it directly to **Grok**. Once Grok returns the code and tests, paste its output back here for architectural review.

```markdown
# WP-1 Engineering Spec: `CREMistralOCRClassify` (Apache NiFi 2.x Python Processor)

## Role & Objective
You are the Lead Python Engineer implementing **WP-1** for a Commercial Real Estate (CRE) Insurance Underwriting ingestion pipeline running on Cloudera DataFlow (Apache NiFi 2.x) and Cloudera Trino (`"iceberg-base"."underwriting_docs"`).

Deliver two production-ready files:
1. `CREMistralOCRClassify.py` — An Apache NiFi 2.x `FlowFileTransform` processor.
2. `test_cre_mistral_ocr_classify.py` — A `pytest` unit test suite mocking `pypdf` and the `mistralai` SDK.

---

## 1. Functional Requirements

### A. S3 Path Parsing (`submission_id` & `source_filename`)
PDFs arrive from S3 (`ListS3` -> `FetchS3Object`) where the parent folder name is the `submission_id`:
- Examples of incoming FlowFile attributes (`s3.key` or `filename`):
  - `SUB-2026-8841/ACORD_125_Signed.pdf` -> `submission_id = "SUB-2026-8841"`, `source_filename = "ACORD_125_Signed.pdf"`
  - `cre-intake/SUB-2026-8841/loss_runs_5yr.pdf` -> `submission_id = "SUB-2026-8841"`, `source_filename = "loss_runs_5yr.pdf"`
  - `single_orphan.pdf` (no parent folder) -> fallback to incoming attribute `submission_id` if present, else `"UNASSIGNED"`.
- Rule: Check `flowfile.getAttributes()` in order: explicit `submission_id` attribute (if non-empty) -> parent folder immediately preceding the PDF filename in `s3.key`, `path` + `filename`, or `filename` -> `"UNASSIGNED"`.
- Document ID: Use incoming `document_id` or `doc_id` attribute if present; otherwise fall back to `uuid` (or generate a UUID4 string).

### B. 3-Tier Local `pypdf` Triage -> Mistral AI Routing
Inspect incoming FlowFile PDF bytes locally with `pypdf.PdfReader` (when `Enable Local pypdf Triage` is `true` and bytes are non-empty):
1. **Tier 1 (`pypdf_acroform`):**
   - Trigger when `not reader.is_encrypted`, `reader.get_fields()` contains >= 1 populated field (`/V` is not `None`, `""`, or `"/Off"`), AND **every** page has `>= Min Native Chars Per Page` (default `200`) and `0` embedded images (`len(page.images) == 0`).
   - Extract field labels (prefer `/TU`, then `/T`, then dict key) and clean leading `/` on PDF name values (e.g., `"/Yes"` -> `"Yes"`).
   - Set `doc_type = "form"`, infer `doc_category` from filename/title heuristics (or `"other"`), and append a Markdown summary of extracted AcroForm fields to page 0's `markdown_content` so full-text queries in Trino see the filled values. Make zero external API calls.
2. **Tier 2 (`pypdf_native_text`):**
   - Trigger when `not reader.is_encrypted`, no populated AcroForm fields exist, AND **every** page has `>= Min Native Chars Per Page` and `0` embedded images.
   - Extract text per page via `pypdf` and call `client.chat.complete()` using `Text Classifier Model` (default `mistral-small-latest`, `temperature=0.0`) on the first `Max Annotation Pages` (max 8) with `response_format=response_format_from_pydantic_model(CREDocumentClassification)`.
   - **Flattened Form Safety Guard:** If `Fallback to OCR on Flattened Digital Forms` is `true` and `doc_type == "form"`, discard Tier 2 and automatically fall through to **Tier 3 (`mistral_ocr`)** so visual vector checkboxes (`☑`/`☐`) and property schedule tables are captured.
3. **Tier 3 (`mistral_ocr`):**
   - Trigger for scanned PDFs, hybrid digital+scan PDFs, encrypted/unparseable `pypdf` files, presigned URL inputs without local bytes, or Tier 2 form fallbacks.
   - Call `client.ocr.process()` with `OCR Model` (default `mistral-ocr-latest`).
   - **8-Page Annotation Limit Guard:** Mistral `document_annotation_format` supports at most 8 pages per request.
     - If known `page_count <= max_annot_pages` (capped at 8), run a **single** `client.ocr.process()` call with `document_annotation_format` and `document_annotation_prompt`.
     - If `page_count is None` or `page_count > max_annot_pages`, run (1) full-document `client.ocr.process()` without `document_annotation_format` to capture Markdown for all pages (up to 1,000), and (2) a second `client.ocr.process()` call with `pages=list(range(min(len(ocr_response.pages), max_annot_pages)))` and `document_annotation_format` to classify and extract form fields.

### C. Transient Retry & Error Handling
- Implement retry with exponential backoff (configurable `Max API Retries`, default `3`, base delay `1.0s`) inside the processor ONLY for transient errors (HTTP 429 rate limits, 5xx server errors, network timeouts).
- Do NOT retry 4xx client/validation errors (e.g., 400, 401, 422) or corrupt PDFs; log via `self.logger.error(...)` and route immediately to `failure` with attributes `error.type` and `error.message`.
- Guard against oversized files: add a `Max File Size MB` property (default `50`, matching Mistral's 50 MB limit) and route oversized PDFs to `failure` before Base64 encoding.

---

## 2. CRE Underwriting Pydantic Schema

Use Pydantic v2 and `mistralai.extra.response_format_from_pydantic_model`:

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

class FormField(BaseModel):
    page_number: Optional[int] = Field(
        default=None,
        description="1-based page number where the field appears, if known."
    )
    label: str = Field(
        description="Exact field label, column header, or underwriting question on the form."
    )
    value: Optional[str] = Field(
        default=None,
        description="Entered value, selected checkbox state ('Yes'/'No'/'Checked'/'Unchecked'), or null if blank."
    )

class CREDocumentClassification(BaseModel):
    doc_type: Literal["form", "document"] = Field(
        description=(
            "'form' for structured applications, ACORD forms, SOV schedules, certificates, "
            "or questionnaires with key-value fields. 'document' for narrative reports, "
            "inspections, leases, appraisals, loss control letters, or prose."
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
    fields: List[FormField] = Field(
        default_factory=list,
        description="Extracted key-value pairs when doc_type is 'form'; empty list when doc_type is 'document'."
    )

```

---

## 3. Mandatory Output JSON Contract & FlowFile Attributes

Downstream NiFi `JoltTransformJSON` + `PutDatabaseRecord` processors insert directly into Cloudera Trino `"iceberg-base"."underwriting_docs".pdf_archive` and `form_extractions`. Column names and types MUST match 1:1:

* Format `ingested_at` / `extracted_at` as UTC ISO-8601 strings (`YYYY-MM-DDTHH:MM:SS.mmmZ`).
* Output FlowFile JSON structure:

```json
{
  "submission_id": "SUB-2026-8841",
  "doc_id": "8f14e45f-ea9b-4a12-9c3d-112233445566",
  "filename": "ACORD_125_Signed.pdf",
  "s3_key": "cre-intake/SUB-2026-8841/ACORD_125_Signed.pdf",
  "doc_type": "form",
  "doc_category": "acord_125",
  "form_name": "ACORD 125",
  "extraction_method": "mistral_ocr",
  "summary": "ACORD 125 commercial insurance application for Harbor Plaza LLC.",
  "page_count": 4,
  "ingested_at": "2026-12-11T19:15:00.123Z",
  "pages": [
    {
      "submission_id": "SUB-2026-8841",
      "doc_id": "8f14e45f-ea9b-4a12-9c3d-112233445566",
      "filename": "ACORD_125_Signed.pdf",
      "doc_type": "form",
      "doc_category": "acord_125",
      "extraction_method": "mistral_ocr",
      "page_index": 0,
      "markdown_content": "# ACORD 125 ...",
      "ingested_at": "2026-12-11T19:15:00.123Z"
    }
  ],
  "fields": [
    {
      "submission_id": "SUB-2026-8841",
      "doc_id": "8f14e45f-ea9b-4a12-9c3d-112233445566",
      "filename": "ACORD_125_Signed.pdf",
      "doc_category": "acord_125",
      "form_name": "ACORD 125",
      "extraction_method": "mistral_ocr",
      "page_number": 1,
      "field_label": "First Named Insured",
      "field_value": "Harbor Plaza LLC",
      "extracted_at": "2026-12-11T19:15:00.123Z"
    }
  ]
}

```

* Output FlowFile Attributes on `success`:
* `mime.type`: `"application/json"`
* `submission.id`: `<submission_id>`
* `doc.id`: `<doc_id>`
* `pdf.type`: `<doc_type>`
* `pdf.category`: `<doc_category>`
* `pdf.form_name`: `<form_name or "">`
* `pdf.extraction_method`: `<extraction_method>`
* `pdf.page_count`: `<str(len(pages))>`
* `pdf.field_count`: `<str(len(fields))>`



---

## 4. NiFi 2.x Packaging & Unit Test Requirements

1. Maintain valid NiFi 2.x Python API conventions:
* `class Java: implements = ["org.apache.nifi.python.processor.FlowFileTransform"]`
* `ProcessorDetails` declaring `version`, `description`, `tags`, and `dependencies = ["mistralai>=1.5.0", "pydantic>=2.0.0", "pypdf>=4.0.0"]`.
* Reuse the `Mistral` SDK client across invocations via `onScheduled`.


2. In `test_cre_mistral_ocr_classify.py`, stub `nifiapi` classes cleanly if `nifiapi` is not installed in local dev environments, and provide passing tests covering:
* S3 path parsing (`cre-intake/SUB-001/file.pdf`, `SUB-001/file.pdf`, and root `file.pdf`).
* Tier 1 (`pypdf_acroform`) zero-API-call extraction.
* Tier 2 (`pypdf_native_text`) prose classification AND automatic fallback to Tier 3 when `doc_type == "form"`.
* Tier 3 (`mistral_ocr`) single-call (`<= 8` pages) vs. two-call (`> 8` pages) execution.
* File > 50 MB immediate failure routing.



```

---

```