# PDF OCR Ingest

Cloudera Flow Management 4 (Apache NiFi 2) flow that ingests PDFs. Each file keeps its embedded text layer when that layer is long enough. Scanned pages go through Tesseract. Every file leaves the flow as one JSON document.

The custom processors are NiFi 2 Python processors (`FlowFileTransform`). They are not `ExecuteScript` scripts. NiFi 2 removed Python from the scripted processors.

## Flow

`List PDF` watches a landing directory and `Fetch PDF` reads each file.

`Detect PDF Text` reads the PDF text layer:

- `text` means the layer has at least `minimum.text.characters` non-whitespace characters. The FlowFile content becomes that text.
- `needs_ocr` means the layer is too short. The FlowFile content stays the original PDF and goes to `OCR PDF`.
- `failure` means the PDF could not be read.

`OCR PDF` renders each page with pypdfium2 and reads it with Tesseract. `Package Ingest Document` wraps either path in JSON and renames the FlowFile to `*.json`. `Put JSON` writes that file. Failures from fetch, detect, OCR, and packaging go to `Put Failure`, and anything that cannot be written there is logged by `Log Failure`.

Source PDFs stay in the landing directory. `Fetch PDF` uses completion strategy `None`.

## JSON document

```json
{
  "filename": "claim.pdf",
  "absolute_path": "/tmp/pdf-ocr/incoming/claim.pdf",
  "extraction_method": "text-layer",
  "page_count": 2,
  "character_count": 840,
  "text": "..."
}
```

`extraction_method` is `text-layer` or `ocr`. `character_count` counts characters that are not whitespace.

## Parameters

The flow definition imports a parameter context named `pdf-ocr-ingest`.

| Parameter | Default | Used by |
| --- | --- | --- |
| `input.directory` | `/tmp/pdf-ocr/incoming` | List PDF |
| `output.directory` | `/tmp/pdf-ocr/json` | Put JSON |
| `failure.directory` | `/tmp/pdf-ocr/failure` | Put Failure |
| `minimum.text.characters` | `20` | Detect PDF Text |
| `ocr.language` | `eng` | OCR PDF |
| `render.dpi` | `200` | OCR PDF |
| `tesseract.command` | `tesseract` | OCR PDF |

`List PDF` runs on the primary node and only lists the top directory. Its file filter is `(?i).*\.pdf`, and it waits until a file is 5 seconds old so a copy still in progress is left for the next listing. Listing uses timestamp tracking, so a file copied in with an older modification time is not listed again. Give that file a new modification time or reset the processor state.

## Deploy on Cloudera NiFi 2

The NiFi hosts need:

- Python 3.10, 3.11, or 3.12
- `tesseract` on the NiFi process PATH, plus the language data for `ocr.language` (`tesseract --list-langs` should include `eng`)
- outbound access to PyPI the first time the processors start, unless the dependencies are already installed into the processor environments

In `nifi.properties` (Cloudera Manager safety valve on Flow Management clusters):

```
nifi.python.command=/usr/bin/python3.11
nifi.python.extensions.source.directory.pdf-ocr-ingest=/opt/nifi/python/extensions
```

Copy `python/extensions/pdf_ocr` to that extensions directory so the path is `/opt/nifi/python/extensions/pdf_ocr`. Restart NiFi. The first time a processor is scheduled, NiFi creates a virtualenv and installs `python/extensions/pdf_ocr/requirements.txt`. That can take a few minutes.

Import `flow/pdf-ocr-ingest.json` by dragging it onto the canvas, or upload it as a process group. In Cloudera DataFlow, import the same file as a flow definition.

`List PDF`, `Fetch PDF`, `Put JSON`, `Put Failure`, and `Log Failure` use the standard NiFi 2 NARs. The definition records bundle version `2.4.0`. On a cluster that has one version of those NARs, NiFi binds the installed version. If a processor is ghosted, change its version to the installed NAR.

`Detect PDF Text`, `OCR PDF`, and `Package Ingest Document` are the Python processors. Their bundle must stay `org.apache.nifi:python-extensions:1.0.0`, which is the version in each processor's `ProcessorDetails`. NiFi registers source-directory Python processors under that bundle coordinate.

Create the three directories and make sure the NiFi user can read the input directory and write the other two. Then start the process group.

To send the JSON somewhere else, replace `Put JSON` with `PutHDFS` or `PutS3Object` and keep the `success` connection from `Package Ingest Document`.

## Processors

| Canvas name | Python class | Relationships |
| --- | --- | --- |
| Detect PDF Text | `DetectPdfText` | `text`, `needs_ocr`, `failure` |
| OCR PDF | `OcrPdf` | `success`, `failure` |
| Package Ingest Document | `PackageIngestDocument` | `success`, `failure` |

NiFi also adds `original` on each processor. The flow auto-terminates `original`.

## Tests

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
pytest
```

The OCR test runs only when `tesseract` is on `PATH` and a TrueType font is available.
