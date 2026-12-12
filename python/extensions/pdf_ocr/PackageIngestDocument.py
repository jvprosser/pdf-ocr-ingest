from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult

from pdf_text import build_ingest_document, flowfile_bytes


class PackageIngestDocument(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.0.0"
        description = (
            "Wraps extracted or OCR text in a JSON document and sets the filename to a .json name. "
            "Requires the pdf.extraction.method attribute set by Detect PDF Text or OCR PDF."
        )
        tags = ["pdf", "ocr", "json", "ingest", "cloudera"]

    def __init__(self, **kwargs):
        pass

    def transform(self, context, flowfile):
        try:
            text = flowfile_bytes(flowfile.getContentsAsBytes()).decode("utf-8")
            body, output_name = build_ingest_document(text, flowfile.getAttributes())
            return FlowFileTransformResult(
                relationship="success",
                contents=body,
                attributes={
                    "filename": output_name,
                    "mime.type": "application/json",
                },
            )
        except Exception as exc:
            return _failure(self, exc)


def _failure(processor, exc):
    processor.logger.error("PackageIngestDocument failed: " + str(exc))
    return FlowFileTransformResult(relationship="failure", attributes={"pdf.ocr.error": str(exc)})
