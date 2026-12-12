from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import ExpressionLanguageScope, PropertyDescriptor
from nifiapi.relationship import Relationship

from pdf_text import (
    character_count,
    extract_text_layer,
    flowfile_bytes,
    needs_ocr,
    parse_int,
)


class DetectPdfText(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.0.0"
        description = (
            "Reads a PDF and routes it to text when the embedded text layer has enough characters. "
            "Otherwise the original PDF is routed to needs_ocr."
        )
        tags = ["pdf", "ocr", "text", "ingest", "cloudera"]

    def __init__(self, **kwargs):
        self.minimum_characters = PropertyDescriptor(
            name="Minimum Text Characters",
            description=(
                "Route to needs_ocr when the text layer has fewer non-whitespace characters than this. "
                "Use 0 to keep every PDF on the text path."
            ),
            required=True,
            default_value="20",
            expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
        )

    def getPropertyDescriptors(self):
        return [self.minimum_characters]

    def getRelationships(self):
        return [
            Relationship(
                name="text",
                description="The PDF text layer was long enough. FlowFile content is the extracted text.",
            ),
            Relationship(
                name="needs_ocr",
                description="The PDF needs OCR. FlowFile content is still the original PDF.",
            ),
        ]

    def transform(self, context, flowfile):
        try:
            pdf_bytes = flowfile_bytes(flowfile.getContentsAsBytes())
            minimum = parse_int(
                _property(context, flowfile, self.minimum_characters.name),
                self.minimum_characters.name,
                default=20,
                minimum=0,
            )
            text, page_count = extract_text_layer(pdf_bytes)
            count = character_count(text)
            attributes = {
                "pdf.page.count": str(page_count),
                "pdf.character.count": str(count),
            }
            if needs_ocr(text, minimum):
                attributes["pdf.extraction.method"] = "needs-ocr"
                return FlowFileTransformResult(relationship="needs_ocr", attributes=attributes)

            attributes["pdf.extraction.method"] = "text-layer"
            attributes["mime.type"] = "text/plain"
            return FlowFileTransformResult(relationship="text", contents=text, attributes=attributes)
        except Exception as exc:
            return _failure(self, exc)


def _property(context, flowfile, name):
    return context.getProperty(name).evaluateAttributeExpressions(flowfile).getValue()


def _failure(processor, exc):
    processor.logger.error("DetectPdfText failed: " + str(exc))
    return FlowFileTransformResult(relationship="failure", attributes={"pdf.ocr.error": str(exc)})
