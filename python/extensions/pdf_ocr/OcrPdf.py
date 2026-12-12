from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import ExpressionLanguageScope, PropertyDescriptor

from pdf_text import character_count, flowfile_bytes, ocr_pdf, parse_int


class OcrPdf(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.0.0"
        description = (
            "Renders a PDF and reads it with Tesseract. The FlowFile content is replaced with the recognized text. "
            "The tesseract binary must be installed on the NiFi host."
        )
        tags = ["pdf", "ocr", "tesseract", "ingest", "cloudera"]

    def __init__(self, **kwargs):
        self.language = PropertyDescriptor(
            name="OCR Language",
            description="Tesseract language code, for example eng or eng+spa. The language data must be installed on the host.",
            required=True,
            default_value="eng",
            expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
        )
        self.dpi = PropertyDescriptor(
            name="Render DPI",
            description="Resolution used when rendering each PDF page before OCR. Higher values are slower and more accurate.",
            required=True,
            default_value="200",
            expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
        )
        self.tesseract_command = PropertyDescriptor(
            name="Tesseract Command",
            description="Executable used to run Tesseract. Use an absolute path when the NiFi service PATH does not include tesseract.",
            required=True,
            default_value="tesseract",
            expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
        )

    def getPropertyDescriptors(self):
        return [self.language, self.dpi, self.tesseract_command]

    def transform(self, context, flowfile):
        try:
            pdf_bytes = flowfile_bytes(flowfile.getContentsAsBytes())
            language = _property(context, flowfile, self.language.name) or "eng"
            dpi = parse_int(
                _property(context, flowfile, self.dpi.name),
                self.dpi.name,
                default=200,
                minimum=72,
                maximum=600,
            )
            command = _property(context, flowfile, self.tesseract_command.name) or "tesseract"
            text, page_count = ocr_pdf(pdf_bytes, language, dpi, command)
            return FlowFileTransformResult(
                relationship="success",
                contents=text,
                attributes={
                    "pdf.extraction.method": "ocr",
                    "pdf.page.count": str(page_count),
                    "pdf.character.count": str(character_count(text)),
                    "pdf.ocr.language": language.strip(),
                    "mime.type": "text/plain",
                },
            )
        except Exception as exc:
            return _failure(self, exc)


def _property(context, flowfile, name):
    return context.getProperty(name).evaluateAttributeExpressions(flowfile).getValue()


def _failure(processor, exc):
    processor.logger.error("OcrPdf failed: " + str(exc))
    return FlowFileTransformResult(relationship="failure", attributes={"pdf.ocr.error": str(exc)})
