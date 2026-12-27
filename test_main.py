from unittest import TestCase
from unittest.mock import Mock, patch

from main import GCPEntityExtractor


class ExtractionTest(TestCase):
    @patch("main.BYTE_LIMIT", 12)
    def test_batch_sizes_and_offsets(self):
        for pages in (
            ["abcde", "fghij"],  # Separators push the batch over the limit.
            ["abcdefghij"],  # Exactly 12 bytes including the separator.
            ["first", "世界😀" * 5, "last"],
            ["a long page with spaces"],
        ):
            with self.subTest(pages=pages):
                document = Mock()
                document.get_json_text.return_value = {
                    "pages": [
                        {"page": i, "contents": text} for i, text in enumerate(pages)
                    ]
                }
                extractor = Mock(spec=GCPEntityExtractor)
                extractor.extract_entities_text.return_value = []
                GCPEntityExtractor.extract_entities(extractor, document)

                combined = ""
                for call in extractor.extract_entities_text.call_args_list:
                    text, offset = call.args
                    self.assertTrue(text)
                    self.assertLessEqual(len(text.encode("utf8")), 12)
                    self.assertEqual(offset, len(combined))
                    combined += text

                self.assertEqual(combined, "".join(page + "\n\n" for page in pages))
                page_map = [0]
                for page in pages:
                    page_map.append(page_map[-1] + len(page) + 2)
                extractor.create_entity_occurrences.assert_called_once_with(
                    [], document, page_map
                )
