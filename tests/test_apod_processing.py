import unittest

from include.apod_processing import record_to_dataframe, transform_apod_payload


class ApodProcessingTests(unittest.TestCase):
    def setUp(self):
        self.payload = {
            "date": "2024-01-15",
            "title": "Nebula",
            "media_type": "image",
            "url": "https://example.com/nebula.jpg",
            "hdurl": "https://example.com/nebula_hd.jpg",
            "explanation": "A colorful nebula",
            "service_version": "v1",
        }

    def test_transform_payload_returns_expected_fields(self):
        record = transform_apod_payload(self.payload)
        self.assertEqual(record["apod_date"], "2024-01-15")
        self.assertEqual(record["title"], "Nebula")
        self.assertEqual(record["media_type"], "image")
        self.assertEqual(record["url"], "https://example.com/nebula.jpg")
        self.assertEqual(record["hdurl"], "https://example.com/nebula_hd.jpg")
        self.assertEqual(record["explanation"], "A colorful nebula")
        self.assertEqual(record["service_version"], "v1")

    def test_record_to_dataframe_has_single_row(self):
        record = transform_apod_payload(self.payload)
        df = record_to_dataframe(record)
        self.assertEqual(len(df), 1)
        self.assertEqual(df.loc[0, "apod_date"], "2024-01-15")

    def test_transform_raises_for_missing_date(self):
        with self.assertRaises(ValueError):
            transform_apod_payload({"title": "Missing date"})


if __name__ == "__main__":
    unittest.main()
