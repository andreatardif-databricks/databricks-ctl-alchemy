import unittest
from unittest.mock import MagicMock, patch

from pipeline_framework.reader.readers.alchemer_reader import AlchemerAPIReader


class TestAlchemerAPIReader(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Create a mock Spark object
        cls.spark = MagicMock()

    def setUp(self):
        self.mock_config = MagicMock()
        self.mock_api_config = MagicMock()
        self.mock_config.api_config = self.mock_api_config
        self.mock_config.spark = self.spark
        self.mock_api_config.api_scope = "test_scope"
        self.mock_api_config.api_base_url = "https://apio.alchemer.com/v5/survey"
        self.mock_api_config.api_token = "mock_token"  # noqa: S105
        self.mock_config.alchemer_entity = "survey"
        self.mock_config.max_calls = 200
        self.mock_config.schemas = {
            "survey": "survey_id STRING, title STRING, status STRING, created_on STRING, modified_on STRING, stat_complete INT, stat_partial INT, stat_test INT, stat_deleted INT, stat_disqualified INT, load_ts TIMESTAMP"
        }

        # Use class-level patching or wrap initialization
        with patch(
            "pipeline_framework.reader.readers.alchemer_reader.DBUtils"
        ) as mock_dbutils:
            mock_dbutils.return_value.secrets.get.return_value = "mock_secret"
            self.reader = AlchemerAPIReader(self.mock_config)

    def test_initialization_config(self):
        self.assertEqual(self.reader.api_scope, "test_scope")
        self.assertEqual(self.reader.entity, "survey")

    @patch("pipeline_framework.reader.readers.alchemer_reader.requests.get")
    def test_read_survey_schema(self, mock_get):
        # 1. Setup Mock API Response (Keep as you had it)
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "data": {
                "id": "12345",
                "title": "Test Survey",
                "statistics": {"Complete": 10},
            }
        }
        mock_get.return_value = mock_response

        # 2. Setup Mock Streaming DataFrame
        mock_streaming_df = MagicMock()
        mock_streaming_df.columns = ["survey_id", "title", "status"]
        mock_streaming_df.count.return_value = 1

        # 3. Mock the chained Spark call
        # self.spark.readStream.format(...).option(...).load(...)
        (
            self.spark.readStream.format.return_value.option.return_value.load.return_value
        ) = mock_streaming_df

        # 4. Execute
        df = self.reader.read()

        # 5. Verify
        self.assertIn("survey_id", df.columns)
        self.assertEqual(df.count(), 1)

    @patch("pipeline_framework.reader.readers.alchemer_reader.DBUtils")
    def test_missing_entity_raises_error(self, mock_dbutils):
        # Must patch DBUtils here too because AlchemerAPIReader calls it in __init__
        mock_dbutils.return_value.secrets.get.return_value = "mock_secret"
        self.mock_config.alchemer_entity = None
        with self.assertRaises(ValueError):
            AlchemerAPIReader(self.mock_config)
