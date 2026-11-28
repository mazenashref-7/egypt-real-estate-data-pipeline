import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession

from fabric import lakehouse_job


class LakehousePipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp_dir = tempfile.TemporaryDirectory()
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("lakehouse-pipeline-test")
            .config("spark.ui.enabled", "false")
            .config(
                "spark.sql.warehouse.dir",
                str(Path(cls.temp_dir.name) / "warehouse"),
            )
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temp_dir.cleanup()

    def test_batch_pipeline_builds_gold_tables(self):
        listings_columns = {
            "listing_id": "listing-1",
            "internal_id": "12.0",
            "category": "Residential",
            "listing_type": "buy",
            "detail_url": "https://example.test/listing-1",
            "property_type": "Apartment",
            "offering_type": "Residential For Sale",
            "completion_status": "ready",
            "title": "Test listing",
            "price_egp": "1,000,000",
            "price_period": "one_time",
            "price_currency": "EGP",
            "location_full": "Cairo",
            "city": "Cairo",
            "town": "New Cairo",
            "district": "District 1",
            "subdistrict": "Zone A",
            "lat": "30.0",
            "lon": "31.0",
            "bedrooms": "2",
            "bathrooms": "1",
            "area_value": "100",
            "area_unit": "sqm",
            "furnished": "no",
            "listing_level": "standard",
            "is_premium": "false",
            "is_verified": "true",
            "is_featured": "false",
            "is_new_construction": "false",
            "is_direct_from_dev": "false",
            "is_exclusive": "false",
            "listed_date": "2025-01-15",
            "images_count": "2",
            "has_view_360": "false",
            "video_url": "",
            "reference": "listing-1",
            "rera": "",
            "description": "Fixture record",
            "amenities": "Balcony | Security",
            "payment_method": "cash",
            "agent_id": "agent-1",
            "agent_name": "Test Agent",
            "agent_email": "agent@example.test",
            "agent_is_super": "false",
            "agent_languages": "English",
            "broker_id": "broker-1",
            "broker_name": "Test Broker",
            "broker_email": "broker@example.test",
            "broker_phone": "+201000000001",
            "contact_phone": "+201000000002",
            "contact_whatsapp": "+201000000003",
            "contact_email": "contact@example.test",
            "scraped_at": "2025-01-16T10:00:00Z",
        }
        older_row = dict(listings_columns)
        older_row["price_egp"] = "900000"
        older_row["scraped_at"] = "2025-01-15T10:00:00Z"
        input_rows = {
            "propertyfinder.csv": [older_row, dict(older_row)],
            "listings.csv": [listings_columns],
            "egypt_real_estate_listings.csv": [
                {
                    "url": "https://example.test/legacy-1",
                    "price": "2500000",
                    "description": "legacy",
                    "location": "Cairo",
                    "type": "Apartment",
                    "size": "120",
                    "bedrooms": "2",
                    "bathrooms": "1",
                    "available_from": "15 Jan 2025",
                    "payment_method": "cash",
                    "down_payment": "100000",
                }
            ],
            "usd_egp_monthly_2021_2026.csv": [
                {"year_month": "2025-01", "usd_egp": "50"}
            ],
            "egypt_inflation_monthly_2021_2026.csv": [
                {
                    "year_month": "2025-01",
                    "urban_annual_pct": "24.0",
                    "urban_mom_pct": "1.5",
                    "national_annual_pct": "23.2",
                    "core_annual_pct": "22.6",
                }
            ],
            "egypt_locations.csv": [
                {
                    "city_id": "1",
                    "city_ar": "القاهرة",
                    "city_en": "cairo",
                    "governorate_code": "ca",
                    "governorate_id": "1",
                    "governorate_ar": "القاهرة",
                    "governorate_en": "cairo",
                }
            ],
        }

        def read_fixture(_spark, path):
            file_name = path.rsplit("/", 1)[-1]
            return self.spark.createDataFrame(input_rows[file_name])

        def publish_as_view(df, table_name):
            df.createOrReplaceTempView(table_name)

        with (
            patch.object(lakehouse_job, "_read_csv", side_effect=read_fixture),
            patch.object(lakehouse_job, "_write_table", side_effect=publish_as_view),
        ):
            lakehouse_job.run_pipeline(self.spark, "fixture")
            self.assertEqual(
                self.spark.table("bronze_raw_propertyfinder").count(), 2
            )
            self.assertEqual(
                self.spark.table("gold_fact_listing").count(), 1
            )
            fact = self.spark.table("gold_fact_listing").first()
            self.assertEqual(
                fact["price_egp"],
                1000000.0,
            )
            self.assertEqual(fact["price_usd"], 20000.0)
            self.assertNotIn(
                "agent_email",
                self.spark.table("gold_dim_agent").columns,
            )
            self.assertIn(
                "agent_email",
                self.spark.table("silver_agent").columns,
            )


if __name__ == "__main__":
    unittest.main()
