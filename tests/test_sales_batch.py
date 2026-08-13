import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from pipelines.sales_batch import ParseSale, format_result, to_store_revenue


def test_sales_transforms():
    rows = [
        "o-1,2026-08-10T09:01:00Z,Sydney,keyboard,2,10.00",
        "o-2,2026-08-10T09:02:00Z,Sydney,mouse,1,5.00",
    ]
    with TestPipeline() as pipeline:
        actual = (
            pipeline
            | beam.Create(rows)
            | beam.ParDo(ParseSale())
            | beam.Map(to_store_revenue)
            | beam.CombinePerKey(sum)
            | beam.Map(format_result)
        )
        assert_that(actual, equal_to(['{"store": "Sydney", "revenue": 25.0}']))


def test_blank_rows_are_ignored():
    rows = [
        "",
        "   ",
        "o-1,2026-08-10T09:01:00Z,Sydney,keyboard,2,10.00",
    ]
    with TestPipeline() as pipeline:
        actual = pipeline | beam.Create(rows) | beam.ParDo(ParseSale())
        assert_that(
            actual,
            equal_to([
                {
                    "order_id": "o-1",
                    "event_time": "2026-08-10T09:01:00Z",
                    "store": "Sydney",
                    "product": "keyboard",
                    "quantity": 2,
                    "unit_price": 10.0,
                }
            ]),
        )
