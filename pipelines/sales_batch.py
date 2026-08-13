"""First Beam lab: aggregate sales revenue by store."""

import argparse
import csv
import json
from typing import Iterable

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions


class ParseSale(beam.DoFn):
    """Turn one CSV row into a validated sale record."""

    def process(self, line: str) -> Iterable[dict]:
        # Text sources can contain blank lines. A DictReader has no record to
        # return for an empty line, so ignore it before calling next().
        if not line.strip():
            return

        row = next(csv.DictReader(
            [line],
            fieldnames=["order_id", "event_time", "store", "product", "quantity", "unit_price"],
        ))
        yield {
            **row,
            "quantity": int(row["quantity"]),
            "unit_price": float(row["unit_price"]),
        }


def to_store_revenue(sale: dict) -> tuple[str, float]:
    return sale["store"], sale["quantity"] * sale["unit_price"]


def format_result(item: tuple[str, float]) -> str:
    store, revenue = item
    return json.dumps({"store": store, "revenue": round(revenue, 2)})


def build_pipeline(pipeline: beam.Pipeline, input_path: str, output_path: str) -> None:
    (
        pipeline
        | "Read CSV" >> beam.io.ReadFromText(input_path, skip_header_lines=1)
        | "Parse sales" >> beam.ParDo(ParseSale())
        | "Calculate revenue" >> beam.Map(to_store_revenue)
        | "Sum per store" >> beam.CombinePerKey(sum)
        | "Format JSON" >> beam.Map(format_result)
        | "Write output" >> beam.io.WriteToText(output_path)
    )


def run(argv=None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    known_args, beam_args = parser.parse_known_args(argv)
    options = PipelineOptions(beam_args)
    with beam.Pipeline(options=options) as pipeline:
        build_pipeline(pipeline, known_args.input, known_args.output)


if __name__ == "__main__":
    run()
