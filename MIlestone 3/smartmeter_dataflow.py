import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import argparse
import json


class ConvertDoFn(beam.DoFn):
    def process(self, element):

        pressure = element.get("pressure")
        temperature = element.get("temperature")

        # Convert units
        pressure_psi = pressure / 6.895
        temperature_f = temperature * 1.8 + 32

        element["pressure"] = pressure_psi
        element["temperature"] = temperature_f
        element["pressure_unit"] = "psi"
        element["temperature_unit"] = "F"

        yield element


def run():
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', required=True)
    parser.add_argument('--output', required=True)

    known_args, pipeline_args = parser.parse_known_args()

    options = PipelineOptions(
        pipeline_args,
        streaming=True,
        save_main_session=True
    )

    with beam.Pipeline(options=options) as p:

        (
            p
            | "ReadFromPubSub" >> beam.io.ReadFromPubSub(
                topic=known_args.input
            )

            | "Decode" >> beam.Map(lambda x: x.decode("utf-8"))
            | "ToJSON" >> beam.Map(json.loads)

            # 🔹 FILTER OUT RECORDS WITH NONE
            | "FilterMissingValues" >> beam.Filter(
                lambda x: x.get("pressure") is not None
                          and x.get("temperature") is not None
            )

            # 🔹 CONVERT UNITS
            | "ConvertUnits" >> beam.ParDo(ConvertDoFn())

            | "ToString" >> beam.Map(json.dumps)
            | "ToBytes" >> beam.Map(lambda x: x.encode("utf-8"))

            | "WriteToPubSub" >> beam.io.WriteToPubSub(
                topic=known_args.output
            )
        )


if __name__ == "__main__":
    run()
