"""Pipeline Silver para ventas omnicanal de Super-Market.

El pipeline es idempotente: antes de cada ejecucion limpia los archivos de
salida y trunca la tabla raw_silver. Adicionalmente, la carga a Postgres usa
UPSERT por transaction_id para evitar duplicados si un registro se procesa mas
de una vez dentro del mismo lote.
"""

import csv
import os
from datetime import datetime, timezone
from pathlib import Path

import apache_beam as beam
import pyarrow as pa
import psycopg2
from apache_beam import pvalue
from psycopg2 import sql
from psycopg2.extras import Json


REJECTED_TAG = "rejected"
RAW_SILVER_TABLE = os.getenv("RAW_SILVER_TABLE", "raw_silver")
SALES_INPUT_PATH = "data/sales_data.csv"
STATUS_INPUT_PATH = "data/status_logs.csv"
REJECTED_OUTPUT_PREFIX = "data/rejected_sales"
SILVER_OUTPUT_PREFIX = "data/silver_layer"

POSTGRES_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "supermarket_gold"),
    "user": os.getenv("POSTGRES_USER", "airflow"),
    "password": os.getenv("POSTGRES_PASSWORD", "airflow"),
}


def parse_csv_line(raw_line):
    """Parsea una linea CSV y retorna sus columnas."""
    return next(csv.reader([raw_line]))


class ValidateSales(beam.DoFn):
    """Valida registros de ventas y separa errores por Side Output."""

    def process(self, raw_sale):
        try:
            fields = parse_csv_line(raw_sale)
            if len(fields) != 5:
                yield pvalue.TaggedOutput(
                    REJECTED_TAG,
                    f"{raw_sale},Formato invalido",
                )
                return

            transaction_id, store_id, sku, amount_text, currency = fields

            if not transaction_id or not store_id or not sku:
                yield pvalue.TaggedOutput(
                    REJECTED_TAG,
                    f"{raw_sale},Nulos en campos criticos",
                )
                return

            try:
                amount = float(amount_text)
                if amount <= 0:
                    raise ValueError("Monto no positivo")
            except ValueError:
                yield pvalue.TaggedOutput(
                    REJECTED_TAG,
                    f"{raw_sale},VALIDATION_ERROR,Anomalia financiera en amount",
                )
                return

            valid_currencies = {"CLP", "PEN", "ARS"}
            if currency not in valid_currencies:
                yield pvalue.TaggedOutput(
                    REJECTED_TAG,
                    f"{raw_sale},Moneda no permitida",
                )
                return

            yield (
                transaction_id,
                {
                    "store": store_id,
                    "amount": amount,
                    "currency": currency,
                },
            )
        except Exception as error:
            yield pvalue.TaggedOutput(
                REJECTED_TAG,
                f"{raw_sale},Error inesperado: {error}",
            )


class ValidateStatus(beam.DoFn):
    """Valida logs de estado y separa registros invalidos."""

    def process(self, raw_status):
        fields = parse_csv_line(raw_status)

        if len(fields) != 3:
            yield pvalue.TaggedOutput(
                REJECTED_TAG,
                f"{raw_status},Formato invalido",
            )
            return

        transaction_id, status, status_date = fields

        if not transaction_id or not status:
            yield pvalue.TaggedOutput(
                REJECTED_TAG,
                f"{raw_status},Campos nulos",
            )
            return

        valid_statuses = {"CREATED", "PENDING", "COMPLETED", "REFUNDED"}
        if status not in valid_statuses:
            yield pvalue.TaggedOutput(
                REJECTED_TAG,
                f"{raw_status},Estado no permitido",
            )
            return

        try:
            datetime.strptime(status_date, "%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            yield pvalue.TaggedOutput(
                REJECTED_TAG,
                f"{raw_status},Fecha invalida",
            )
            return

        yield (
            transaction_id,
            {
                "status": status,
                "date": status_date,
            },
        )


class BuildNestedRecord(beam.DoFn):
    """Construye registros Silver anidados desde ventas y estados."""

    def __init__(self, batch_id):
        self.batch_id = batch_id

    def process(self, grouped_element):
        transaction_id, grouped_data = grouped_element
        sales = grouped_data["sales"]
        statuses = grouped_data["statuses"]

        if not sales:
            return

        if len(sales) > 1:
            yield pvalue.TaggedOutput(
                REJECTED_TAG,
                f"{transaction_id},Venta duplicada en el Join",
            )
            return

        sale = sales[0]
        status_history = self._build_status_history(statuses)

        yield {
            "id": transaction_id,
            "store": sale["store"],
            "financials": {
                "raw_amount": sale["amount"],
                "currency": sale["currency"],
            },
            "status_history": status_history,
            "metadata": {
                "processed_at": datetime.now(timezone.utc),
                "batch_id": self.batch_id,
            },
        }

    @staticmethod
    def _build_status_history(statuses):
        """Elimina estados repetidos y los ordena cronologicamente."""
        status_history = []
        seen_statuses = set()

        for status_record in statuses:
            status_key = (status_record["status"], status_record["date"])
            if status_key in seen_statuses:
                continue

            seen_statuses.add(status_key)
            status_datetime = datetime.strptime(
                status_record["date"],
                "%Y-%m-%dT%H:%M:%SZ",
            )
            status_history.append(
                {
                    "status": status_record["status"],
                    "date": status_datetime,
                }
            )

        return sorted(status_history, key=lambda item: item["date"])


class WriteRawSilverToPostgres(beam.DoFn):
    """Inserta registros Silver en Postgres usando UPSERT idempotente."""

    def __init__(self, postgres_config, table_name):
        self.postgres_config = postgres_config
        self.table_name = table_name
        self.connection = None

    def setup(self):
        self.connection = psycopg2.connect(**self.postgres_config)
        self.connection.autocommit = False

    def process(self, silver_record):
        status_history = [
            {
                "status": status_item["status"],
                "date": status_item["date"].isoformat(),
            }
            for status_item in silver_record["status_history"]
        ]

        with self.connection.cursor() as cursor:
            cursor.execute(
                sql.SQL(
                    """
                    INSERT INTO {table} (
                        transaction_id,
                        store_id,
                        raw_amount,
                        currency_code,
                        status_history,
                        processed_at,
                        batch_id
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (transaction_id) DO UPDATE SET
                        store_id = EXCLUDED.store_id,
                        raw_amount = EXCLUDED.raw_amount,
                        currency_code = EXCLUDED.currency_code,
                        status_history = EXCLUDED.status_history,
                        processed_at = EXCLUDED.processed_at,
                        batch_id = EXCLUDED.batch_id
                    """
                ).format(table=sql.Identifier(self.table_name)),
                (
                    silver_record["id"],
                    silver_record["store"],
                    silver_record["financials"]["raw_amount"],
                    silver_record["financials"]["currency"],
                    Json(status_history),
                    silver_record["metadata"]["processed_at"],
                    silver_record["metadata"]["batch_id"],
                ),
            )
        self.connection.commit()
        yield silver_record

    def teardown(self):
        if self.connection:
            self.connection.close()


def prepare_raw_silver_table():
    """Crea y limpia raw_silver para garantizar ejecuciones idempotentes."""
    with psycopg2.connect(**POSTGRES_CONFIG) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                sql.SQL(
                    """
                    CREATE TABLE IF NOT EXISTS {table} (
                        transaction_id TEXT PRIMARY KEY,
                        store_id TEXT NOT NULL,
                        raw_amount NUMERIC NOT NULL,
                        currency_code TEXT NOT NULL,
                        status_history JSONB NOT NULL,
                        processed_at TIMESTAMPTZ NOT NULL,
                        batch_id TEXT NOT NULL
                    )
                    """
                ).format(table=sql.Identifier(RAW_SILVER_TABLE))
            )
            cursor.execute(
                sql.SQL("TRUNCATE TABLE {}").format(
                    sql.Identifier(RAW_SILVER_TABLE)
                )
            )


def cleanup_previous_outputs():
    """Elimina salidas previas para que Beam pueda reescribirlas."""
    data_dir = Path("data")
    output_patterns = ("silver_layer*.parquet", "rejected_sales*.csv")

    for output_pattern in output_patterns:
        for output_file in data_dir.glob(output_pattern):
            output_file.unlink()


def build_parquet_schema():
    """Retorna el schema Parquet de la capa Silver."""
    return pa.schema(
        [
            ("id", pa.utf8()),
            ("store", pa.utf8()),
            (
                "financials",
                pa.struct(
                    [
                        ("raw_amount", pa.float64()),
                        ("currency", pa.utf8()),
                    ]
                ),
            ),
            (
                "status_history",
                pa.list_(
                    pa.struct(
                        [
                            ("status", pa.utf8()),
                            ("date", pa.timestamp("us")),
                        ]
                    )
                ),
            ),
            (
                "metadata",
                pa.struct(
                    [
                        ("processed_at", pa.timestamp("us")),
                        ("batch_id", pa.utf8()),
                    ]
                ),
            ),
        ]
    )


def run():
    """Ejecuta lectura, validacion, join, salida Silver y carga Postgres."""
    current_batch_id = datetime.now(timezone.utc).strftime(
        "BATCH_%Y%m%d_%H%M%S"
    )
    cleanup_previous_outputs()
    prepare_raw_silver_table()

    with beam.Pipeline() as pipeline:
        raw_sales = pipeline | "Leer Ventas" >> beam.io.ReadFromText(
            SALES_INPUT_PATH,
            skip_header_lines=1,
        )
        raw_status = pipeline | "Leer Status" >> beam.io.ReadFromText(
            STATUS_INPUT_PATH,
            skip_header_lines=1,
        )

        valid_sales, rejected_sales = (
            raw_sales
            | "Validar Ventas"
            >> beam.ParDo(ValidateSales()).with_outputs(
                REJECTED_TAG,
                main="valid_sales",
            )
        )

        valid_status, rejected_status = (
            raw_status
            | "Validar Status"
            >> beam.ParDo(ValidateStatus()).with_outputs(
                REJECTED_TAG,
                main="valid_status",
            )
        )

        valid_silver, rejected_silver = (
            {"sales": valid_sales, "statuses": valid_status}
            | "CoGroupByKey" >> beam.CoGroupByKey()
            | "Construir Registro Silver"
            >> beam.ParDo(BuildNestedRecord(current_batch_id)).with_outputs(
                REJECTED_TAG,
                main="valid_silver",
            )
        )

        postgres_loaded = (
            valid_silver
            | "Cargar Raw Silver a Postgres"
            >> beam.ParDo(
                WriteRawSilverToPostgres(POSTGRES_CONFIG, RAW_SILVER_TABLE)
            )
        )

        (
            (rejected_sales, rejected_status, rejected_silver)
            | "Unir Rechazados" >> beam.Flatten()
            | "Escribir Rechazados"
            >> beam.io.WriteToText(
                REJECTED_OUTPUT_PREFIX,
                file_name_suffix=".csv",
                shard_name_template="",
                header="original_row,reason",
            )
        )

        (
            postgres_loaded
            | "Escribir Parquet"
            >> beam.io.WriteToParquet(
                SILVER_OUTPUT_PREFIX,
                schema=build_parquet_schema(),
                codec="snappy",
                shard_name_template="",
                file_name_suffix=".parquet",
            )
        )


if __name__ == "__main__":
    run()