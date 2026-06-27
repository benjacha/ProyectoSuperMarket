"""Imprime un resumen de las tablas Postgres generadas por el pipeline."""

import os

import psycopg2


QUERIES = [
    (
        "Tablas disponibles",
        """
        SELECT schemaname, tablename
        FROM pg_tables
        WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
        ORDER BY schemaname, tablename
        """,
    ),
    ("Filas en raw_silver", "SELECT COUNT(*) AS raw_silver_rows FROM raw_silver"),
    ("Filas en fct_sales", "SELECT COUNT(*) AS fct_sales_rows FROM fct_sales"),
    (
        "Resumen fct_sales_daily",
        """
        SELECT store_id, sale_date, total_sales_usd, ticket_promedio_usd, total_transactions
        FROM fct_sales_daily
        ORDER BY store_id
        """,
    ),
]


def get_connection():
    """Abre una conexion a la base analitica supermarket_gold."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "supermarket_gold"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=os.getenv("POSTGRES_PASSWORD", "airflow"),
    )


def print_rows(title, columns, rows):
    """Imprime filas como una tabla simple de consola."""
    print(f"\n== {title} ==")
    print(" | ".join(columns))
    print("-" * max(20, len(" | ".join(columns))))

    if not rows:
        print("(sin filas)")
        return

    for row in rows:
        print(" | ".join(str(value) for value in row))


def main():
    """Ejecuta las consultas de validacion e imprime sus resultados."""
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            for title, query in QUERIES:
                cursor.execute(query)
                rows = cursor.fetchall()
                columns = [desc[0] for desc in cursor.description]
                print_rows(title, columns, rows)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
