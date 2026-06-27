"""Asegura que existan las bases requeridas por el entorno Docker."""

import os

import psycopg2
from psycopg2 import sql


def get_database_names():
    """Retorna la lista de bases a crear desde variables de entorno."""
    raw_database_names = os.getenv(
        "POSTGRES_MULTIPLE_DATABASES",
        "supermarket_gold",
    )
    return [
        database_name.strip()
        for database_name in raw_database_names.split(",")
        if database_name.strip()
    ]


def get_admin_connection():
    """Abre una conexion administrativa al Postgres del compose."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_ADMIN_DB", "airflow"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=os.getenv("POSTGRES_PASSWORD", "airflow"),
    )


def database_exists(cursor, database_name):
    """Indica si una base ya existe en el servidor."""
    cursor.execute(
        "SELECT 1 FROM pg_database WHERE datname = %s",
        (database_name,),
    )
    return cursor.fetchone() is not None


def create_database(cursor, database_name):
    """Crea una base usando identificadores SQL seguros."""
    cursor.execute(
        sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database_name))
    )


def main():
    """Crea las bases faltantes sin fallar si ya existen."""
    connection = get_admin_connection()
    connection.autocommit = True

    try:
        with connection.cursor() as cursor:
            for database_name in get_database_names():
                if database_exists(cursor, database_name):
                    continue

                create_database(cursor, database_name)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
