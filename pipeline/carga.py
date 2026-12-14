"""Carga en Redshift los Parquet de [start, end): borra esos días y los reinserta.

Uso: python pipeline/carga.py 2026-11-25 2026-11-26 --reconstruido
"""
import argparse
import os
from pathlib import Path

import pandas as pd
import psycopg2
from dotenv import load_dotenv
from psycopg2 import sql
from psycopg2.extras import execute_values

TABLA = """
CREATE TABLE IF NOT EXISTS {tabla} (
    run_day DATE, listing_id VARCHAR(64), source VARCHAR(32), barrio VARCHAR(64),
    rooms INT, dorms INT, area_total DOUBLE PRECISION, area_covered DOUBLE PRECISION,
    rent DECIMAL(16,2), rent_currency VARCHAR(3),
    expenses DECIMAL(16,2), expenses_currency VARCHAR(3), total_usd DECIMAL(16,2),
    lat DOUBLE PRECISION, lon DOUBLE PRECISION, first_seen DATE,
    status VARCHAR(16), is_reconstructed BOOLEAN
) SORTKEY (run_day)
"""


def leer(carpeta, start, end):
    """Une en una tabla los Parquet de cada día, desde start hasta el día anterior a end.

    Si el archivo de un día está vacío, se frena con error: así no se borra de la
    base un día ya cargado para reemplazarlo por nada.
    """
    partes = []
    for dia in pd.date_range(start, end, inclusive="left"):
        parte = pd.read_parquet(Path(carpeta) / f"{dia:%Y-%m-%d}.parquet")
        if parte.empty:
            raise RuntimeError(f"{dia:%Y-%m-%d} no tiene filas")
        partes.append(parte)
    return pd.concat(partes, ignore_index=True)


def a_filas(df):
    """Pasa los vacíos de pandas a None (NULL en la base)."""
    return df.astype(object).where(df.notna(), None).values.tolist()


def cargar(con, esquema, df, start, end):
    """Todo en una transacción: si algo falla, la tabla queda como estaba."""
    tabla = sql.Identifier(esquema, "bronze_historico")
    columnas = sql.SQL(", ").join(map(sql.Identifier, df.columns))
    with con, con.cursor() as cur:
        cur.execute(sql.SQL(TABLA).format(tabla=tabla))
        cur.execute(
            sql.SQL("DELETE FROM {} WHERE run_day >= %s AND run_day < %s").format(tabla),
            (start, end),
        )
        insert = sql.SQL("INSERT INTO {} ({}) VALUES %s").format(tabla, columnas)
        execute_values(cur, insert.as_string(cur), a_filas(df), page_size=1000)
        cur.execute(
            sql.SQL(
                "SELECT run_day, COUNT(*) FROM {} WHERE run_day >= %s AND run_day < %s "
                "GROUP BY run_day ORDER BY run_day"
            ).format(tabla),
            (start, end),
        )
        return cur.fetchall()


def conectar():
    load_dotenv()
    return psycopg2.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=os.environ["REDSHIFT_PORT"],
        dbname=os.environ["REDSHIFT_DB"],
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
        connect_timeout=30,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("start")
    parser.add_argument("end", help="excluido")
    parser.add_argument("--reconstruido", action="store_true")
    args = parser.parse_args()

    carpeta = "data/reconstruido" if args.reconstruido else "data/historico"
    df = leer(carpeta, args.start, args.end)
    print("Leídas:", len(df), "filas. Conectando...")
    con = conectar()
    for dia, filas in cargar(con, os.environ["REDSHIFT_SCHEMA"], df, args.start, args.end):
        print(dia, filas, "filas en la tabla")
    con.close()


if __name__ == "__main__":
    main()
