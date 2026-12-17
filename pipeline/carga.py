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

TABLA_AVISOS = """
CREATE TABLE IF NOT EXISTS {tabla} (
    listing_id VARCHAR(64), source VARCHAR(32), type VARCHAR(16), barrio VARCHAR(64),
    rooms INT, dorms INT, area_total DOUBLE PRECISION, area_covered DOUBLE PRECISION,
    lat DOUBLE PRECISION, lon DOUBLE PRECISION, location_doubtful BOOLEAN,
    placeholder_price BOOLEAN, expenses_source VARCHAR(16), first_seen DATE,
    active BOOLEAN, last_seen DATE, fecha_foto DATE, foto_at TIMESTAMP
)
"""

TABLA_BLUE = """
CREATE TABLE IF NOT EXISTS {tabla} (fecha DATE, compra DECIMAL(12,2), venta DECIMAL(12,2))
"""


def cargar_blue(con, esquema, df):
    """Reemplaza en una transacción las cotizaciones de los días que trae df."""
    if df.empty:
        print("Ningún día con cotización publicada: no se carga nada")
        return []
    tabla = sql.Identifier(esquema, "bronze_dolar_blue")
    dias = tuple(sorted(df["fecha"].unique()))
    with con, con.cursor() as cur:
        cur.execute(sql.SQL(TABLA_BLUE).format(tabla=tabla))
        cur.execute(sql.SQL("DELETE FROM {} WHERE fecha IN %s").format(tabla), (dias,))
        insert = sql.SQL("INSERT INTO {} (fecha, compra, venta) VALUES %s").format(tabla)
        execute_values(cur, insert.as_string(cur), a_filas(df))
    return dias


def leer(carpeta, start, end):
    """Une los Parquet de [start, end). Los días sin filas, donde rentoid no corrió, se saltean."""
    partes = []
    for dia in pd.date_range(start, end, inclusive="left"):
        parte = pd.read_parquet(Path(carpeta) / f"{dia:%Y-%m-%d}.parquet")
        if parte.empty:
            print(f"{dia:%Y-%m-%d} sin filas: se saltea")
        else:
            partes.append(parte)
    if not partes:
        raise RuntimeError(f"Ningún día entre {start} y {end} tiene filas")
    return pd.concat(partes, ignore_index=True)


def a_filas(df):
    """Pasa los vacíos de pandas a None (NULL en la base)."""
    return df.astype(object).where(df.notna(), None).values.tolist()


def cargar(con, esquema, df):
    """Reemplaza en una transacción solo los días que trae df. Los demás no se tocan."""
    tabla = sql.Identifier(esquema, "bronze_historico")
    columnas = sql.SQL(", ").join(map(sql.Identifier, df.columns))
    dias = tuple(sorted(df["run_day"].unique()))
    with con, con.cursor() as cur:
        cur.execute(sql.SQL(TABLA).format(tabla=tabla))
        cur.execute(sql.SQL("DELETE FROM {} WHERE run_day IN %s").format(tabla), (dias,))
        insert = sql.SQL("INSERT INTO {} ({}) VALUES %s").format(tabla, columnas)
        execute_values(cur, insert.as_string(cur), a_filas(df), page_size=1000)
        cur.execute(
            sql.SQL(
                "SELECT run_day, COUNT(*) FROM {} WHERE run_day IN %s "
                "GROUP BY run_day ORDER BY run_day"
            ).format(tabla),
            (dias,),
        )
        return cur.fetchall()

def cargar_avisos(con, esquema, df):
    """Reemplaza en una transacción la foto completa de avisos."""
    if df.empty:
        raise RuntimeError("La foto de avisos llegó vacía: no se borra la anterior")
    tabla = sql.Identifier(esquema, "bronze_avisos")
    columnas = sql.SQL(", ").join(map(sql.Identifier, df.columns))
    with con, con.cursor() as cur:
        cur.execute(sql.SQL(TABLA_AVISOS).format(tabla=tabla))
        cur.execute(sql.SQL("DELETE FROM {}").format(tabla))
        insert = sql.SQL("INSERT INTO {} ({}) VALUES %s").format(tabla, columnas)
        execute_values(cur, insert.as_string(cur), a_filas(df), page_size=1000)
        cur.execute(sql.SQL("SELECT COUNT(*) FROM {}").format(tabla))
        return cur.fetchone()[0]


def conectar():
    """Abre la conexión a Redshift con los datos del .env."""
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
    """Corre la carga a mano: python pipeline/carga.py INICIO FIN [--reconstruido]."""
    parser = argparse.ArgumentParser()
    parser.add_argument("start")
    parser.add_argument("end", help="excluido")
    parser.add_argument("--reconstruido", action="store_true")
    args = parser.parse_args()

    carpeta = "data/reconstruido" if args.reconstruido else "data/historico"
    df = leer(carpeta, args.start, args.end)
    print("Leídas:", len(df), "filas. Conectando...")
    con = conectar()
    for dia, filas in cargar(con, os.environ["REDSHIFT_SCHEMA"], df):
        print(dia, filas, "filas en la tabla")
    con.close()


if __name__ == "__main__":
    main()
