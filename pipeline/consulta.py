"""Muestra el resultado de una consulta a Redshift. No guarda cambios.

Uso: python pipeline/consulta.py "SELECT COUNT(*) FROM bronze_historico"
"""
import os
import sys

import pandas as pd
from psycopg2 import sql

from carga import conectar

con = conectar()
with con.cursor() as cur:
    # Permite escribir el nombre de la tabla sin el schema adelante
    esquema = sql.Identifier(os.environ["REDSHIFT_SCHEMA"])
    cur.execute(sql.SQL("SET search_path TO {}").format(esquema))
    cur.execute(sys.argv[1])
    columnas = [c[0] for c in cur.description]
    print(pd.DataFrame(cur.fetchall(), columns=columnas).to_string(index=False))
con.close()  # sin commit: cualquier cambio se descarta
