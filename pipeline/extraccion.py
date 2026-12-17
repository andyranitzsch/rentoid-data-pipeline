"""Baja los avisos de Rentoid de [start, end) y guarda un Parquet por día.

Uso: python pipeline/extraccion.py 2026-11-25 2026-11-26 --reconstruido
"""
import argparse
import os
import time
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv

LIMITE = 5000  # filas por página (máximo de la API)

TIPOS = {
    "run_day": "string", "listing_id": "string", "source": "string", "barrio": "string",
    "rooms": "Int64", "dorms": "Int64", "area_total": "float64", "area_covered": "float64",
    "rent": "float64", "rent_currency": "string", "expenses": "float64",
    "expenses_currency": "string", "total_usd": "float64", "lat": "float64", "lon": "float64",
    "first_seen": "string",
}
TIPOS_AVISOS = {
    "listing_id": "string", "source": "string", "type": "string", "barrio": "string",
    "rooms": "Int64", "dorms": "Int64", "area_total": "float64", "area_covered": "float64",
    "lat": "float64", "lon": "float64", "location_doubtful": "boolean",
    "placeholder_price": "boolean", "expenses_source": "string",
    "first_seen": "string", "active": "boolean", "last_seen": "string",
}


def pedir(sesion, url, params, intentos=5):
    """Pide una página. Si la API falla, vuelve a pedir esa misma página (hasta 5 veces).

    Se hace acá y no en Airflow porque Airflow volvería a bajar todas las páginas ante un error.
    Si los 5 intentos fallan, la tarea da error y Airflow la corre de nuevo.
    """
    for intento in range(intentos):
        r = sesion.get(url, params=params, timeout=60)
        if r.status_code == 429:
            time.sleep(int(r.headers.get("Retry-After", 60)))
        elif r.status_code >= 500:
            time.sleep(2 ** intento)
        else:
            r.raise_for_status()  # 400 y 401 no se reintentan
            return r.json()
    raise RuntimeError(f"La API no respondió: HTTP {r.status_code}")


def extraer(sesion, url, start, end, limite=LIMITE):
    """Recorre todas las páginas. Devuelve (filas, días)."""
    params = {"start": start, "end": end, "limit": limite}
    filas = []
    while True:
        pagina = pedir(sesion, url, params)
        filas += pagina["data"]
        if not pagina["next_cursor"]:
            break
        params["cursor"] = pagina["next_cursor"]
    # Frena si las filas de todas las páginas no suman el total que informa la API.
    if len(filas) != pagina["total"]:
        raise RuntimeError(f"Llegaron {len(filas)} filas de {pagina['total']}")
    return filas, pagina.get("days", [])


def transformar(filas, dias, reconstruido):
    """Arma la tabla con un tipo fijo para cada columna.

    Si algún día una columna viniera toda vacía (NULL), pandas no sabría su tipo y la
    carga a Redshift podría fallar.
    """
    df = pd.DataFrame(filas, columns=list(TIPOS)).astype(TIPOS)
    df["status"] = df["run_day"].map({d["run_day"]: d["status"] for d in dias}).astype("string")
    df["is_reconstructed"] = reconstruido
    return df


def guardar(df, dias, carpeta):
    """Un archivo por día; volver a correr lo sobrescribe (IDEMPOTENCIA)."""
    carpeta = Path(carpeta)
    carpeta.mkdir(parents=True, exist_ok=True)
    for dia in dias:
        parte = df[df["run_day"] == dia["run_day"]]
        parte.to_parquet(carpeta / f"{dia['run_day']}.parquet", index=False)
        print(dia["run_day"], dia["status"], len(parte), "filas")

def transformar_avisos(filas):
    """Foto de todos los avisos con sus datos actuales, incluidos los dados de baja.

    fecha_foto es el último día que procesó Rentoid.
    foto_at es el momento en que se bajó la foto, para distinguir dos fotos del mismo día.
    """
    df = pd.DataFrame(filas, columns=list(TIPOS_AVISOS)).astype(TIPOS_AVISOS)
    df["fecha_foto"] = df["last_seen"].max()
    # now() para registrar cuándo se cargó el dato.
    ahora = pd.Timestamp.now(tz="America/Argentina/Buenos_Aires")
    df["foto_at"] = ahora.tz_localize(None).floor("s")
    return df


def guardar_avisos(df, carpeta):
    """Un Parquet por foto; volver a correr el mismo día lo sobrescribe."""
    carpeta = Path(carpeta)
    carpeta.mkdir(parents=True, exist_ok=True)
    ruta = carpeta / f"{df['fecha_foto'].iloc[0]}.parquet"
    df.to_parquet(ruta, index=False)
    print(ruta.name, len(df), "avisos")
    return str(ruta)

BLUE_URL = "https://api.argentinadatos.com/v1/cotizaciones/dolares/blue/{:%Y/%m/%d}"

def extraer_blue(sesion, start, end):
    """Cotización del dólar blue de cada día de [start, end).

    Un día todavía sin publicar (404) se saltea: lo levanta la corrida siguiente.
    """
    filas = []
    for dia in pd.date_range(start, end, inclusive="left"):
        try:
            filas.append(pedir(sesion, BLUE_URL.format(dia), {}))
        except requests.HTTPError as error:
            if error.response.status_code != 404:
                raise
            print(f"{dia:%Y-%m-%d} sin cotización publicada: se saltea")
    df = pd.DataFrame(filas, columns=["fecha", "compra", "venta"])
    return df.astype({"fecha": "string", "compra": "float64", "venta": "float64"})


def guardar_blue(df, carpeta, start, end):
    """Un Parquet por ventana; volver a correrla lo sobrescribe."""
    carpeta = Path(carpeta)
    carpeta.mkdir(parents=True, exist_ok=True)
    ruta = carpeta / f"{start}_{end}.parquet"
    df.to_parquet(ruta, index=False)
    print(ruta.name, len(df), "días")
    return str(ruta)


def main():
    """Corre la extracción a mano: python pipeline/extraccion.py INICIO FIN [--reconstruido]."""
    parser = argparse.ArgumentParser()
    parser.add_argument("start")
    parser.add_argument("end", help="excluido")
    parser.add_argument("--reconstruido", action="store_true")
    args = parser.parse_args()

    load_dotenv()
    ruta = "historico/reconstruido" if args.reconstruido else "historico"
    url = f"{os.environ['RENTOID_API_URL'].rstrip('/')}/api/{ruta}"
    sesion = requests.Session()
    sesion.headers["X-API-Key"] = os.environ["RENTOID_API_KEY"]

    filas, dias = extraer(sesion, url, args.start, args.end)
    carpeta = "data/reconstruido" if args.reconstruido else "data/historico"
    guardar(transformar(filas, dias, args.reconstruido), dias, carpeta)


if __name__ == "__main__":
    main()
