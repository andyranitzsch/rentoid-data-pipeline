"""Avisos de Rentoid: baja info de un día de la API y lo carga en Redshift."""
import os
from datetime import timedelta

import pandas as pd
import pendulum
import requests
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

import carga
import extraccion

TZ = "America/Argentina/Buenos_Aires"
INICIO_HISTORICO = "2026-12-12"  # antes de esta fecha solo existe el reconstruido
PRIMER_DIA_RENTOID = "2026-11-18"  # primer día con avisos en Rentoid

# Cada corrida vuelve a bajar los últimos 3 días: un día que llegó "partial"
# se reemplaza cuando Rentoid lo completa (la carga borra y reinserta).
# A futuro: bajar solo los días que en Redshift siguen "partial". Hoy no hace
# falta por el volumen (~83.000 filas por noche).
VENTANA = timedelta(days=3)
DBT = "/home/airflow/dbt_venv/bin/dbt"
DBT_DIR = "--project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt"


def fecha(momento):
    """Pasa un momento de Airflow a fecha de Buenos Aires (AAAA-MM-DD)."""
    return momento.in_timezone(TZ).date().isoformat()


def carpeta(dia):
    """Carpeta de los Parquet del día: reconstruido o historico."""
    return "/opt/airflow/data/" + ("reconstruido" if dia < INICIO_HISTORICO else "historico")

def ventana(data_interval_start, data_interval_end):
    """Días a procesar [start, end): 3 para historico, 1 para el reconstruido."""
    start, end = fecha(data_interval_start), fecha(data_interval_end)
    if start < INICIO_HISTORICO:
        return start, end  # el reconstruido ya no cambia
    return max(fecha(data_interval_end - VENTANA), INICIO_HISTORICO), end

def bajar(ruta, start, end):
    """Baja los días [start, end) del endpoint y guarda un Parquet por día."""
    sesion = requests.Session()
    sesion.headers["X-API-Key"] = os.environ["RENTOID_API_KEY"]
    url = f"{os.environ['RENTOID_API_URL'].rstrip('/')}/api/{ruta}"
    filas, dias = extraccion.extraer(sesion, url, start, end)
    reconstruido = ruta != "historico"
    extraccion.guardar(extraccion.transformar(filas, dias, reconstruido), dias, carpeta(start))


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TZ),
    start_date=pendulum.datetime(2026, 11, 25, tz=TZ),
    catchup=False,
    max_active_runs=1,
    # 10 min: si la caída dura más, la ventana de 3 días recupera el día
    default_args={"retries": 3, "retry_delay": timedelta(minutes=10)},
)
def avisos_diario():
    """Avisos de Rentoid: de la API a Parquet y de ahí a Redshift, todos los días."""
    @task.branch
    def elegir_endpoint(data_interval_start=None):
        """Antes del 12/12 solo existe el reconstruido; desde ese día es historico."""
        if fecha(data_interval_start) < INICIO_HISTORICO:
            return "extraer_reconstruido"
        return "extraer_historico"

    @task
    def extraer_historico(data_interval_start=None, data_interval_end=None):
        """Baja los últimos 3 días de historico, para reemplazar los que llegaron partial."""
        bajar("historico", *ventana(data_interval_start, data_interval_end))

    @task
    def extraer_reconstruido(data_interval_start=None, data_interval_end=None):
        """Baja el día del run desde el reconstruido."""
        bajar("historico/reconstruido", *ventana(data_interval_start, data_interval_end))

    @task
    def extraer_avisos(data_interval_end=None):
        """Baja la foto de todos los avisos con sus valores de hoy, incluidos los dados de baja."""
        sesion = requests.Session()
        sesion.headers["X-API-Key"] = os.environ["RENTOID_API_KEY"]
        url = f"{os.environ['RENTOID_API_URL'].rstrip('/')}/api/avisos"
        filas, _ = extraccion.extraer(
            sesion, url, PRIMER_DIA_RENTOID, fecha(data_interval_end), limite=2000
        )
        df = extraccion.transformar_avisos(filas)
        return extraccion.guardar_avisos(df, "/opt/airflow/data/avisos")


    @task
    def cargar_avisos(ruta):
        """Reemplaza bronze_avisos con la foto del día."""
        df = pd.read_parquet(ruta)
        con = carga.conectar()
        try:
            print(carga.cargar_avisos(con, os.environ["REDSHIFT_SCHEMA"], df), "avisos en la tabla")
        finally:
            con.close()

    @task(trigger_rule="none_failed_min_one_success")
    def cargar_redshift(data_interval_start=None, data_interval_end=None):
        """Carga en bronze_historico los días de la ventana que tienen filas."""
        start, end = ventana(data_interval_start, data_interval_end)
        df = carga.leer(carpeta(start), start, end)
        con = carga.conectar()
        try:
            print(carga.cargar(con, os.environ["REDSHIFT_SCHEMA"], df))
        finally:
            con.close()

    @task.bash
    def transformar_dbt():
        """Construye silver y gold con dbt: seeds, modelos y tests."""
        return f"{DBT} build {DBT_DIR}"

    @task
    def extraer_blue(data_interval_start=None, data_interval_end=None):
        """Baja el dólar blue de los días de la ventana y guarda un Parquet."""
        start, end = ventana(data_interval_start, data_interval_end)
        sesion = requests.Session()
        sesion.headers["User-Agent"] = "rentoid-data-pipeline"
        df = extraccion.extraer_blue(sesion, start, end)
        return extraccion.guardar_blue(df, "/opt/airflow/data/dolar_blue", start, end)

    @task
    def cargar_blue(ruta):
        """Reemplaza en bronze_dolar_blue los días de la ventana."""
        df = pd.read_parquet(ruta)
        con = carga.conectar()
        try:
            print(carga.cargar_blue(con, os.environ["REDSHIFT_SCHEMA"], df))
        finally:
            con.close()

    historico = (
        elegir_endpoint()
        >> [extraer_historico(), extraer_reconstruido()]
        >> cargar_redshift()
    )
    avisos = cargar_avisos(extraer_avisos())
    blue = cargar_blue(extraer_blue())
    [historico, avisos, blue] >> transformar_dbt()

avisos_diario()
