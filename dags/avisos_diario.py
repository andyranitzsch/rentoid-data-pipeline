"""Avisos de Rentoid: baja info de un día de la API y lo carga en Redshift."""
import os
from datetime import timedelta

import pendulum
import requests
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

import carga
import extraccion

TZ = "America/Argentina/Buenos_Aires"
INICIO_HISTORICO = "2026-12-12"  # antes de esta fecha solo existe el reconstruido


def fecha(momento):
    return momento.in_timezone(TZ).date().isoformat()


def carpeta(dia):
    return "/opt/airflow/data/" + ("reconstruido" if dia < INICIO_HISTORICO else "historico")


def bajar(ruta, start, end):
    sesion = requests.Session()
    sesion.headers["X-API-Key"] = os.environ["RENTOID_API_KEY"]
    url = f"{os.environ['RENTOID_API_URL'].rstrip('/')}/api/{ruta}"
    filas, dias = extraccion.extraer(sesion, url, start, end)
    reconstruido = ruta != "historico"
    if not reconstruido and any(d["status"] != "complete" for d in dias):
        raise RuntimeError(f"Rentoid todavía no terminó el día: {dias}")
    extraccion.guardar(extraccion.transformar(filas, dias, reconstruido), dias, carpeta(start))


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TZ),
    start_date=pendulum.datetime(2026, 11, 25, tz=TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(hours=1)},
)
def avisos_diario():
    @task.branch
    def elegir_endpoint(data_interval_start=None):
        if fecha(data_interval_start) < INICIO_HISTORICO:
            return "extraer_reconstruido"
        return "extraer_historico"

    @task
    def extraer_historico(data_interval_start=None, data_interval_end=None):
        bajar("historico", fecha(data_interval_start), fecha(data_interval_end))

    @task
    def extraer_reconstruido(data_interval_start=None, data_interval_end=None):
        bajar("historico/reconstruido", fecha(data_interval_start), fecha(data_interval_end))

    @task(trigger_rule="none_failed_min_one_success")
    def cargar_redshift(data_interval_start=None, data_interval_end=None):
        start, end = fecha(data_interval_start), fecha(data_interval_end)
        df = carga.leer(carpeta(start), start, end)
        con = carga.conectar()
        try:
            print(carga.cargar(con, os.environ["REDSHIFT_SCHEMA"], df, start, end))
        finally:
            con.close()

    elegir_endpoint() >> [extraer_historico(), extraer_reconstruido()] >> cargar_redshift()


avisos_diario()
