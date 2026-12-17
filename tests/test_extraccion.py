import json

import requests

from pipeline.extraccion import extraer_blue, transformar, transformar_avisos


def test_marca_reconstruido():
    """Agrega a cada fila el status de su día y la marca is_reconstructed."""
    filas = [{"run_day": "2026-11-25", "listing_id": "a"}]
    dias = [{"run_day": "2026-11-25", "status": "reconstructed"}]
    df = transformar(filas, dias, True)
    assert df["status"].iloc[0] == "reconstructed"
    assert df["is_reconstructed"].all()


def test_alquiler_vacio_no_es_cero():
    """Un alquiler desconocido sigue vacío, no pasa a ser 0."""
    filas = [{"run_day": "2026-11-25", "listing_id": "a", "rent": None}]
    dias = [{"run_day": "2026-11-25", "status": "reconstructed"}]
    df = transformar(filas, dias, True)
    assert df["rent"].isna().all()


def test_fecha_foto_es_el_ultimo_dia_visto():
    """La foto vale desde el último día que procesó Rentoid, no desde la fecha del run."""
    filas = [
        {"listing_id": "a", "last_seen": "2026-12-14"},
        {"listing_id": "b", "last_seen": "2026-12-15"},
    ]
    assert transformar_avisos(filas)["fecha_foto"].tolist() == ["2026-12-15", "2026-12-15"]

def respuesta(codigo, cuerpo=None):
    """Respuesta HTTP armada a mano, sin llamar a la API."""
    r = requests.Response()
    r.status_code = codigo
    r._content = json.dumps(cuerpo or {}).encode()
    return r


class SesionFalsa:
    """Reemplaza la conexión a la API del dólar blue para no depender de internet.

    El 14/12 responde 404, como un día todavía sin publicar. Cualquier otro día
    responde con una cotización.
    """

    def get(self, url, params=None, timeout=None):
        """Devuelve la respuesta según el día que figura al final de la URL."""
        if url.endswith("2026/12/14"):
            return respuesta(404)
        return respuesta(200, {"fecha": "2026-12-13", "compra": 1660, "venta": 1680})


def test_dia_sin_publicar_se_saltea():
    """Un 404 no frena la extracción y ese día queda afuera."""
    df = extraer_blue(SesionFalsa(), "2026-12-13", "2026-12-15")
    assert list(df["fecha"]) == ["2026-12-13"]
