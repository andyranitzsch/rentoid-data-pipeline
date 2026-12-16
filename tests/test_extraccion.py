from pipeline.extraccion import transformar, transformar_avisos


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
