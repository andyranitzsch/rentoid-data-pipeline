from pipeline.extraccion import transformar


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
