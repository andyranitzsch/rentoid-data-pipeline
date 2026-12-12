from pipeline.extraccion import transformar


def test_marca_reconstruido():
    filas = [{"run_day": "2026-11-25", "listing_id": "a"}]
    dias = [{"run_day": "2026-11-25", "status": "reconstructed"}]
    df = transformar(filas, dias, True)
    assert df["status"].iloc[0] == "reconstructed"
    assert df["is_reconstructed"].all()
