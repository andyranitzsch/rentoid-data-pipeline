import pandas as pd

from pipeline.carga import a_filas, leer


def test_dia_vacio_se_saltea(tmp_path):
    """Un día sin filas no frena la carga ni aparece en lo que se va a cargar."""
    df = pd.DataFrame({"run_day": ["2026-12-13"], "listing_id": ["a1"]})
    df.iloc[0:0].to_parquet(tmp_path / "2026-12-12.parquet")
    df.to_parquet(tmp_path / "2026-12-13.parquet")
    assert leer(tmp_path, "2026-12-12", "2026-12-14")["run_day"].tolist() == ["2026-12-13"]


def test_vacios_van_como_null():
    """Un dato vacío llega a la base como NULL, no como texto ni NaN."""
    df = pd.DataFrame({
        "rent": [float("nan")],
        "rooms": pd.array([None], dtype="Int64"),
        "barrio": pd.array([None], dtype="string"),
    })
    assert a_filas(df) == [[None, None, None]]
