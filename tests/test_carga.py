import pandas as pd

from pipeline.carga import a_filas


def test_vacios_van_como_null():
    """Un dato vacío llega a la base como NULL, no como texto ni NaN."""
    df = pd.DataFrame({
        "rent": [float("nan")],
        "rooms": pd.array([None], dtype="Int64"),
        "barrio": pd.array([None], dtype="string"),
    })
    assert a_filas(df) == [[None, None, None]]
