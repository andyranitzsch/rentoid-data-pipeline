# Modelo de datos

Todo vive en un solo schema de Redshift, así que la capa se distingue por el prefijo de la tabla.

## Capas

```mermaid
flowchart LR
  subgraph F[API de Rentoid]
    H[historico y reconstruido]
    A[avisos]
  end
  D[ArgentinaDatos: dólar blue]
  subgraph B[Bronze]
    bh[bronze_historico]
    ba[bronze_avisos]
    bd[bronze_dolar_blue]
    sb[seed barrios]
  end
  subgraph S[Silver]
    sh[stg_historico]
    sa[stg_avisos]
    sd[stg_dolar_blue]
    snap[snap_avisos]
  end
  subgraph O[Gold]
    fct[fct_aviso_diario]
    fc[fct_cotizacion]
    agg[agg_precio_barrio_dia]
    da[dim_aviso]
    db[dim_barrio]
    df[dim_fecha]
  end
  H --> bh
  A --> ba
  D --> bd
  bd --> sd
  sd --> fc
  df --> fc
  fct --> agg
  da --> agg
  db --> agg
  fc --> agg
  bh --> sh
  ba --> sa
  ba --> snap
  snap --> da
  sa --> da
  sb --> db
  sh --> df
  sh --> fct
  da --> fct
  db --> fct
```

| Capa | Quién la arma | Qué hace | Materialización |
|---|---|---|---|
| Bronze | Python (`pipeline/`) | Guarda lo que devolvió la API, sin cambios | tabla |
| Silver (`stg_`) | dbt | Mismas filas que bronze, con nombres claros y tipos correctos. Sin joins | view |
| Silver (`snap_`) | dbt snapshot | Guarda cada versión de `bronze_avisos`, que se pisa en cada carga | tabla |
| Gold | dbt | Estrella y data mart (`agg_`) | tabla (el hecho, incremental) |

## Estrella

```mermaid
erDiagram
  dim_fecha ||--o{ fct_aviso_diario : fecha_key
  dim_aviso ||--o{ fct_aviso_diario : aviso_key
  dim_barrio ||--o{ fct_aviso_diario : barrio_key
  dim_fecha ||--o{ fct_cotizacion : fecha_key
  dim_fecha ||--o{ agg_precio_barrio_dia : fecha_key

  fct_aviso_diario {
    int fecha_key FK
    varchar aviso_key FK
    varchar barrio_key FK
    decimal alquiler
    varchar moneda
    decimal expensas
    varchar moneda_expensas
    varchar estado_dia
    boolean es_reconstruido
  }
  fct_cotizacion {
    int fecha_key FK
    decimal blue_compra
    decimal blue_venta
    date fecha_cotizacion
  }
  agg_precio_barrio_dia {
    int fecha_key FK
    varchar barrio
    int ambientes
    int avisos
    decimal mediana_ars
    decimal mediana_usd
    int avisos_con_m2
    decimal mediana_ars_m2
    decimal mediana_usd_m2
  }
  dim_fecha {
    int fecha_key PK
    date fecha
    varchar dia_semana
    boolean fin_de_semana
  }
  dim_aviso {
    varchar aviso_key PK
    varchar aviso_id
    varchar fuente
    varchar tipo
    varchar barrio
    int ambientes
    int dormitorios
    double m2_total
    double m2_cubiertos
    double lat
    double lon
    date primer_dia
    date vigente_desde
    date vigente_hasta
    boolean actual
    boolean activo
    date ultimo_dia
  }
  dim_barrio {
    varchar barrio_key PK
    varchar barrio
    int comuna
  }
```

`agg_precio_barrio_dia` no es parte de la estrella: es un resumen que se arma a partir de ella. Se dibuja acá para mostrar sus columnas.

## Granularidad y claves

Por qué cada decisión está en [DECISIONES.md](../DECISIONES.md).

| Tabla | Una fila por… | Clave |
|---|---|---|
| `fct_aviso_diario` | aviso y día en que se vio (snapshot periódico) | `fecha_key` + `aviso_key` |
| `fct_cotizacion` | día de `dim_fecha` | `fecha_key` |
| `dim_aviso` | versión de un aviso (SCD2) | `aviso_key`, la clave que arma el snapshot para cada versión |
| `dim_barrio` | barrio (48, del seed `barrios.csv`) | `barrio_key` = `md5(barrio)` |
| `dim_fecha` | día con avisos | `fecha_key`, con la forma `20261212` |
| `agg_precio_barrio_dia` | día, barrio y ambientes | `fecha_key` + `barrio` + `ambientes` |
