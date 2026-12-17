# rentoid-data-pipeline

Pipeline diario de avisos de alquiler de Buenos Aires. Toma los datos de la API histórica de [Rentoid](https://rentoid.vercel.app/), los guarda en Redshift y arma un modelo estrella para analizar precios por barrio, ambientes y su evolución.

Video de defensa: [_(link pendiente)_](https://youtu.be/JwEa6-8XryQ)

## Qué datos usa

Rentoid junta avisos de alquiler de CABA de varios portales: unos 27.000 por día. Su API devuelve:

- `/api/historico`: los avisos vistos cada día, con el precio de ese día. Existe desde el 12/12/2026.
- `/api/historico/reconstruido`: lo mismo del 25/11 al 11/12, como una reconstrucción aproximada.
- `/api/avisos`: los datos de cada aviso (tipo, barrio, ambientes, m², ubicación), con su valor actual.

Además usa la cotización diaria del **dólar blue** de [ArgentinaDatos](https://argentinadatos.com/), para comparar los avisos en pesos y en dólares.

## Arquitectura

```mermaid
flowchart LR
  API[API de Rentoid] -->|Python| PQ[Parquet local]
  AD[API de ArgentinaDatos: dólar blue] -->|Python| PQ
  PQ -->|Python| BR[(Redshift: bronze_)]
  BR -->|dbt| SV[(silver: stg_ y snap_)]
  SV -->|dbt| GD[(gold: fct_, dim_ y agg_)]
  AF[Airflow en Docker] -.orquesta.-> API
  AF -.-> BR
  AF -.-> SV
```

- **Bronze:** lo que devolvió la API, sin cambios.
- **Silver:** vistas con nombres claros y tipos correctos, y el snapshot que guarda cada versión de los avisos.
- **Gold:** el modelo estrella y el data mart, que es lo que se consulta.

Todo está en un solo schema de Redshift; la capa se reconoce por el prefijo de la tabla.

## Cómo correrlo

Hace falta Docker, acceso a Redshift y una clave de la API de Rentoid.

1. Copiar `.env.example` como `.env` y completar los valores. `REDSHIFT_SCHEMA` es el schema donde se van a crear las tablas.
2. Levantar todo:
   ```
   docker compose up -d --build
   ```
3. Entrar a http://localhost:8080. No pide usuario.
4. Activar el DAG `avisos_diario`. Corre solo cada medianoche (hora de Buenos Aires) y procesa el día anterior.
5. Para cargar la historia: en el DAG, **Trigger → Backfill**, desde el 25/11/2026 hasta hoy.

Para ver las tablas sin abrir otro programa:
```
python pipeline/consulta.py "select count(*) from fct_aviso_diario"
```

Tests y estilo, en local:
```
pip install -r requirements.txt
python -m pytest
python -m ruff check .
```

## Qué hace el DAG

```
elegir_endpoint ─┬─ extraer_historico ────┐
                 └─ extraer_reconstruido ─┴─ cargar_redshift ─┐
extraer_avisos ── cargar_avisos ──────────────────────────────┼─ transformar_dbt
extraer_blue ──── cargar_blue ────────────────────────────────┘
```

1. **elegir_endpoint:** antes del 12/12 usa el reconstruido; desde el 12/12, el histórico.
2. **extraer_historico / extraer_reconstruido:** baja todas las páginas del intervalo y controla que las filas sumen el total que informa la API. Guarda un Parquet por día.
3. **cargar_redshift:** borra esos días en `bronze_historico` y los vuelve a insertar, en una sola transacción.
4. **extraer_avisos / cargar_avisos:** baja la foto completa de avisos y reemplaza `bronze_avisos`.
5. **extraer_blue / cargar_blue:** baja la cotización del dólar blue de cada día de la ventana y la reemplaza en `bronze_dolar_blue`. Un día todavía sin publicar se saltea y lo levanta la corrida siguiente.
6. **transformar_dbt:** `dbt build` arma silver y gold y corre los tests. Si un test falla, la corrida queda en rojo.

**Incremental:** cada corrida usa las fechas de su intervalo, nunca la fecha de hoy.

**Ventana de 3 días:** Rentoid recorre los portales dos veces por día (03:00 y 15:30) y el día queda `complete` cuando terminan las dos. Si falta una de las dos corridas (todavía no terminó o falló por un error de Rentoid), el día queda `partial`: puede tener menos avisos de los que debería. Ese día se carga igual, marcado como `partial`, y como cada corrida vuelve a bajar los últimos 3 días, se reemplaza cuando Rentoid lo completa.

**Idempotente:** correr dos veces el mismo día no duplica filas, porque cada carga borra los días que trae antes de insertarlos.

## Archivos

| Archivo | Qué hace |
|---|---|
| `dags/avisos_diario.py` | El DAG: tareas, horario, reintentos y ventana de 3 días |
| `pipeline/extraccion.py` | Pide las páginas a la API, reintenta errores y arma el Parquet. Lo usa el DAG; también se puede correr a mano |
| `pipeline/carga.py` | Crea las tablas bronze y carga los Parquet en Redshift. Lo usa el DAG; también se puede correr a mano |
| `pipeline/consulta.py` | Muestra el resultado de una consulta a Redshift. Solo a mano, para revisar datos |
| `dbt/models/bronze.yml` | Declara las tablas bronze como fuentes de dbt |
| `dbt/models/silver/` | `stg_historico`, `stg_avisos` y `stg_dolar_blue`: vistas sobre bronze |
| `dbt/snapshots/snap_avisos.yml` | Guarda cada versión de los avisos (SCD2) |
| `dbt/models/gold/` | `fct_aviso_diario`, `fct_cotizacion`, `dim_aviso`, `dim_barrio`, `dim_fecha`, el data mart `agg_precio_barrio_dia` y sus tests (`gold.yml`) |
| `dbt/seeds/barrios.csv` | Los 48 barrios con su comuna |
| `dbt/tests/` | Test propio: una sola versión vigente por aviso |
| `dbt/profiles.yml` | Conexión de dbt a Redshift, con las variables del `.env` |
| `tests/` | Tests unitarios de la extracción y la carga |
| `Dockerfile` | Imagen de Airflow 3.4 con las librerías y dbt |
| `docker-compose.yml` | Airflow (api-server, scheduler, dag-processor, triggerer) y su Postgres |
| `.github/workflows/tests.yml` | Corre ruff y los tests en cada PR |
| `ruff.toml` | Reglas de estilo y docstrings |
| `.env.example` | Variables a completar |

Las decisiones de diseño y sus motivos están en [DECISIONES.md](DECISIONES.md). El modelo, en [docs/modelo.md](docs/modelo.md). Lo que falta, en [PENDINGS.md](PENDINGS.md).

## Modelo

`fct_aviso_diario` tiene una fila por aviso por día en que se vio, con el alquiler, las expensas y su moneda: así queda el precio de cada aviso día a día. Se une a:

- `dim_aviso`: tipo, barrio, ambientes, m² y ubicación de cada aviso, con historia (SCD2).
- `dim_barrio`: barrio y comuna.
- `dim_fecha`: día, día de la semana y fin de semana.

`fct_cotizacion` tiene una fila por día con el dólar blue (compra y venta). Comparte `dim_fecha` con los avisos. Si un día no tiene cotización publicada, usa la última conocida.

### Data mart

`agg_precio_barrio_dia` responde "¿cuánto cuesta alquilar en cada barrio, según los ambientes, y cómo cambia día a día?". Tiene una fila por día × barrio × ambientes, con la cantidad de avisos, la mediana del alquiler y la mediana del precio por m², en pesos y en dólares. Los avisos en dólares se pasan a pesos con el blue de ese día, así entran todos en la misma cuenta.

Por ejemplo, Palermo con 2 ambientes:

| Día | Avisos | Mediana del alquiler | Mediana por m² | Por m² en USD |
|---|---|---|---|---|
| 25/11 | 3.774 | $1.050.000 | $23.529 | 13,76 |
| 16/12 | 3.006 | $1.000.000 | $23.404 | 13,77 |

El alquiler bajó un 5%, pero el precio por m² quedó igual: no bajaron los precios, cambió qué departamentos se publicaron. Por eso la tabla trae las dos medianas.

## Puntos extra

| Extra | Dónde está | Cómo se ve |
|---|---|---|
| Tabla SCD2 (+5) | `dbt/snapshots/snap_avisos.yml`, `dbt/models/gold/dim_aviso.sql` | Rentoid corrige m², ambientes o barrio, y su API solo da el valor actual. Cada noche el snapshot compara la foto nueva con la guardada: si algo cambió, cierra la versión anterior (`vigente_hasta`) y abre otra. Cada hecho apunta a la versión vigente ese día. Un test controla que haya una sola versión vigente por aviso. |
| Esquema estrella (+3) | `dbt/models/gold/` | Un hecho (aviso × día) y tres dimensiones, unidos por claves subrogadas (`_key`). |
| Data marts (+2) | `dbt/models/gold/agg_precio_barrio_dia.sql` | Tabla de consumo con la mediana del alquiler y del precio por m², por día, barrio y ambientes, en pesos y en dólares. Es tabla y no vista porque se consulta seguido y calcular medianas sobre todos los avisos lleva unos segundos. |
| Múltiples fuentes (+3) | `extraer_blue`, `fct_cotizacion` | Rentoid y el dólar blue de ArgentinaDatos, unidos por `dim_fecha`. |
| ELT en capas (+3) | bronze → silver → gold | Primero se carga el dato crudo y después dbt lo transforma dentro de Redshift. |
| dbt (+5) | `dbt/` | Corre dentro del DAG. Modelos, snapshot, seed, hecho incremental y tests (únicos, no nulos y relaciones entre hecho y dimensiones). |
| Múltiples PRs (+2) | Historial de PRs | Un PR por paso, con descripción y tests en verde. |
| Docstrings con chequeo (+2) | `ruff.toml` (reglas `D`) | Toda función tiene docstring; ruff lo controla en CI. |
| Linting en CI (+1) | `.github/workflows/tests.yml` | ruff corre antes de los tests en cada PR. |
