# Decisiones

Por qué el pipeline está armado así. Lo que todavía no está hecho figura como pendiente.

## Fuente

- **Rentoid como fuente principal.** Cada día tiene datos nuevos: los avisos vistos ese día con su precio de ese día.
- **Dos endpoints según la fecha.** `/api/historico` existe desde el 12/12/2026. Del 25/11 al 11/12 solo está `/api/historico/reconstruido`, que es una aproximación y ya no cambia. El DAG elige uno u otro con un branch.
- **Control de filas.** Si las filas de todas las páginas no suman el `total` que informa la API, la extracción falla y no se guarda nada.
- **Dólar blue de ArgentinaDatos.** Muchos avisos están en dólares y otros en pesos: para compararlos hace falta una cotización por día. Se usa el blue (venta) y no el oficial, porque es el que se usa en la práctica para alquileres en dólares. Rentoid no guarda la cotización que usa, así que se baja aparte.

## Extracción

- **Reintentos por página en Python.** `pedir()` repite solo la página que falló, hasta 5 veces (429 respetando `Retry-After`, 5xx con espera creciente). Si el reintento quedara en Airflow, se volverían a bajar todas las páginas. Si los 5 intentos fallan, la tarea falla y Airflow la reintenta 3 veces, cada 10 minutos.
- **Tipos fijos en pandas.** Si un día una columna viniera toda vacía, pandas no sabría su tipo y la carga a Redshift podría fallar.
- **Dólar blue: un pedido por día, con la misma ventana de 3 días.** La API devuelve 404 si el día todavía no se publicó: ese día se saltea y lo levanta la corrida siguiente.

## Carga

- **Directo a Redshift, sin S3.** Sin S3 no se puede usar `COPY`, así que se inserta en lotes de 1000 filas (`execute_values`): fila por fila sería muy lento en Redshift.
- **Idempotente.** En una sola transacción se borran los días que trae la corrida y se vuelven a insertar. Si algo falla, la tabla queda como estaba.
- **Un día sin filas se saltea.** Pasa cuando Rentoid no corrió (`no_run`). Como solo se borran los días que llegan con filas, un día vacío nunca borra uno ya cargado. Si ningún día tiene filas, falla.
- **Un solo schema.** Las capas se distinguen por el prefijo de la tabla (`bronze_`, `stg_`, `snap_`, `fct_`, `dim_`, `agg_`).

## Orquestación

- **Corre a las 00:00 (Buenos Aires) y procesa el día anterior completo** (`CronDataIntervalTimetable`). Rentoid termina su última corrida del día cerca de las 19:00, así que el dato llega unas 5 horas después. Para datos diarios alcanza.
- **Cada corrida usa la fecha de su intervalo, nunca `today()`.** Si la corrida que procesa el 10/12 se reintenta el 12/12, igual baja el 10/12.
- **Ventana de 3 días.** Cada corrida vuelve a bajar los últimos 3 días de `historico`. Un día que llegó `partial` (Rentoid no terminó sus corridas, por ejemplo por un error interno) se carga igual, marcado con su `status`, y se reemplaza cuando Rentoid lo completa. Cuesta unas 83.000 filas por noche en vez de 27.000.
  - Alternativa para más adelante: bajar solo los días que en Redshift siguen `partial`.
- **Historia con backfill.** Los días desde el 25/11 se cargaron con un backfill del mismo DAG, no a mano.
- **Reintentos de Airflow: 3, cada 10 minutos**, para cortes cortos. Si la corrida falla entera, la ventana de la noche siguiente recupera el día.
- **Una corrida por vez** (`max_active_runs=1`), para no pasar el límite de 60 pedidos por minuto de la API durante un backfill.

## Docker

- **Imagen oficial de Airflow 3.4.0** con la versión fijada al instalar las librerías, para que pip no la cambie.
- **LocalExecutor:** alcanza para un solo DAG y no necesita Redis ni workers.
- **Credenciales en `.env`**, que no se sube. El repo tiene `.env.example`.
- **Login desactivado en la web de Airflow.** Solo sirve para correrlo en una PC local.

## Transformación (dbt)

- **dbt en un entorno virtual aparte dentro de la imagen de Airflow**, para que sus librerías no choquen con las de Airflow. Versión fija (1.12.8, estable).
- **Corre dentro del DAG**, como última tarea (`dbt build`): carga los seeds (CSV del repo que dbt sube como tabla, por ejemplo `dbt/seeds/barrios.csv` con los 48 barrios y su comuna), arma el snapshot y los modelos, y corre los tests. Si un test falla, la corrida queda en rojo.
- **Credenciales por variables de entorno** en `profiles.yml`, las mismas que usa la carga. El schema también sale del `.env`, así cada persona lo corre en el suyo sin tocar el código.
- **Todo en un solo schema.** No se usa `+schema` de dbt porque crearía schemas nuevos.
- **Silver como vista:** solo renombra columnas sobre bronze. No ocupa lugar y siempre está al día.
- **Gold como tabla:** es lo que se consulta, así no se repiten los joins en cada consulta.
- **`fct_aviso_diario` incremental con `delete+insert` por día:** rehace los últimos 3 días y suma los nuevos. No se usa `merge` porque solo actualiza e inserta: si el 15/12 se cargó `partial` con el aviso A y la versión completa ya no lo trae, `merge` deja A; borrar el día y reinsertarlo lo saca.
- **Claves de barrio con `md5(barrio)`:** siempre dan el mismo valor para el mismo barrio. Un número correlativo podría cambiar al agregar un barrio.
- **Tests de dbt:** claves únicas y no nulas, y que cada clave del hecho exista en su dimensión. Si Rentoid trae un barrio que no está en el seed, el test falla y la corrida queda en rojo, en vez de perder esos avisos sin avisar.

## Modelo

Detalle y diagramas en `docs/modelo.md`.

- **Esquema estrella.** `fct_aviso_diario` tiene una fila por aviso por día en que se vio, unida a las dimensiones por claves subrogadas (`_key`). El alquiler queda en su moneda original.
- **`dim_aviso` es SCD2.** Rentoid corrige m², ambientes, barrio o ubicación y su API solo da el valor actual. Cada noche un snapshot de dbt compara la foto nueva con la guardada y, si algo cambió, cierra la versión anterior y abre otra. Cada hecho apunta a la versión vigente ese día.
- **La historia de `dim_aviso` empieza con el snapshot.** La API no guarda valores viejos, así que un backfill no puede reconstruir fotos anteriores.
- **El snapshot usa la hora de la foto (`foto_at`), no el día.** dbt arma la clave de cada versión con el id del aviso y esa fecha. Con el día, dos corridas el mismo día con cambios repetían la clave. `foto_at` solo registra cuándo se bajó el dato, así que no rompe la regla de `today()` (clase 07, pág. 21).
- **`fct_cotizacion` aparte de los avisos.** Es una medición por día, no un atributo del aviso. Comparte `dim_fecha` con `fct_aviso_diario`. Un día sin cotización usa la última conocida.
- **Data mart `agg_precio_barrio_dia`.** Mediana del alquiler y del precio por m², por día, barrio y ambientes, en pesos y en dólares con el blue del día. Mediana porque hay precios absurdos (60 USD, 2 millones de USD) que mueven mucho un promedio. El m² compara mejor que el total, que depende de qué departamentos se publicaron ese día. Solo alquiler, sin expensas, porque las de algunos portales se cargaron de a poco. Es tabla porque se consulta seguido y las medianas tardan unos segundos.

## Pendientes

En [PENDINGS.md](PENDINGS.md).
