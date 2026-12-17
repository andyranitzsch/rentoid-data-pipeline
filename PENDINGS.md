# Pendientes

Mejoras pensadas que no entran en esta entrega por tiempo. La idea es hacerlas igual para Rentoid, con dos objetivos:

- un **dashboard público** con estadísticas del alquiler en Buenos Aires (precios por barrio, ambientes y m², evolución, avisos nuevos por día);
- **informes privados** más detallados.

## Dashboard en Rentoid

- **Diseñar un dashboard dentro de Rentoid** que lea las tablas gold y los agregados ya armados (`agg_precio_barrio_dia`, `fct_cotizacion`, `dim_aviso`, `dim_barrio`, `dim_fecha`), así aprovecha el modelado en vez de repetir los cálculos.
- **Elegir dónde viven los datos analíticos.** Hoy están en Redshift, que cobra por cada hora con consultas: un dashboard público dispararía una consulta por visita. Opción a evaluar:
  - pasar el pipeline a una base propia (Postgres o DuckDB, en Docker o en un NAS): la carga ya usa el conector de Postgres y dbt tiene adaptador para las dos; en el SQL hay que cambiar `median()` y `dateadd()`;
  - copiar cada noche solo las tablas resumidas (`agg_precio_barrio_dia` y similares) al Postgres que ya usa Rentoid, y que el dashboard lea de ahí.
  - Antes de decidir: medir cuánto ocupan las tablas y revisar los límites del plan gratis de esa base. Alternativas analíticas con plan gratis: MotherDuck y BigQuery.
- **Definir qué se muestra en público y qué queda para informes privados.**

## Modelo

- **`dim_caracteristicas`**: cochera, balcón, mascotas, amoblado, etc., que Rentoid lee de cada aviso con un modelo de lenguaje (`/api/avisos/features`). Va aparte de `dim_aviso`: Rentoid lee solo una parte de los avisos y cada relectura crearía versiones falsas en la SCD2.
- **Feriados en `dim_fecha`** (ArgentinaDatos), para ver si hay más publicaciones esos días.
- **Copias del mismo departamento** (`/api/avisos/grupos`): un mismo depto publicado en varios portales hoy cuenta varias veces.
- **Índice general de alquiler**, con pesos fijos por barrio × ambientes, para seguir un solo número en el tiempo.

## Nuevas fuentes

- **CER (BCRA)**: precios en valor real, descontando la inflación.
- **ICL (BCRA)**: comparar lo que piden los avisos con lo que suben los contratos vigentes.
- **Precio de venta de departamentos (BA Data)**: cuántos años de alquiler equivalen a comprar.
- **Salarios (INDEC)**: qué parte del sueldo se va en el alquiler.

## Operación

- **Alertas por Slack o mail** con el estado de cada corrida, incluido un aviso cuando Rentoid no corrió un día (`no_run`).
- **Bajar solo los días que siguen `partial`**, en vez de la ventana fija de 3 días.
- **Que los contenedores arranquen solos** al reiniciar Docker (`restart: unless-stopped`).
- **Permisos en Linux**: definir `AIRFLOW_UID` para que Airflow pueda escribir en las carpetas montadas.
