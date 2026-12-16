-- Tabla de hechos con un aviso por día en que se vio (snapshot periódico).
-- Rehace los últimos 3 días ya cargados y suma los nuevos, igual que la carga a bronze.
{{ config(materialized='incremental', unique_key='fecha_key', incremental_strategy='delete+insert') }}

select
    to_char(h.fecha, 'YYYYMMDD')::int as fecha_key,
    a.aviso_key,
    b.barrio_key,
    h.alquiler,
    h.moneda,
    h.expensas,
    h.moneda_expensas,
    h.estado_dia,
    h.es_reconstruido
from {{ ref('stg_historico') }} h
left join {{ ref('dim_barrio') }} b on b.barrio = h.barrio
left join {{ ref('dim_aviso') }} a
    on a.aviso_id = h.aviso_id
   and h.fecha >= a.vigente_desde
   and h.fecha < a.vigente_hasta
{% if is_incremental() %}
-- Solo cuando la tabla ya existe: toma el último día cargado, retrocede 2 y procesa
-- desde ahí (esos 3 días más los nuevos). La primera vez no hay filtro y se carga
-- toda la historia.
where h.fecha >= (
    select dateadd(day, -2, to_date(max(fecha_key)::varchar, 'YYYYMMDD')) from {{ this }}
)
{% endif %}
