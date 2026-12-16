-- Dimensión aviso con historia (SCD tipo 2): una fila por versión de cada aviso.
-- Cuando cambian m², ambientes, barrio o ubicación, se cierra la versión anterior y
-- se abre otra con su propia clave. Cada hecho apunta a la versión vigente ese día.
with versiones as (
    select
        s.*,
        row_number() over (partition by s.listing_id order by s.dbt_valid_from) as nro,
        -- Día de la versión siguiente: hasta ahí vale esta.
        lead(s.fecha_foto) over (partition by s.listing_id order by s.dbt_valid_from) as proxima
    from {{ ref('snap_avisos') }} s
),

vigencias as (
    select
        *,
        -- La primera versión vale desde que apareció el aviso, porque la historia de
        -- cambios empezó a guardarse después.
        case when nro = 1 then first_seen else fecha_foto end as vigente_desde,
        coalesce(proxima, '9999-12-31'::date)                 as vigente_hasta
    from versiones
)

select
    v.dbt_scd_id     as aviso_key,
    v.listing_id     as aviso_id,
    v.source         as fuente,
    v.type           as tipo,
    v.barrio,
    v.rooms          as ambientes,
    v.dorms          as dormitorios,
    v.area_total     as m2_total,
    v.area_covered   as m2_cubiertos,
    v.lat,
    v.lon,
    v.first_seen     as primer_dia,
    v.vigente_desde,
    v.vigente_hasta,
    v.proxima is null as actual,
    -- Datos de hoy, iguales en todas las versiones del aviso.
    a.activo,
    a.ultimo_dia
from vigencias v
left join {{ ref('stg_avisos') }} a on a.aviso_id = v.listing_id
-- Si un aviso cambió dos veces el mismo día, la versión intermedia dura cero días:
-- ningún hecho la usa, así que se saca.
where v.vigente_desde < v.vigente_hasta
