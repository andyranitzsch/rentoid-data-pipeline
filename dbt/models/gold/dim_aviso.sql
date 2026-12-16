-- Dimensión aviso con historia (SCD tipo 2): una fila por versión de cada aviso.
-- Cuando cambian m², ambientes, barrio o ubicación, se cierra la versión anterior y
-- se abre otra con su propia clave. Cada hecho apunta a la versión vigente ese día.
select
    s.dbt_scd_id          as aviso_key,
    s.listing_id          as aviso_id,
    s.source              as fuente,
    s.type                as tipo,
    s.barrio,
    s.rooms               as ambientes,
    s.dorms               as dormitorios,
    s.area_total          as m2_total,
    s.area_covered        as m2_cubiertos,
    s.lat,
    s.lon,
    s.first_seen          as primer_dia,
    -- La primera versión vale desde que apareció el aviso, porque la historia de cambios
    -- empezó a guardarse después. Así los días anteriores también tienen versión.
    case
        when row_number() over (partition by s.listing_id order by s.dbt_valid_from) = 1
            then s.first_seen
        else s.dbt_valid_from::date
    end                   as vigente_desde,
    s.dbt_valid_to::date  as vigente_hasta,
    s.dbt_valid_to::date = '9999-12-31' as actual,
    -- Datos de hoy, iguales en todas las versiones del aviso.
    a.activo,
    a.ultimo_dia
from {{ ref('snap_avisos') }} s
left join {{ ref('stg_avisos') }} a on a.aviso_id = s.listing_id
