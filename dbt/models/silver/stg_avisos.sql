-- Silver: Snapshot de los avisos.
select
    listing_id        as aviso_id,
    source            as fuente,
    type              as tipo,
    barrio,
    rooms             as ambientes,
    dorms             as dormitorios,
    area_total        as m2_total,
    area_covered      as m2_cubiertos,
    lat,
    lon,
    first_seen        as primer_dia,
    last_seen         as ultimo_dia,
    active            as activo,
    fecha_foto
from {{ source('bronze', 'bronze_avisos') }}
