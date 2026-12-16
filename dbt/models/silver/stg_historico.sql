-- Silver: las mismas filas que bronze_historico, con nombres claros y sin joins.
select
    run_day           as fecha,
    listing_id        as aviso_id,
    source            as fuente,
    barrio,
    rooms             as ambientes,
    dorms             as dormitorios,
    area_total        as m2_total,
    area_covered      as m2_cubiertos,
    rent              as alquiler,
    rent_currency     as moneda,
    expenses          as expensas,
    expenses_currency as moneda_expensas,
    total_usd,
    lat,
    lon,
    first_seen        as primer_dia,
    status            as estado_dia,
    is_reconstructed  as es_reconstruido
from {{ source('bronze', 'bronze_historico') }}
