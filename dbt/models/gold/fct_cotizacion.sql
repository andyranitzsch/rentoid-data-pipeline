-- Cotización del dólar blue para cada día de dim_fecha.
-- Si un día no tiene cotización publicada, usa la última conocida.
with blue as (
    select
        *,
        lead(fecha) over (order by fecha) as siguiente
    from {{ ref('stg_dolar_blue') }}
)

select
    f.fecha_key,
    b.blue_compra,
    b.blue_venta,
    b.fecha as fecha_cotizacion
from {{ ref('dim_fecha') }} f
left join blue b
    on f.fecha >= b.fecha
   and (f.fecha < b.siguiente or b.siguiente is null)
