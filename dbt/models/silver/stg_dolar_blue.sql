-- Cotización del dólar blue por día.
select
    fecha,
    compra as blue_compra,
    venta  as blue_venta
from {{ source('bronze', 'bronze_dolar_blue') }}
