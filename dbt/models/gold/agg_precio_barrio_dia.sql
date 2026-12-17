-- Precio de alquiler por día, barrio y ambientes: mediana del total y del m²,
-- en pesos y en dólares. Los avisos en dólares se pasan a pesos con el dólar blue
-- (venta) de ese día, así entran todos. La mediana no la mueven los precios absurdos.
-- Es tabla y no vista porque se consulta seguido y las medianas tardan unos segundos.
with precios as (
    select
        f.fecha_key,
        b.barrio,
        a.ambientes,
        c.blue_venta,
        case when f.moneda = 'USD' then f.alquiler * c.blue_venta else f.alquiler end as alquiler_ars,
        -- Fuera de este rango suelen ser errores de carga.
        case when a.m2_total between 15 and 500 then a.m2_total end as m2
    from {{ ref('fct_aviso_diario') }} f
    join {{ ref('dim_aviso') }} a on a.aviso_key = f.aviso_key
    join {{ ref('dim_barrio') }} b on b.barrio_key = f.barrio_key
    join {{ ref('fct_cotizacion') }} c on c.fecha_key = f.fecha_key
    where f.moneda in ('ARS', 'USD')
      and f.alquiler > 0
      and a.ambientes is not null
),

-- Redshift no deja dos medianas sobre columnas distintas en la misma consulta,
-- por eso el total y el m² se calculan por separado.
total as (
    select fecha_key, barrio, ambientes, blue_venta,
        count(*)             as avisos,
        median(alquiler_ars) as mediana_ars
    from precios
    group by 1, 2, 3, 4
),

por_m2 as (
    select fecha_key, barrio, ambientes,
        count(*)                  as avisos_con_m2,
        median(alquiler_ars / m2) as mediana_ars_m2
    from precios
    where m2 is not null
    group by 1, 2, 3
)

select
    t.fecha_key,
    t.barrio,
    t.ambientes,
    t.avisos,
    t.mediana_ars,
    -- El blue es el mismo para todo el día: dividir la mediana da la mediana en dólares.
    round(t.mediana_ars / t.blue_venta, 0)    as mediana_usd,
    m.avisos_con_m2,
    round(m.mediana_ars_m2, 0)                as mediana_ars_m2,
    round(m.mediana_ars_m2 / t.blue_venta, 2) as mediana_usd_m2
from total t
left join por_m2 m
    on m.fecha_key = t.fecha_key
   and m.barrio = t.barrio
   and m.ambientes = t.ambientes
