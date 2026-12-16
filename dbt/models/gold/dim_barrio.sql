-- Dimensión barrio: los 48 barrios de Rentoid con su comuna (seed).
select
    md5(barrio) as barrio_key,
    barrio,
    comuna
from {{ ref('barrios') }}
