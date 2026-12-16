-- Cada aviso tiene una sola versión vigente. Si devuelve filas, el test falla.
select aviso_id, count(*) as versiones_actuales
from {{ ref('dim_aviso') }}
where actual
group by aviso_id
having count(*) > 1
