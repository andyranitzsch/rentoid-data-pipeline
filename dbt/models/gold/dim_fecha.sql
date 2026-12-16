-- Dimensión fecha: un día por fila, para cada día con avisos. Indica el día de la
-- semana y si es fin de semana.
with dias as (
    select distinct fecha from {{ ref('stg_historico') }}
)
select
    to_char(fecha, 'YYYYMMDD')::int as fecha_key,
    fecha,
    case date_part(dow, fecha)
        when 0 then 'domingo' when 1 then 'lunes' when 2 then 'martes'
        when 3 then 'miércoles' when 4 then 'jueves' when 5 then 'viernes'
        else 'sábado'
    end as dia_semana,
    date_part(dow, fecha) in (0, 6) as fin_de_semana
from dias
