-- Hecho. Grano: una fila por semana epidemiológica x distrito x perfil del caso. Medida: casos (aditiva).
-- Solo hay filas donde se notificó al menos un caso; la ausencia de fila significa cero casos notificados.
-- (El grupo de trabajo fija la ubicación de resultados, por eso no se usa CREATE TABLE AS: tabla externa + INSERT.)
CREATE EXTERNAL TABLE fact_casos (tiempo_id int, ubigeo string, perfil_id bigint, casos bigint)
STORED AS PARQUET
LOCATION 's3://{BUCKET}/curated/dw/fact_casos/';
INSERT INTO fact_casos
SELECT c.ano * 100 + c.semana, c.ubigeo, p.perfil_id, count(*)
FROM plata_casos c
JOIN dim_perfil p ON p.diagnostico = c.diagnostic
                 AND p.sexo = coalesce(c.sexo, 'SIN_DATO')
                 AND p.grupo_edad = coalesce(c.grupo_edad, 'SIN_DATO')
WHERE c.es_prov_trujillo
GROUP BY 1, 2, 3
