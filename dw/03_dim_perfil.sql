-- Dimensión perfil del caso (diagnóstico CIE-10, sexo, grupo de edad). Los vacíos se marcan SIN_DATO.
-- (El grupo de trabajo fija la ubicación de resultados, por eso no se usa CREATE TABLE AS: tabla externa + INSERT.)
CREATE EXTERNAL TABLE dim_perfil (perfil_id bigint, diagnostico string, descripcion_diagnostico string, sexo string, grupo_edad string)
STORED AS PARQUET
LOCATION 's3://{BUCKET}/curated/dw/dim_perfil/';
INSERT INTO dim_perfil
SELECT row_number() OVER (ORDER BY diagnostico, sexo, grupo_edad), diagnostico, descripcion_diagnostico, sexo, grupo_edad
FROM (
  SELECT DISTINCT diagnostic AS diagnostico,
         CASE diagnostic WHEN 'A97.0' THEN 'Dengue sin signos de alarma'
                         WHEN 'A97.1' THEN 'Dengue con signos de alarma'
                         WHEN 'A97.2' THEN 'Dengue grave' ELSE 'Otro' END AS descripcion_diagnostico,
         coalesce(sexo, 'SIN_DATO') AS sexo, coalesce(grupo_edad, 'SIN_DATO') AS grupo_edad
  FROM plata_casos WHERE es_prov_trujillo
)
