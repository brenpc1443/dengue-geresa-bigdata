-- Dimensión clima: clima semanal de la estación del aeropuerto de Trujillo (una fila por semana).
-- Las semanas sin observaciones quedan con valores nulos y sin_clima = true.
-- (El grupo de trabajo fija la ubicación de resultados, por eso no se usa CREATE TABLE AS: tabla externa + INSERT.)
CREATE EXTERNAL TABLE dim_clima (tiempo_id int, temp_media_c double, temp_max_c double, temp_min_c double, precipitacion_mm double, humedad_rel_pct double, dias_con_clima bigint, sin_clima boolean)
STORED AS PARQUET
LOCATION 's3://{BUCKET}/curated/dw/dim_clima/';
INSERT INTO dim_clima
SELECT ano * 100 + semana, temp_media_c, temp_max_c, temp_min_c, precipitacion_mm, humedad_rel_pct, dias_con_clima,
       (dias_con_clima IS NULL OR dias_con_clima = 0)
FROM serie_semanal_trujillo
