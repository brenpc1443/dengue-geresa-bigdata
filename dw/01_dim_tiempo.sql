-- Dimensión tiempo: una fila por semana epidemiológica (2000-2024), con su lunes de inicio.
-- (El grupo de trabajo fija la ubicación de resultados, por eso no se usa CREATE TABLE AS: tabla externa + INSERT.)
CREATE EXTERNAL TABLE dim_tiempo (tiempo_id int, ano int, semana int, inicio_semana date, mes int, trimestre int)
STORED AS PARQUET
LOCATION 's3://{BUCKET}/curated/dw/dim_tiempo/';
INSERT INTO dim_tiempo
SELECT ano * 100 + semana, ano, semana, inicio_semana, month(inicio_semana), quarter(inicio_semana)
FROM serie_semanal_trujillo
