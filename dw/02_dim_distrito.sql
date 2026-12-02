-- Dimensión distrito: los distritos de la provincia de Trujillo que aparecen en la capa Plata.
-- (El grupo de trabajo fija la ubicación de resultados, por eso no se usa CREATE TABLE AS: tabla externa + INSERT.)
CREATE EXTERNAL TABLE dim_distrito (ubigeo string, distrito string, provincia string, departamento string)
STORED AS PARQUET
LOCATION 's3://{BUCKET}/curated/dw/dim_distrito/';
INSERT INTO dim_distrito
SELECT DISTINCT ubigeo, distrito_serie, provincia, departamento
FROM plata_casos
WHERE es_prov_trujillo
