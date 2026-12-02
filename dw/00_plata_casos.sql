-- Plata (processed/casos) como tabla externa de Athena. La partición ano se proyecta, sin MSCK REPAIR.
CREATE EXTERNAL TABLE IF NOT EXISTS plata_casos (
  semana int, departamento string, provincia string, distrito string, distrito_serie string,
  ubigeo string, ubigeo_prov string, es_prov_trujillo boolean, diresa string, diagnostic string,
  enfermedad string, edad_anios double, grupo_edad string, sexo string
)
PARTITIONED BY (ano int)
STORED AS PARQUET
LOCATION 's3://{BUCKET}/processed/casos/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.ano.type' = 'integer',
  'projection.ano.range' = '2000,2024',
  'storage.location.template' = 's3://{BUCKET}/processed/casos/ano=${ano}/'
)
