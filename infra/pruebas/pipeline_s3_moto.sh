#!/usr/bin/env bash
# Prueba del CÓDIGO del pipeline contra S3 simulado (moto) usando s3a://, la misma ruta que usa EMR.
# Corre en una copia (no toca resultados/ del repo). Usa muestra/ y PySpark 3.5.8 (la versión de EMR 7.14.0).
# Etapas: 1 (boto3 -> S3), 2 a 8 con Spark leyendo y escribiendo en S3. La 9 no corre con muestra/: su clima empieza en 2023
# y el modelo entrena con 2000-2014 (con datos completos sí corre; ver README).
#
# Requisitos: moto en http://localhost:5000, python con pyspark==3.5.8 y boto3 (PYBIN), winutils en Windows (HADOOP_HOME).
# Variables:  PYBIN, HADOOP_HOME, TRABAJO
set -euo pipefail

REPO="$(cd "$(dirname "$0")/../.." && pwd)"
PYBIN="${PYBIN:-/d/prueba_spark358/venv/Scripts/python.exe}"
TRABAJO="${TRABAJO:-/d/prueba_pipeline_s3}"
export HADOOP_HOME="${HADOOP_HOME:-D:\\prueba_spark358\\winutils}"
export PATH="$(cygpath -u "$HADOOP_HOME")/bin:$PATH"
BUCKET=dengue-prueba-datalake
export AWS_ENDPOINT_URL=http://localhost:5000 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1
export DATALAKE_URI="s3a://$BUCKET" FUENTES_DIR="$TRABAJO/muestra" SPARK_MASTER="local[2]" PYTHONUTF8=1
export PYSPARK_PYTHON="$(cygpath -w "$PYBIN")" PYSPARK_DRIVER_PYTHON="$(cygpath -w "$PYBIN")"
# conector S3A: versión de hadoop-aws igual a la de Hadoop que trae PySpark 3.5.8 (3.3.4)
export PYSPARK_SUBMIT_ARGS="--packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
--conf spark.jars.ivy=D:/herramientas_aws/ivy \
--conf spark.hadoop.fs.s3a.endpoint=http://localhost:5000 --conf spark.hadoop.fs.s3a.path.style.access=true \
--conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
--conf spark.hadoop.fs.s3a.access.key=test --conf spark.hadoop.fs.s3a.secret.key=test pyspark-shell"

curl -s -m 3 http://localhost:5000/moto-api/data.json >/dev/null || { echo "moto no está en http://localhost:5000"; exit 1; }
rm -rf "$TRABAJO" && mkdir -p "$TRABAJO" && cp -r "$REPO/src" "$REPO/muestra" "$TRABAJO/" && mkdir -p "$TRABAJO/resultados/logs"
"$PYBIN" -c "import boto3; boto3.client('s3').create_bucket(Bucket='$BUCKET')"

cd "$TRABAJO/src"
declare -A ETAPA=([1]="01_ingesta.py" [2]="02_limpieza_dengue.py" [3]="03_limpieza_clima.py" [4]="04_extraccion_rumores.py"
                  [5]="05_integracion.py" [6]="06_optimizacion.py" [7]="07_escalabilidad.py 1 3" [8]="08_eda.py")
for n in 1 2 3 4 5 6 7 8; do
  read -r script args <<< "${ETAPA[$n]}"
  t0=$(date +%s)
  echo "=== etapa $n: $script $args"
  "$PYBIN" "$script" ${args:-} > "../resultados/logs/${script%.py}.log" 2>&1 || { echo "!!! FALLÓ la etapa $n"; tail -25 "../resultados/logs/${script%.py}.log"; exit 1; }
  echo "=== etapa $n OK ($(( $(date +%s) - t0 )) s)"
done

echo "=== verificación del contenido de S3"
"$PYBIN" - "$BUCKET" <<'EOF'
import sys, boto3
b = sys.argv[1]
s3 = boto3.client("s3")
def n(prefijo, sufijo=""):
    # se ignoran los marcadores de carpeta de 0 bytes que S3A deja al borrar (p. ej. "scratch/")
    claves = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=b, Prefix=prefijo)
              for o in p.get("Contents", []) if o["Size"] > 0]
    return len([k for k in claves if k.endswith(sufijo)])
fallos = []
def ok(nombre, cond):
    print(("  OK    " if cond else "  FALLA ") + nombre)
    if not cond: fallos.append(nombre)
ok("raw/ tiene dengue, clima y PDF", n("raw/dengue/", ".csv") == 1 and n("raw/clima/", ".csv") == 1 and n("raw/rumores_cdc/", ".pdf") > 0)
ok("processed/casos tiene Parquet particionado por año", n("processed/casos/", ".parquet") >= 5)
ok("processed/clima_diario y notas_cdc existen", n("processed/clima_diario/", ".parquet") > 0 and n("processed/notas_cdc/", ".parquet") > 0)
ok("curated/serie_semanal_trujillo y casos_semana_distrito existen", n("curated/serie_semanal_trujillo/", ".parquet") > 0 and n("curated/casos_semana_distrito/", ".parquet") > 0)
ok("scratch/ quedó vacío (la réplica de la etapa 7 se borra)", n("scratch/") == 0)
sys.exit(1 if fallos else 0)
EOF
echo "=== resultados de la prueba en $TRABAJO/resultados"
ls "$TRABAJO/resultados"/*.json | xargs -n1 basename
