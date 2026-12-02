#!/usr/bin/env bash
# Lanza las etapas del pipeline como pasos (steps) de un clúster EMR y espera a cada una.
# Los JSON, figuras y logs de cada etapa quedan en s3://<bucket>/resultados/<corrida>/.
#
# Uso:  ejecutar_etapas.sh <cluster-id> <bucket> "<etapas>" [corrida]
#       ejecutar_etapas.sh j-ABC123 dengue-geresa-123456789012-datalake "2 3 4 5 6 7 8 9 10" 20261205T1200
# Variables: SPARK_DRIVER_MEMORY (por defecto 6g), AWS_REGION.
set -euo pipefail

CLUSTER="${1:?falta el ID del clúster}"
BUCKET="${2:?falta el bucket}"
ETAPAS="${3:?falta la lista de etapas, p. ej. \"2 3 4\"}"
CORRIDA="${4:-$(date -u +%Y%m%dT%H%M%S)}"
MEMORIA="${SPARK_DRIVER_MEMORY:-6g}"
APP=/home/hadoop/app

declare -A SCRIPT=(
  [2]="02_limpieza_dengue.py" [3]="03_limpieza_clima.py" [4]="04_extraccion_rumores.py"
  [5]="05_integracion.py" [6]="06_optimizacion.py" [7]="07_escalabilidad.py 1 10 50 100"
  [8]="08_eda.py" [9]="09_modelo_base.py" [10]="10_modelo_definitivo.py"
)

for n in $ETAPAS; do
  [ -n "${SCRIPT[$n]:-}" ] || { echo "Etapa desconocida: $n (la etapa 1 se ejecuta fuera del clúster)"; exit 2; }
  # Un solo comando de shell por paso: variables, spark-submit y copia de resultados al lago.
  # Los resultados y logs se copian aunque la etapa falle (para poder diagnosticar); el paso falla después.
  ORDEN="set -uo pipefail; cd ${APP}/src; export DATALAKE_URI=s3://${BUCKET} SPARK_MASTER=yarn; \
spark-submit --master yarn --deploy-mode client --driver-memory ${MEMORIA} ${SCRIPT[$n]} 2>&1 | tee ${APP}/resultados/logs/etapa_${n}.log; RC=\${PIPESTATUS[0]}; \
aws s3 cp --recursive ${APP}/resultados s3://${BUCKET}/resultados/${CORRIDA}/ --only-show-errors; exit \$RC"
  PASO=$(ORDEN="$ORDEN" N="$n" python3 -c '
import json, os
# formato de `aws emr add-steps` (no el de la API, que usa HadoopJarStep)
print(json.dumps([{"Type": "CUSTOM_JAR", "Name": "etapa-" + os.environ["N"], "ActionOnFailure": "CANCEL_AND_WAIT",
  "Jar": "command-runner.jar", "Args": ["bash", "-c", os.environ["ORDEN"]]}]))')
  echo "=== $(date -u +%T) etapa $n: ${SCRIPT[$n]}"
  ID=$(aws emr add-steps --cluster-id "$CLUSTER" --steps "$PASO" --query 'StepIds[0]' --output text)
  # Espera propia: `aws emr wait` se rinde a los 30 min y la etapa x100 puede tardar más. Límite: 3 horas por etapa.
  for _ in $(seq 1 720); do
    ESTADO=$(aws emr describe-step --cluster-id "$CLUSTER" --step-id "$ID" --query 'Step.Status.State' --output text)
    case "$ESTADO" in
      COMPLETED) break ;;
      FAILED|CANCELLED|INTERRUPTED)
        echo "!!! etapa $n terminó en estado $ESTADO"
        aws emr describe-step --cluster-id "$CLUSTER" --step-id "$ID" --query 'Step.Status.FailureDetails' --output json || true
        exit 1 ;;
    esac
    sleep 15
  done
  [ "$ESTADO" = "COMPLETED" ] || { echo "!!! etapa $n no terminó en 3 horas (estado $ESTADO)"; exit 1; }
  echo "=== etapa $n terminada (paso $ID)"
done
