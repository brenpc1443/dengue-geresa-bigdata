#!/usr/bin/env bash
# Prueba de integración SIN AWS REAL: aplica las tres capas de Terraform contra moto (un AWS simulado en local),
# comprueba con boto3 que lo creado tiene las propiedades esperadas y lo destruye todo en orden inverso.
#
# Requisitos: terraform, python con moto[server] y boto3 (ver infra/pruebas/README.md).
# Variables:  HERR (carpeta con bin/terraform y venv con moto; por defecto /d/herramientas_aws)
# Límites conocidos de moto: no implementa AWS Budgets, por eso el presupuesto se quita de la copia de prueba
# (queda cubierto por `terraform test` con proveedor simulado); tampoco implementa list_instance_fleets, que el proveedor usa
# al crear un clúster EMR: por eso de la capa computo solo se hace `plan` (el clúster no se puede aplicar en moto).
# Tampoco prueba permisos IAM reales ni Spot real.
set -euo pipefail

HERR="${HERR:-/d/herramientas_aws}"
TRABAJO="${TRABAJO:-/d/prueba_tf}"
INFRA="$(cd "$(dirname "$0")/.." && pwd)"
export PATH="$HERR/bin:$PATH" TF_PLUGIN_CACHE_DIR="$HERR/plugin_cache" TF_IN_AUTOMATION=1
# localtest.me resuelve (con cualquier subdominio) a 127.0.0.1: el proveedor llama a S3 Control como <cuenta>.<host>,
# y en Windows <cuenta>.localhost no resuelve. Solo se resuelve el nombre; ningún dato sale de la máquina.
export AWS_ENDPOINT_URL=http://localtest.me:5000 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1
PY="$HERR/venv/Scripts/python"
mkdir -p "$TF_PLUGIN_CACHE_DIR"

echo "== moto"
if ! curl -s -m 3 "http://localhost:5000/moto-api/data.json" >/dev/null; then
  # MOTO_S3_CUSTOM_ENDPOINTS: moto debe reconocer localtest.me como un endpoint de S3
  (MOTO_S3_CUSTOM_ENDPOINTS="$AWS_ENDPOINT_URL" "$HERR/venv/Scripts/moto_server.exe" -p 5000 >"$HERR/moto.log" 2>&1 &)
  for _ in $(seq 1 20); do curl -s -m 2 "http://localhost:5000/moto-api/data.json" >/dev/null && break; sleep 1; done
fi
curl -s -X POST "http://localhost:5000/moto-api/reset" >/dev/null

rm -rf "$TRABAJO" && mkdir -p "$TRABAJO"
for capa in bootstrap base computo; do
  mkdir -p "$TRABAJO/$capa"
  cp "$INFRA/$capa"/*.tf "$TRABAJO/$capa/"
  cp "$INFRA/$capa/.terraform.lock.hcl" "$TRABAJO/$capa/" 2>/dev/null || true
  cat > "$TRABAJO/$capa/zz_moto_override.tf" <<'EOF'
provider "aws" {
  region                  = "us-east-1"
  access_key              = "test"
  secret_key              = "test"
  skip_metadata_api_check = true
  s3_use_path_style       = true
}
EOF
done
# la copia de prueba usa estado local: se quita el bloque backend "s3" (la capa de producción no se toca)
sed -i '/^  backend "s3" {}$/d' "$TRABAJO/base/main.tf" "$TRABAJO/computo/main.tf"
# moto no implementa describe_subscribers_for_notification: se quita el presupuesto de la copia de prueba
"$PY" - "$TRABAJO/bootstrap/main.tf" <<'EOF'
import re, sys
p = sys.argv[1]
s = open(p, encoding="utf8").read()
s = re.sub(r'resource "aws_budgets_budget" "tope" \{.*?\n\}\n', '', s, flags=re.S)
open(p, "w", encoding="utf8").write(s)
EOF

tf() { local capa="$1"; shift; (cd "$TRABAJO/$capa" && timeout 600 terraform "$@" -input=false -no-color); }

echo "== bootstrap"
tf bootstrap init -backend=false >/dev/null
tf bootstrap apply -auto-approve -var vence=2026-12-15 -var 'correos=["a@ejemplo.com"]' | tail -4

# moto no trae en su catálogo AmazonEMRServicePolicy_v2 (el ARN real se verificó en la documentación de AWS):
# se crea una política con el mismo nombre en la cuenta simulada y la copia de prueba la usa.
"$PY" - <<'EOF2'
import boto3
boto3.client("iam").create_policy(PolicyName="AmazonEMRServicePolicy_v2", Path="/service-role/",
    PolicyDocument='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListAllMyBuckets","Resource":"*"}]}')
EOF2
sed -i 's#arn:aws:iam::aws:policy/service-role/AmazonEMRServicePolicy_v2#arn:aws:iam::123456789012:policy/service-role/AmazonEMRServicePolicy_v2#' "$TRABAJO/base/iam_emr.tf"

echo "== base"
tf base init -backend=false >/dev/null
tf base apply -auto-approve -var vence=2026-12-15 | tail -4
salida() { (cd "$TRABAJO/base" && terraform output -raw "$1"); }
BUCKET=$(salida bucket)

echo "== computo (solo plan: moto no puede crear un clúster EMR)"
tf computo init -backend=false >/dev/null
TFV=(-var vence=2026-12-15 -var "bucket=$BUCKET" -var "subnet_id=$(salida subnet_id)"      -var "rol_servicio_arn=$(salida rol_servicio_emr_arn)" -var "perfil_instancias_arn=$(salida perfil_instancias_arn)" -var corrida=prueba)
PLAN=0; tf computo plan -detailed-exitcode "${TFV[@]}" | tail -3 || PLAN=$?
[ "$PLAN" = "2" ] || { echo "El plan de computo no produjo cambios (código de salida $PLAN)"; exit 1; }

echo "== verificación con boto3"
RC=0
"$PY" "$INFRA/pruebas/verificar_moto.py" "$BUCKET" || RC=$?

echo "== destruir (orden inverso)"
tf base destroy -auto-approve -var vence=2026-12-15 | tail -2
tf bootstrap destroy -auto-approve -var vence=2026-12-15 -var 'correos=["a@ejemplo.com"]' | tail -2
exit $RC
