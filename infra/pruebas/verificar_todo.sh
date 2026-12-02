#!/usr/bin/env bash
# Verificación estática de TODO lo que no necesita AWS: formato, validación, pruebas con proveedor simulado,
# tflint, checkov y actionlint. Trabaja en una copia (el proveedor de AWS pesa ~800 MB por capa y no debe quedar en el repo).
#
# Uso:  bash infra/pruebas/verificar_todo.sh
# Variables: HERR (carpeta con bin/ de terraform, tflint y actionlint, y venv con checkov; por defecto /d/herramientas_aws)
set -uo pipefail

HERR="${HERR:-/d/herramientas_aws}"
TRABAJO="${TRABAJO:-/d/verificacion_infra}"
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
export PATH="$HERR/bin:$HERR/venv/Scripts:$PATH" TF_PLUGIN_CACHE_DIR="$HERR/plugin_cache" TF_IN_AUTOMATION=1 PYTHONUTF8=1
mkdir -p "$TF_PLUGIN_CACHE_DIR"
FALLOS=()
paso() { local nombre="$1"; shift; if "$@" >"$TRABAJO/ultimo.log" 2>&1; then echo "  OK     $nombre"; else echo "  FALLA  $nombre"; tail -15 "$TRABAJO/ultimo.log" | sed 's/\x1b\[[0-9;]*m//g'; FALLOS+=("$nombre"); fi; }

rm -rf "$TRABAJO" && mkdir -p "$TRABAJO"
cp -r "$REPO/infra" "$REPO/.github" "$REPO/.tflint.hcl" "$REPO/.checkov.yaml" "$TRABAJO/"
cp -r "$REPO/src" "$TRABAJO/src"
cd "$TRABAJO"

echo "Terraform"
paso "terraform fmt (formato)" terraform fmt -check -recursive infra
for capa in bootstrap base computo; do
  paso "$capa: init + validate" bash -c "terraform -chdir=infra/$capa init -backend=false -input=false && terraform -chdir=infra/$capa validate"
  paso "$capa: terraform test (proveedor simulado)" terraform -chdir=infra/$capa test
done
echo "Análisis estático"
paso "tflint" bash -c "tflint --init && tflint --recursive --config $TRABAJO/.tflint.hcl"
paso "checkov (seguridad)" checkov -d infra --framework terraform --config-file .checkov.yaml
paso "actionlint (workflows)" actionlint -color=false .github/workflows/*.yml
echo "Código y scripts"
paso "python compila" python -m py_compile src/*.py
paso "sintaxis de shell" bash -c "bash -n infra/emr/bootstrap.sh && bash -n infra/emr/ejecutar_etapas.sh && bash -n infra/pruebas/integracion_moto.sh && bash -n infra/pruebas/pipeline_s3_moto.sh"

echo
if [ "${#FALLOS[@]}" -gt 0 ]; then echo "FALLARON ${#FALLOS[@]}: ${FALLOS[*]}"; exit 1; fi
echo "Todo correcto."
