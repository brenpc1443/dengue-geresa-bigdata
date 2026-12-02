#!/usr/bin/env bash
# Acción de arranque de EMR: se ejecuta en CADA nodo antes de que el clúster acepte pasos.
#   1. instala Python 3.11 si falta y las librerías del pipeline (pypdf exige Python >= 3.10)
#   2. baja el código del pipeline desde s3://<bucket>/code/ a /home/hadoop/app
# Uso (lo invoca EMR):  bootstrap.sh <bucket> [/usr/bin/python3.11]
#
# NOTA: en EMR 7.13 se reportó que `pip3` instala para Python 3.9 mientras PySpark corre con 3.11 (re:Post de AWS);
# por eso se instala SIEMPRE con "$PY -m pip". Este script no se pudo probar en un EMR real: validar en la prueba de humo.
set -euo pipefail

BUCKET="${1:?falta el nombre del bucket}"
PY="${2:-/usr/bin/python3.11}"

if [ ! -x "$PY" ]; then
  sudo dnf install -y python3.11 python3.11-pip || sudo yum install -y python3.11 python3.11-pip
fi
sudo "$PY" -m ensurepip --upgrade >/dev/null 2>&1 || true
sudo "$PY" -m pip install --quiet "pypdf==7.2.0" "pandas>=2.0" "pyarrow>=14" "numpy>=1.24" "matplotlib>=3.7"
"$PY" -c "import pypdf, numpy; print('pypdf', pypdf.__version__, 'numpy', numpy.__version__)"

sudo mkdir -p /home/hadoop/app
sudo chown hadoop:hadoop /home/hadoop/app
aws s3 sync "s3://${BUCKET}/code/" /home/hadoop/app/ --only-show-errors
mkdir -p /home/hadoop/app/resultados/logs
