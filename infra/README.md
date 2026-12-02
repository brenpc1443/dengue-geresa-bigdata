# Infraestructura en AWS (activa solo 2 semanas)

Terraform en tres capas, un pipeline de GitHub Actions que crea el clúster, corre las etapas y lo destruye, y las pruebas que lo comprueban sin gastar nada. Diagrama y costos: `../proyecto/aws/` del material del equipo (`arquitectura_aws.png`, `Tecnologias_y_costos_AWS.md`, `Infraestructura_AWS.md`).

| Capa | Qué crea | Vida | Quién la aplica |
|---|---|---|---|
| `infra/bootstrap` | Alerta de gasto (AWS Budgets), bucket del estado de Terraform, proveedor OIDC de GitHub y su rol | las 2 semanas | **una vez, a mano**, un integrante con usuario IAM administrador |
| `infra/base` | VPC pública mínima, bucket del data lake, roles de EMR, catálogo de Glue, grupo de trabajo de Athena | las 2 semanas | GitHub Actions |
| `infra/computo` | Clúster EMR 7.14.0 (1 primario On-Demand + 1 a 4 core Spot, m5.xlarge) | **solo durante las corridas** | GitHub Actions (y lo destruye) |

## Orden de despliegue
1. **Cuenta y tope.** Cuenta de AWS con MFA, un usuario IAM por integrante (nunca la cuenta raíz) y `aws configure` con el usuario administrador.
2. **Bootstrap** (primero se crea la alerta de gasto):
   ```bash
   cd infra/bootstrap
   cp ejemplo.tfvars mi.tfvars        # completar correos y fecha de vencimiento (mi.tfvars está en .gitignore)
   terraform init && terraform apply -var-file=mi.tfvars
   ```
   Las salidas `bucket_estado` y `rol_github_arn` se guardan como secretos del repositorio: `TF_STATE_BUCKET` y `AWS_ROLE_ARN`.
   **El rol solo se puede asumir desde la rama `main`** (variable `ramas_permitidas`): hay que integrar esta rama en `main` o añadirla.
   **Una sola vez por cuenta nueva:** crear el rol de servicio de Spot, que AWS solo genera al lanzar Spot por primera vez y sin él el clúster falla con `VALIDATION_ERROR`:
   `aws iam create-service-linked-role --aws-service-name spot.amazonaws.com`
3. **Primera corrida (prueba de humo).** Actions → *Pipeline AWS* → `etapas: 2 3 4 5 6 8`, `n_core: 1`, `subir_muestra: true`, `publicar: false`. Crea `base`, sube `muestra/` si `raw/` está vacío, crea el clúster, corre y destruye.
   La etapa 9 necesita los datos completos (el clima de la muestra empieza en 2023 y el modelo entrena con 2000–2014).
4. **Corrida completa, de punta a punta y sin intervención.** Lanzar *Pipeline AWS* con `n_core: 2` (y `publicar: true`, el valor por defecto). El flujo hace todo solo:
   0-1. si `raw/` está vacío, descarga las fuentes oficiales (`src/00_descarga.py`) y las sube con la fecha real (`src/01_ingesta.py`); si ya hay datos, no los toca;
   2-10. crea el clúster EMR, corre las etapas 2 a 10 como pasos y lo destruye siempre;
   11. construye y valida el esquema estrella con Athena (`dw/construir_estrella.py`);
   12. regenera la foto del tablero (`docs/index.html`), copia resultados y logs a `resultados/aws_<corrida>/` y abre un PR con todo (el id de la cuenta se reemplaza por `<id-cuenta>`).
   Para abrir el PR hace falta activar *Settings → Actions → General → Allow GitHub Actions to create and approve pull requests*; si no, la rama queda empujada y el flujo avisa. La prueba ×100 con 4 nodos se lanza con `n_core: 4` y `etapas: 7`, `publicar: false`.
5. **Tablero y consultas.** Athena (grupo de trabajo `dengue`, base `dengue`) sobre `curated/`. Hay un límite de 1 GiB escaneado por consulta.
6. **Desmontaje (día 14).** Copiar antes los resultados (`s3://<bucket>/resultados/` y los artefactos del workflow). Después, Actions → *Desmontar AWS*, o bien escribir `DESTRUIR` en la entrada `desmontar` de *Pipeline AWS* (etapa 13: corre sola al final, solo si todo terminó bien y con `publicar` activo). Quedan a mano, porque ningún flujo puede borrar su propia identidad ni su estado: `terraform destroy` de `infra/bootstrap` y borrar la clave de acceso del usuario IAM `dengue-despliegue`. Lista completa en `Infraestructura_AWS.md`.

Protecciones contra el gasto: el clúster se apaga solo tras 30 minutos sin pasos, el workflow lo destruye siempre (`if: always()`) y comprueba que no queden clústeres activos, y el tope mensual de US$ 15 avisa por correo al 50 %, 80 % y 100 %. Un clúster olvidado cuesta ≈ US$ 12 por día.

## Cómo se prueba (herramientas, todas gratuitas y sin cuenta de AWS)

| Comando | Qué comprueba |
|---|---|
| `bash infra/pruebas/verificar_todo.sh` | `terraform fmt`, `validate`, **18 pruebas** `terraform test` con proveedor simulado, `tflint`, `checkov` (seguridad), `actionlint` (workflows), Python y shell |
| `bash infra/pruebas/integracion_moto.sh` | Aplica `bootstrap` y `base` contra **moto** (AWS simulado), verifica con boto3 las propiedades de seguridad y los destruye; de `computo` hace `plan` |
| `bash infra/pruebas/pipeline_s3_moto.sh` | Ejecuta las etapas 1 a 8 del pipeline sobre `s3a://` (la ruta de EMR) con PySpark 3.5.8 y comprueba el contenido de S3 |

Requieren Terraform 1.17.2, tflint, actionlint, y un entorno Python con `moto[server]`, `boto3`, `checkov` y `pyspark==3.5.8`. En la laptop del proyecto están en `D:\herramientas_aws`.
Para el análisis de seguridad hay omisiones documentadas con su motivo en `.checkov.yaml` y dentro de los recursos (`checkov:skip`).

## Qué se probó y qué NO (leer antes de gastar)

| Aspecto | Estado |
|---|---|
| Sintaxis, validación, formato y 18 pruebas de propiedades de Terraform | **Probado** (proveedor simulado) |
| `tflint`, `checkov` (0 fallas, 7 omisiones con motivo), `actionlint` | **Probado** |
| `bootstrap` y `base` aplicados y destruidos de verdad contra moto (34 recursos); 9 comprobaciones de seguridad | **Probado en simulador**, no en AWS real |
| Código del pipeline, etapas 1 a 8, sobre `s3a://` con PySpark 3.5.8 (muestra) | **Probado en simulador** |
| Etapas 1 a 9 completas, datos reales, PySpark 3.5.8, disco local: resultados iguales a los del 11/10 | **Probado** (2026-12-01) |
| AWS Budgets | Solo con proveedor simulado: moto no lo implementa |
| Clúster EMR (`computo`): crearlo, bootstrap, Python 3.11 + pypdf, Spot real | **Probado en AWS real**: el clúster arranca y llega a estado listo (prueba de humo). Falta comprobar las etapas dentro del clúster |
| Permisos del rol de GitHub (`bootstrap/main.tf`) | **NO probados contra AWS real.** Es probable que falte algún permiso al primer `apply`; se ajusta con el error de AccessDenied de CloudTrail |
| Autenticación OIDC GitHub → AWS, ejecución de los workflows | **NO probado** (nunca se han ejecutado) |
| Etapa 9 y etapa 7 con 100× sobre S3 real | **NO probadas** en S3 (la 9 y el ×100 se probaron solo en disco local) |
| Rama `medallion-gcp` (Spark 4, Delta 4.2) | No se usa aquí: EMR 7.14.0 trae Spark 3.5.8 |

## Cambios al código del pipeline (frente al 11/10)
- `src/01_ingesta.py`: rama para subir a S3 con boto3 (`s3://` o `s3a://`).
- `src/07_escalabilidad.py`: la réplica ×100 vive en `scratch/` del data lake (con copia por Hadoop), no en el disco local del primario, que los workers del clúster no ven. Se borra al terminar.
- `src/comun.py`: el valor por defecto de `FUENTES_DIR` ya no revienta si el repositorio está cerca de la raíz del disco.
- `requirements.txt`: `pyspark==3.5.8` (la versión de EMR 7.14.0, probada) y `boto3`.
