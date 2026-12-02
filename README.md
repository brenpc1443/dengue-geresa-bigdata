# Big Data y Analítica para la vigilancia del dengue en la GERESA La Libertad

Proyecto integrador del curso Big Data y Analítica de Datos (UPAO, 2026-20).
Pipeline en Apache Spark que integra tres fuentes públicas para medir y adelantar la respuesta
de la GERESA La Libertad a los brotes de dengue en la provincia de Trujillo:

| Fuente | Entidad | Formato | Volumen |
|---|---|---|---|
| Vigilancia epidemiológica de dengue, 2000-2024 | MINSA / CDC Perú (datosabiertos.gob.pe) | CSV `;` con BOM | 1 029 421 filas, 103.5 MiB |
| Clima diario, estación 84501099999 (aeropuerto de Trujillo) | NOAA NCEI, GSOD | CSV | 12 067 días |
| Vigilancia de rumores, 2020-2025 | CDC Perú (epipublic.dge.gob.pe) | PDF (no estructurado) | 1 103 archivos, 342 MiB |

Equipo: Paredes Cabrera Brayan · Lozano Aguilar Erick · Suarez Salazar Drako · Sosa Macuyama Angelo.

Este README explica cómo reproducir **todo** el proyecto, comando por comando. Hay dos caminos:

| Camino | Qué hace | Cuándo usarlo | Costo |
|---|---|---|---|
| **A. AWS (automático)** | Un solo flujo de GitHub Actions descarga las fuentes, crea el clúster, corre las etapas 2 a 10, construye el esquema estrella, regenera el tablero y abre un PR con los resultados | Reproducir el proyecto completo, tal como se entregó | ≈ US$ 0.75 por corrida completa |
| **B. Local (Spark en una laptop)** | `./run_pipeline.sh` corre las etapas 0 a 10 con Spark local | Revisar el código, probar con la muestra, no gastar nada | US$ 0 |

El esquema estrella (etapa 11) y la foto del tablero (etapa 12) usan Athena, así que solo existen en el camino A.

---

## ¿De qué depende el pipeline de AWS?

El flujo hace todo solo **una vez que existen estas seis cosas**, que ninguna automatización puede crear por usted
(son la identidad, el dinero y los permisos; las crea una persona una sola vez):

| # | Requisito | Quién / cuándo | Dónde se hace (paso) |
|---|---|---|---|
| 1 | Una **cuenta de AWS** con MFA y un usuario IAM administrador (nunca la cuenta raíz) | una persona, una vez | Paso A1 |
| 2 | **Alerta de gasto, bucket del estado de Terraform y rol de GitHub (OIDC)**: la capa `infra/bootstrap` | `terraform apply` a mano, una vez | Paso A3 |
| 3 | **Dos secretos en el repositorio de GitHub**: `AWS_ROLE_ARN` y `TF_STATE_BUCKET` (salidas del paso anterior) | una vez | Paso A4 |
| 4 | El **rol vinculado de Spot** en la cuenta (AWS solo lo crea al usar Spot por primera vez; sin él el clúster falla con `VALIDATION_ERROR`) | una vez por cuenta | Paso A2 |
| 5 | El código en la rama **`main`** de un repositorio de GitHub con Actions activado (el rol de AWS solo se puede asumir desde `main`) | una vez | Paso A1 |
| 6 | *(Opcional)* Permiso de Actions para abrir PRs y GitHub Pages para publicar el tablero | una vez | Paso A5 |

Después de eso, **cada corrida es un solo comando** (Paso A5). El flujo no necesita claves de AWS guardadas:
se autentica por OIDC, crea la infraestructura (`infra/base` y `infra/computo`), corre y **destruye el clúster siempre**,
aunque algo falle.

Lo que el flujo **no** hace (a propósito): crear la cuenta de AWS, la capa `bootstrap` (porque contiene el rol con el que el propio
flujo se autentica) ni borrar la clave del usuario administrador.

---

## Camino A: reproducir en AWS, paso a paso

Requisitos en su computadora: [Git](https://git-scm.com), [AWS CLI v2](https://aws.amazon.com/cli/), [Terraform 1.17.2](https://developer.hashicorp.com/terraform/install)
y [GitHub CLI (`gh`)](https://cli.github.com) con sesión iniciada (`gh auth login`). Región: `us-east-1`.

### A1. Repositorio

Haga un fork (o copie el repositorio a su cuenta) y clónelo. El flujo debe vivir en la rama `main`.

```bash
gh repo fork brenpc1443/dengue-geresa-bigdata --clone
cd dengue-geresa-bigdata
```

### A2. Cuenta de AWS y rol de Spot

Con la cuenta creada y un usuario IAM administrador con clave de acceso:

```bash
aws configure                      # clave del usuario administrador, región us-east-1
aws sts get-caller-identity        # confirma la cuenta
aws iam create-service-linked-role --aws-service-name spot.amazonaws.com
```

(Si el último comando responde que el rol ya existe, siga: es lo esperado en una cuenta que ya usó Spot.)

### A3. Capa `bootstrap` (una sola vez, a mano)

Crea primero la **alerta de gasto** (AWS Budgets, tope de US$ 15 con avisos al 50, 80 y 100 %), luego el bucket del estado de Terraform
y el rol que asumirá GitHub.

```bash
cd infra/bootstrap
cp ejemplo.tfvars mi.tfvars        # mi.tfvars está en .gitignore: no se sube
```

Edite `mi.tfvars`:

- `vence`: fecha en que se destruirá todo (`AAAA-MM-DD`).
- `correos`: los correos que reciben las alertas de gasto.
- Si usa **su propio fork**, añada además `github_repo = "<usuario>/<repositorio>"` y
  `github_sub_inmutable = ""` (el valor por defecto es el del repositorio original; si su repositorio tiene activado el
  identificador inmutable, obtenga el prefijo con `gh api repos/<usuario>/<repositorio>/actions/oidc/customization/sub`).

```bash
terraform init
terraform apply -var-file=mi.tfvars
terraform output                   # muestra bucket_estado y rol_github_arn
cd ../..
```

### A4. Secretos del repositorio

```bash
gh secret set TF_STATE_BUCKET --body "$(terraform -chdir=infra/bootstrap output -raw bucket_estado)"
gh secret set AWS_ROLE_ARN    --body "$(terraform -chdir=infra/bootstrap output -raw rol_github_arn)"
```

### A5. Lanzar el pipeline (el único comando de cada corrida)

```bash
gh workflow run "Pipeline AWS (crear, correr, destruir)" --ref main \
  -f vence=2026-12-15 -f n_core=2
gh run watch                       # sigue la ejecución en la terminal (dura menos de una hora)
```

También puede lanzarlo desde la web: *Actions → Pipeline AWS (crear, correr, destruir) → Run workflow*.

Con los valores por defecto, esa única ejecución hace, sin intervención:

| Etapa | Qué hace | Dónde corre |
|---|---|---|
| 0 | Descarga las tres fuentes oficiales (`src/00_descarga.py`) **solo si `raw/` está vacío** | runner de GitHub |
| 1 | Las sube a `raw/` con su fecha de obtención y calcula los SHA-256 (`src/01_ingesta.py`) | runner de GitHub |
| (infra) | Crea la red, el bucket del data lake, los roles, el catálogo de Glue y Athena (`infra/base`) y el clúster EMR (`infra/computo`) | Terraform |
| 2 | Limpieza del dengue → `processed/casos` (Parquet por año) + reglas de calidad | EMR |
| 3 | Limpieza del clima → `processed/clima_diario` | EMR |
| 4 | Extracción de las notas de los PDF → `processed/notas_cdc` | EMR |
| 5 | Integración calendario ⟕ casos ⟕ clima ⟕ notas → `curated/` | EMR |
| 6 | Optimización: CSV frente a Parquet, *sort-merge* frente a *broadcast join* | EMR |
| 7 | Escalabilidad: réplicas ×1, ×10, ×50 y ×100 | EMR |
| 8 | Análisis exploratorio (figuras) | EMR |
| 9 | Modelo base: regresión logística (Spark MLlib) | EMR |
| 10 | Modelo definitivo: validación cruzada por años, 28 configuraciones, umbral de decisión | EMR |
| (infra) | **Destruye el clúster siempre** y comprueba que no quede ninguno activo | Terraform |
| 11 | Esquema estrella en Athena (`dw/construir_estrella.py`) y sus 6 validaciones | Athena |
| 12 | Regenera la foto del tablero (`docs/index.html`), copia resultados y logs a `resultados/aws_<corrida>/` y abre un PR | runner de GitHub |
| 13 | *(Solo si se pide)* Desmonta AWS | Terraform |

Entradas del flujo (todas opcionales salvo `vence`):

| Entrada | Por defecto | Para qué sirve |
|---|---|---|
| `vence` | *(obligatoria)* | Fecha de destrucción; va como etiqueta en cada recurso |
| `n_core` | `2` | Nodos core del clúster (1 = prueba de humo, 4 = prueba de escalabilidad) |
| `usar_spot` | `true` | Nodos core Spot (más baratos; pueden interrumpirse) |
| `etapas` | `2 3 4 5 6 7 8 9 10` | Qué etapas corren en EMR |
| `publicar` | `true` | Corre las etapas 11 y 12 (esquema estrella, foto del tablero y PR) |
| `subir_muestra` | `false` | Si `raw/` está vacío, sube `muestra/` en lugar de descargar (prueba de humo) |
| `desmontar` | vacío | Escriba `DESTRUIR` para ejecutar la etapa 13 al final (irreversible; exige `publicar` y que todo haya terminado bien) |

**Prueba de humo barata antes de la corrida completa** (≈ US$ 0.06, unos 10 minutos de clúster; usa la muestra, sin etapa 9 porque necesita los datos completos):

```bash
gh workflow run "Pipeline AWS (crear, correr, destruir)" --ref main \
  -f vence=2026-12-15 -f n_core=1 -f subir_muestra=true -f publicar=false -f etapas="2 3 4 5 6 8"
```

> Si lanza primero la prueba de humo, **`raw/` queda con la muestra** y la corrida completa no volverá a descargar. Para pasar a datos
> completos, vacíe `raw/` (`aws s3 rm s3://<bucket>/raw/ --recursive`) o desmonte y vuelva a empezar.

**Resultados.** Al terminar, el flujo deja:

- Los JSON de cada etapa, las figuras y los logs en `resultados/aws_<corrida>/` (en una rama `resultados-aws-<corrida>`, con un PR abierto) y como artefacto de la ejecución.
- El esquema estrella en `s3://<bucket>/curated/dw/`, consultable con Athena (grupo de trabajo `dengue`, base `dengue`).
- La foto del tablero en `docs/index.html`. Para verla publicada: *Settings → Pages → rama `main`, carpeta `/docs`*.

**Permiso para que el flujo abra el PR (opcional).** Active *Settings → Actions → General → Allow GitHub Actions to create and approve pull requests*.
Si no está activo, el flujo empuja la rama igualmente, avisa con una advertencia y usted abre el PR a mano desde el enlace de GitHub.

### A6. Desmontaje (al terminar el proyecto)

Copie antes lo que necesite: **al borrar el bucket no se recupera nada** (los resultados ya están en el repositorio si integró el PR).

```bash
# Opción 1: dentro de la última corrida (etapa 13)
gh workflow run "Pipeline AWS (crear, correr, destruir)" --ref main \
  -f vence=2026-12-15 -f desmontar=DESTRUIR

# Opción 2: sin volver a correr nada
gh workflow run "Desmontar AWS (borra todo)" --ref main -f confirmacion=DESTRUIR
```

Quedan a mano, porque ningún flujo puede borrar su propia identidad ni su estado:

```bash
cd infra/bootstrap && terraform destroy -var-file=mi.tfvars     # alerta de gasto, bucket del estado, rol de GitHub
aws iam list-access-keys --user-name <usuario-administrador>    # luego borre la clave con delete-access-key
```

Verifique que no queda nada: consola de S3 sin buckets del proyecto, EMR sin clústeres activos y Budgets sin presupuestos del proyecto.

### Protecciones contra el gasto

El clúster se apaga solo tras 30 minutos sin pasos; el flujo lo destruye siempre (`if: always()`) y comprueba que no queden clústeres activos;
el tope mensual de US$ 15 avisa por correo al 50 %, 80 % y 100 %. Un clúster olvidado cuesta ≈ US$ 12 por día. Más detalle, capas de Terraform y
permisos del rol en `infra/README.md`.

---

## Camino B: reproducir en local, sin AWS

Requisitos: Java 17 (Spark 3.5 también funciona con Java 21), Python 3.10 o superior, ~1 GB libres para el data lake y ~600 MB temporales para la
prueba de escalabilidad. En Windows se necesitan además `winutils.exe` y `hadoop.dll` de Hadoop 3.3.x en `%HADOOP_HOME%\bin` (en Linux o WSL no).

```bash
git clone https://github.com/brenpc1443/dengue-geresa-bigdata.git
cd dengue-geresa-bigdata
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

**Prueba rápida con la muestra** (2 000 casos de Trujillo sin localidad, clima 2023-2024 y dos PDF; no descarga nada; la etapa 9 no corre porque
el clima de la muestra empieza en 2023):

```bash
FUENTES_DIR=muestra DATALAKE_URI=file://$PWD/datalake/muestra ./run_pipeline.sh 1 2 3 4 5
```

**Corrida completa con los datos reales** (un solo comando: la etapa 0 descarga las fuentes, ≈ 450 MB, y las demás las procesan):

```bash
FUENTES_DIR=datos DATALAKE_URI=file://$PWD/datalake ./run_pipeline.sh
```

Para correr solo algunas etapas: `./run_pipeline.sh 2 5`. Cada etapa escribe su log en `resultados/logs/` y su reporte en `resultados/NN_*.json`.

Para comprobar que las fuentes son las mismas del proyecto, la etapa 0 compara al final los hash con `resultados/01_ingesta_manifiesto.json` y avisa
si alguna cambió (el portal reemplaza el archivo cuando actualiza el dataset). Una de las 1 103 notas (`rumores_202091.pdf`) da 404 en el servidor: es lo esperado.

Variables de entorno:

| Variable | Por defecto | Ejemplo en la VM del curso |
|---|---|---|
| `DATALAKE_URI` | `file:///…/datalake` (junto al repositorio) | `hdfs://localhost:9000/datalake` |
| `SPARK_MASTER` | `local[*]` | `yarn` |
| `SPARK_DRIVER_MEMORY` | `3g` | `2g` |
| `FUENTES_DIR` | `../../datos` | `~/BigData_UPAO/datos` |

El mismo código corre sin cambios en local, en HDFS y en S3: solo cambia `DATALAKE_URI`. El data lake tiene tres zonas:
`raw/<fuente>/fecha_obtencion=AAAA-MM-DD/` (Bronce, solo lectura), `processed/<tabla>/ano=AAAA/` (Plata) y `curated/<tabla>/` (Oro).

---

## Tablero

Cinco indicadores (casos semanales frente al umbral de 17, temperatura, casos por distrito, % de casos con signos de alarma o graves y semanas sobre el umbral por año)
sobre el esquema estrella. Dos formas de verlo:

```bash
# Foto estática (ya generada por el pipeline en docs/index.html; no consulta AWS)
python tablero/exportar_html.py                      # regenerarla requiere credenciales de AWS y el esquema estrella creado

# En vivo, con Streamlit sobre Athena
pip install -r tablero/requirements.txt
AWS_PROFILE=<perfil> streamlit run tablero/app.py
```

Detalle y límites en `tablero/README.md`.

## Pruebas sin AWS (gratuitas, no necesitan cuenta)

| Comando | Qué comprueba |
|---|---|
| `bash infra/pruebas/verificar_todo.sh` | `terraform fmt` y `validate`, las pruebas `terraform test` con proveedor simulado, `tflint`, `checkov`, `actionlint`, compilación de Python y sintaxis de shell |
| `bash infra/pruebas/integracion_moto.sh` | Aplica `bootstrap` y `base` contra **moto** (AWS simulado), verifica las propiedades de seguridad y los destruye |
| `bash infra/pruebas/pipeline_s3_moto.sh` | Corre las etapas 1 a 8 sobre `s3a://` con PySpark 3.5.8 y comprueba el contenido de S3 |

Requieren Terraform 1.17.2, tflint, actionlint y un entorno Python con `moto[server]`, `boto3`, `checkov` y `pyspark==3.5.8`. Cada cambio en `infra/`, `src/` o los flujos
dispara `Validar infraestructura` en GitHub Actions, que corre las pruebas de Terraform y el análisis estático.

## Estructura del repositorio

```
├── run_pipeline.sh            camino B: corre las etapas 0 a 10 con Spark local
├── requirements.txt
├── src/
│   ├── comun.py               rutas (DATALAKE_URI), esquemas, semana epidemiológica
│   ├── 00_descarga.py         descarga las tres fuentes oficiales y compara sus hash
│   ├── 01_ingesta.py          fuentes -> raw/ + manifiesto SHA-256 (local, HDFS o S3)
│   ├── 02_limpieza_dengue.py  raw -> processed/casos (Parquet por año) + reglas de calidad
│   ├── 03_limpieza_clima.py   raw -> processed/clima_diario (°F->°C, pulgadas->mm, centinelas)
│   ├── 04_extraccion_rumores.py  PDF -> processed/notas_cdc (pypdf en una UDF de Spark)
│   ├── 05_integracion.py      calendario ⟕ casos ⟕ clima ⟕ notas por año y semana -> curated/
│   ├── 06_optimizacion.py     CSV vs Parquet particionado; sort-merge vs broadcast join
│   ├── 07_escalabilidad.py    réplicas x1, x10, x50, x100
│   ├── 08_eda.py              figuras del análisis exploratorio
│   ├── 09_modelo_base.py      regresión logística (Spark MLlib)
│   └── 10_modelo_definitivo.py  validación cruzada por años, selección y umbral
├── dw/                        esquema estrella en Athena (SQL + construir_estrella.py)
├── tablero/                   tablero Streamlit y foto estática (exportar_html.py)
├── infra/                     Terraform (bootstrap, base, computo), scripts de EMR y pruebas
├── .github/workflows/         pipeline_aws.yml, desmontar_aws.yml, validar_infra.yml
├── docs/                      diagrama de arquitectura y foto del tablero (index.html)
├── muestra/                   muestra pequeña de las tres fuentes
└── resultados/                reportes JSON, figuras y logs (corrida local del 11/10 y corridas en AWS)
```

## Resultados de referencia

Corrida local del 11/10/2026 y corrida final en AWS del 02/12/2026 (las etapas 2 a 9 dieron los mismos resultados en ambas):

- 1 029 421 casos válidos (100 %); 14 edades fuera de rango anuladas; 152 091 filas idénticas conservadas.
- 6 660 notas extraídas de 1 103 PDF; 47 notas de dengue en La Libertad (precisión 95.7 % en revisión manual).
- Línea base: inicio del brote 2023 en la SE09, primera acción de control en la SE19 (10 semanas).
- Optimización: consulta 2.98× más rápida con Parquet particionado; join 1.32× más rápido con broadcast.
- Escalabilidad ×100 (102.9 millones de filas): 137 s en local; en EMR, 76.8 s con 1 nodo core, 49.0 s con 2 y 35.0 s con 4.
- Modelo base: AUC-PR 0.944, sensibilidad 0.933, precisión 0.741; alerta del brote 2023 dos semanas antes del inicio.
- Modelo definitivo (etapa 10, prueba 2015-2024): AUC-PR 0.970; con el umbral 0.30, precisión 0.578.
- Esquema estrella: 11 352 hechos (provincia de Trujillo, 2018-2024); el umbral de alerta del tablero es de 17 casos por semana.
- Costo de cómputo en AWS de las seis corridas: ≈ US$ 0.75 (94 minutos de clúster; estimado con las tarifas de la API de precios, no es la factura).

## Límites que conviene conocer

- La descarga automática (etapas 0 y 1 dentro del flujo) se probó en local, no dentro de GitHub Actions: en las corridas de AWS `raw/` ya tenía datos.
- Si `raw/` ya tiene datos, el flujo no vuelve a descargar: reingestar con otra fecha duplicaría los casos en la etapa 2, que lee todas las carpetas `fecha_obtencion=*`.
- Los datos de dengue son por caso (edad, sexo, distrito, semana): con la edad exacta, el 35.1 % de los casos de Trujillo es único. El repositorio solo lleva una muestra de 2 000 casos
  del dataset público; los datos completos y el data lake no se suben (están en `.gitignore`).
- El PR de resultados solo se abre solo si se activa el permiso de Actions (ver el paso A5).
