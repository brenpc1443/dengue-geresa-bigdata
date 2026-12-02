"""Construye el esquema estrella de la capa Oro con Athena (CTAS) y lo valida.

Uso:  AWS_PROFILE=<perfil> python dw/construir_estrella.py <bucket-del-lago>
Es repetible: antes de cada tabla borra la tabla del catálogo y sus archivos en curated/dw/.
Requiere que Plata (processed/casos) y las tablas de Oro (serie_semanal_trujillo, casos_semana_distrito) existan.
Usa el grupo de trabajo "dengue" y la base "dengue" (creados por infra/base).
"""
import pathlib
import sys
import time

import boto3

BUCKET = sys.argv[1]
DIR = pathlib.Path(__file__).parent
athena, s3 = boto3.client("athena"), boto3.client("s3")


def ejecutar(sql):
    i = athena.start_query_execution(QueryString=sql, WorkGroup="dengue",
                                     QueryExecutionContext={"Database": "dengue"})["QueryExecutionId"]
    while True:
        e = athena.get_query_execution(QueryExecutionId=i)["QueryExecution"]
        if e["Status"]["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if e["Status"]["State"] != "SUCCEEDED":
        raise SystemExit(f"FALLÓ: {e['Status'].get('StateChangeReason')}\n{sql[:300]}")
    return i


def borrar_prefijo(prefijo):
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefijo):
        objs = [{"Key": o["Key"]} for o in p.get("Contents", [])]
        if objs:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})


def leer(sql):
    filas = athena.get_query_results(QueryExecutionId=ejecutar(sql))["ResultSet"]["Rows"]
    return [[c.get("VarCharValue") for c in f["Data"]] for f in filas]


ejecutar((DIR / "00_plata_casos.sql").read_text(encoding="utf8").replace("{BUCKET}", BUCKET))
for f in sorted(DIR.glob("0[1-9]_*.sql")):
    nombre = f.stem.split("_", 1)[1]
    ejecutar(f"DROP TABLE IF EXISTS {nombre}")
    borrar_prefijo(f"curated/dw/{nombre}/")
    for sentencia in f.read_text(encoding="utf8").replace("{BUCKET}", BUCKET).split(";\n"):
        if sentencia.strip():
            ejecutar(sentencia)
    print("creada", nombre)

print("\nValidación")
fallos = 0
for q in (DIR / "99_validar.sql").read_text(encoding="utf8").split(";\n"):
    if not q.strip():
        continue
    cab, *filas = leer(q)
    print("  ", dict(zip(cab, filas[0])))
    v = dict(zip(cab, filas[0]))
    if "casos_en_hechos" in v and v["casos_en_hechos"] != v["casos_esperados"]:
        fallos += 1
    if any(k.startswith(("hechos_sin", "semanas_distinto")) and x != "0" for k, x in v.items()):
        fallos += 1
sys.exit(1 if fallos else 0)
