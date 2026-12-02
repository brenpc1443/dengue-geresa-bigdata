"""Comprueba, contra un AWS simulado (moto), que lo que Terraform creó tiene las propiedades de seguridad y costo esperadas.

Uso:  python verificar_moto.py <bucket_lago> [cluster_id]   (sin cluster_id se omite la parte de EMR)
Requiere un servidor moto en AWS_ENDPOINT_URL (http://localhost:5000) y las variables AWS_* de prueba.
"""
import json
import sys

import boto3

bucket = sys.argv[1]
cluster_id = sys.argv[2] if len(sys.argv) > 2 else None
fallos = []


def comprobar(nombre, condicion, detalle=""):
    print(("  OK   " if condicion else "  FALLA ") + nombre + (f"  [{detalle}]" if detalle and not condicion else ""))
    if not condicion:
        fallos.append(nombre)


s3 = boto3.client("s3")
print("S3")
pab = s3.get_public_access_block(Bucket=bucket)["PublicAccessBlockConfiguration"]
comprobar("el bucket bloquea todo acceso público", all(pab.values()), str(pab))
sse = s3.get_bucket_encryption(Bucket=bucket)["ServerSideEncryptionConfiguration"]["Rules"][0]
comprobar("cifrado SSE-S3 (AES256)", sse["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] == "AES256")
reglas = {r["ID"]: r for r in s3.get_bucket_lifecycle_configuration(Bucket=bucket)["Rules"]}
comprobar("scratch/ expira a los 2 días", reglas["scratch-2-dias"]["Expiration"]["Days"] == 2)
comprobar("logs/ expira a los 14 días", reglas["logs-14-dias"]["Expiration"]["Days"] == 14)
politica = json.loads(s3.get_bucket_policy(Bucket=bucket)["Policy"])
comprobar("la política deniega el tráfico sin TLS",
          any(st["Effect"] == "Deny" and "aws:SecureTransport" in json.dumps(st["Condition"]) for st in politica["Statement"]))

print("Glue y Athena")
glue = boto3.client("glue")
tablas = {t["Name"]: t for t in glue.get_tables(DatabaseName="dengue")["TableList"]}
comprobar("el catálogo solo tiene las 2 tablas agregadas", set(tablas) == {"casos_semana_distrito", "serie_semanal_trujillo"}, str(set(tablas)))
comprobar("las tablas apuntan a curated/", all("/curated/" in t["StorageDescriptor"]["Location"] for t in tablas.values()))
wg = boto3.client("athena").get_work_group(WorkGroup="dengue")["WorkGroup"]["Configuration"]
comprobar("Athena corta consultas de más de 1 GiB", wg.get("BytesScannedCutoffPerQuery") == 1073741824, str(wg))

print("Red")
ec2 = boto3.client("ec2")
subredes = [s for s in ec2.describe_subnets()["Subnets"] if any(t["Key"] == "for-use-with-amazon-emr-managed-policies" for t in s.get("Tags", []))]
comprobar("existe la subred etiquetada para EMR", len(subredes) == 1)

if cluster_id:
    print("EMR")
    emr = boto3.client("emr")
    c = emr.describe_cluster(ClusterId=cluster_id)["Cluster"]
    grupos = {g["InstanceGroupType"]: g for g in emr.list_instance_groups(ClusterId=cluster_id)["InstanceGroups"]}
    comprobar("versión de EMR 7.14.0", c["ReleaseLabel"] == "emr-7.14.0", c["ReleaseLabel"])
    comprobar("primario On-Demand", grupos["MASTER"]["Market"] == "ON_DEMAND", grupos["MASTER"]["Market"])
    comprobar("core Spot", grupos["CORE"]["Market"] == "SPOT", grupos["CORE"]["Market"])
    comprobar("2 nodos core", grupos["CORE"]["RequestedInstanceCount"] == 2)
    comprobar("tipo m5.xlarge", grupos["CORE"]["InstanceType"] == "m5.xlarge" and grupos["MASTER"]["InstanceType"] == "m5.xlarge")
    comprobar("autoapagado a los 1800 s", c.get("AutoTerminationPolicy", {}).get("IdleTimeout") == 1800, str(c.get("AutoTerminationPolicy")))
    comprobar("sin protección contra terminación", c["TerminationProtected"] is False)

else:
    print("EMR: omitido (moto no puede crear clústeres; ver pruebas de terraform test)")

print()
if fallos:
    print(f"{len(fallos)} comprobación(es) fallaron: {fallos}")
    sys.exit(1)
print("Todas las comprobaciones pasaron.")
