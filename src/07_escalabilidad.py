"""Etapa 7 - Prueba de escalabilidad (sección 3.7).

Para que la lectura también crezca con el volumen, la réplica se escribe en el data lake
(DATALAKE_URI/scratch/escalabilidad), no en el disco de una máquina: así la leen todos los workers
del clúster y funciona igual con file://, hdfs:// y s3a://. La copia usa el sistema de archivos de
Hadoop. En S3, la carpeta scratch/ tiene una regla de ciclo de vida que la borra a los 2 días.
  1. el CSV real de dengue se convierte una vez a un archivo Parquet con el mismo esquema crudo
     (todas las columnas como texto) y se copia 100 veces -> scratch/escalabilidad/replica/
  2. el factor N lee N de esas copias (N x 1 029 421 filas) y ejecuta el pipeline de casos:
     limpieza y reglas de calidad -> conteo de validez -> agregación semanal -> join con clima
     y notas -> escritura de la tabla integrada.
Antes de medir se hace una corrida de calentamiento (x1) para no cargar el arranque de la JVM
al primer factor.

La réplica es temporal: se borra al terminar, no entra al data lake ni al análisis ni al modelo.
Uso: python 07_escalabilidad.py 1 10 50 100
"""
import json
import sys
import urllib.request
from importlib import import_module

from pyspark.sql import functions as F

from comun import Cronometro, ESQUEMA_DENGUE_RAW, guardar_json, ruta, sesion

limpieza = import_module("02_limpieza_dengue")
integracion = import_module("05_integracion")


def metricas_ui(spark):
    """Lee de la API REST de la Spark UI la memoria pico, los bytes leídos y el tiempo de CPU."""
    sc = spark.sparkContext
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    get = lambda p: json.load(urllib.request.urlopen(base + p))
    ejecutores = get("/allexecutors")
    etapas = get("/stages")
    pico = max((e.get("peakMemoryMetrics", {}).get("JVMHeapMemory", 0) for e in ejecutores), default=0)
    return {"heap_jvm_pico_mib": round(pico / 2**20, 1),
            "leido_de_disco_mib": round(sum(s.get("inputBytes", 0) for s in etapas) / 2**20, 1),
            "tiempo_cpu_tareas_s": round(sum(s.get("executorCpuTime", 0) for s in etapas) / 1e9, 1)}


def _hadoop(spark, uri):
    """Sistema de archivos de Hadoop que corresponde a una URI (file://, hdfs://, s3a://)."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(conf), p, jvm, conf


def preparar_replica(base_uri, copias):
    spark = sesion("07_preparar_replica")
    fs, raiz, jvm, conf = _hadoop(spark, base_uri)
    fs.delete(raiz, True)                       # parte de cero si quedó algo de una corrida anterior
    limpieza.leer_raw(spark).coalesce(1).write.mode("overwrite").parquet(base_uri + "/base")
    partes = [st.getPath() for st in fs.listStatus(jvm.org.apache.hadoop.fs.Path(base_uri + "/base"))
              if st.getPath().getName().startswith("part-") and st.getPath().getName().endswith(".parquet")]
    origen = partes[0]
    tamano = fs.getFileStatus(origen).getLen()
    carpeta = jvm.org.apache.hadoop.fs.Path(base_uri + "/replica")
    fs.mkdirs(carpeta)
    uris = []
    for i in range(copias):
        destino = jvm.org.apache.hadoop.fs.Path(carpeta, f"copia_{i:03d}.parquet")
        jvm.org.apache.hadoop.fs.FileUtil.copy(fs, origen, fs, destino, False, conf)
        uris.append(destino.toString())
    spark.stop()
    return uris, tamano


def borrar_scratch(base_uri):
    spark = sesion("07_limpiar_scratch")
    fs, raiz, _, _ = _hadoop(spark, base_uri)
    fs.delete(raiz, True)
    spark.stop()


def ejecutar(archivos, factor, salida):
    spark = sesion(f"07_escalabilidad_x{factor}")
    reloj = Cronometro()
    raw = spark.read.schema(ESQUEMA_DENGUE_RAW).parquet(*archivos[:factor])
    df, _ = limpieza.limpiar(raw)
    validos = df.filter("valido").select(*limpieza.COLUMNAS_PROCESSED)

    filas, n_validos = df.agg(F.count(F.lit(1)), F.sum(F.col("valido").cast("int"))).first()
    t_calidad = reloj()
    clima = spark.read.parquet(ruta("processed", "clima_diario"))
    notas = spark.read.parquet(ruta("processed", "notas_cdc"))
    serie, _ = integracion.integrar(spark, validos, clima, notas)
    serie.coalesce(1).write.mode("overwrite").parquet(salida)
    casos_trujillo = spark.read.parquet(salida).agg(F.sum("casos")).first()[0]
    total = reloj()
    r = {"factor": factor, "filas": filas, "filas_validas": n_validos,
         "segundos_calidad": t_calidad, "segundos_total": total,
         "filas_por_segundo": int(filas / total), "casos_trujillo_en_serie": casos_trujillo,
         **metricas_ui(spark)}
    spark.stop()
    return r


def main():
    factores = [int(x) for x in sys.argv[1:]] or [1, 10, 100]
    resultados = {}
    base_uri = ruta("scratch", "escalabilidad")
    try:
        archivos, bytes_copia = preparar_replica(base_uri, max(factores))
        resultados["bytes_por_copia_parquet"] = bytes_copia
        ejecutar(archivos, 1, base_uri + "/calentamiento")
        for f in factores:
            r = ejecutar(archivos, f, f"{base_uri}/serie_x{f}")
            # control: la serie integrada debe tener exactamente N veces los casos reales
            r["control_casos_ok"] = r["casos_trujillo_en_serie"] == 70564 * f
            r["volumen_csv_equivalente_mib"] = round(108_550_394 * f / 2**20, 1)
            print(json.dumps(r, ensure_ascii=False))
            resultados[f"x{f}"] = r
            guardar_json("07_escalabilidad.json", resultados)
    finally:
        borrar_scratch(base_uri)                # la réplica es temporal: no queda en el lago


if __name__ == "__main__":
    main()
