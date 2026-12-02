"""Etapa 10 - Modelo definitivo de alerta temprana (sección 4.3), con Spark MLlib.

Misma pregunta y misma partición temporal que el modelo base (etapa 9):
  ¿la provincia de Trujillo superará 17 casos/semana en alguna de las 4 semanas siguientes?
  entrenamiento 2000-2014 | prueba 2015-2024 (la prueba se usa UNA vez, al final).

Qué se compara y cómo se elige (sin mirar la prueba):
  * Tres familias: regresión logística (el modelo base), bosque aleatorio y árboles con gradiente.
  * Dos conjuntos de variables: las del modelo base y esas más el clima de 8 a 12 semanas antes
    (el EDA mostró que la temperatura se adelanta unas 9 semanas a los casos).
  * Hiperparámetros: una rejilla pequeña por familia.
  * Validación cruzada con ventana creciente por años (los datos son una serie de tiempo; mezclar al azar
    filtraría el futuro): se valida en 2003-2005, 2006-2008, 2009-2011 y 2012-2014 y se entrena solo con lo
    anterior, dejando 4 semanas de separación porque la etiqueta mira 4 semanas hacia adelante.
  * Criterio: AUC-PR medio de los pliegues que tienen semanas de brote (adecuado al desbalance).
  * Umbral de decisión: se elige con las predicciones fuera de muestra de la validación cruzada, buscando la
    mayor precisión que mantenga una sensibilidad >= 0.90, porque un falso negativo (brote sin alerta) es
    más grave que una falsa alarma (sección 5.3).
Métricas finales en la prueba: AUC-PR, AUC-ROC, precisión, sensibilidad, F1 y semanas de anticipación,
frente al modelo base y a la regla actual (persistencia).
"""
import importlib
import itertools
import math
import time

import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window, functions as F

from comun import UMBRAL_BROTE, guardar_json, ruta, sesion

base = importlib.import_module("09_modelo_base")      # reutiliza la preparación de datos y las métricas
HORIZONTE, FIN_ENTRENAMIENTO = base.HORIZONTE, base.FIN_ENTRENAMIENTO
SENSIBILIDAD_MINIMA = 0.90
SEMILLA = 42
PLIEGUES = [(2003, 2005), (2006, 2008), (2009, 2011), (2012, 2014)]
CLIMA_VARS = ["temp_media_c", "humedad_rel_pct", "precipitacion_mm"]
REZAGOS = [f"{v}_8a12s" for v in CLIMA_VARS]
CONJUNTOS = {"base": base.VARIABLES, "con_rezagos_8a12": base.VARIABLES + REZAGOS}
REJILLAS = {
    "regresion_logistica": [dict(regParam=a, elasticNetParam=b) for a, b in itertools.product([0.001, 0.01, 0.1], [0.0, 0.5])],
    "bosque_aleatorio": [dict(numTrees=a, maxDepth=b) for a, b in itertools.product([50, 150], [3, 5])],
    "arboles_con_gradiente": [dict(maxIter=a, maxDepth=b) for a, b in itertools.product([30, 60], [2, 3])],
}


def preparar_extendido(serie):
    """Variables del modelo base más el clima promedio de 8 a 12 semanas antes, y un índice de semana."""
    w = Window.orderBy("ano", "semana")
    for v in CLIMA_VARS:
        serie = serie.withColumn(f"{v}_8a12s", F.avg(v).over(w.rowsBetween(-12, -8)))
    df = base.preparar(serie)
    return df.withColumn("idx", F.row_number().over(Window.orderBy("ano", "semana")) - 1)


def construir(familia, params, variables):
    clima = [v for v in variables if v.startswith(("temp", "humedad", "precip"))]
    etapas = [Imputer(inputCols=clima, outputCols=clima, strategy="median"),
              VectorAssembler(inputCols=variables, outputCol="x"),
              StandardScaler(inputCol="x", outputCol="features", withMean=True, withStd=True)]
    comunes = dict(featuresCol="features", labelCol="label", weightCol="peso")
    if familia == "regresion_logistica":
        clf = LogisticRegression(maxIter=100, **comunes, **params)
    elif familia == "bosque_aleatorio":
        clf = RandomForestClassifier(seed=SEMILLA, **comunes, **params)
    else:
        clf = GBTClassifier(seed=SEMILLA, stepSize=0.1, **comunes, **params)
    return Pipeline(stages=etapas + [clf])


def con_peso(d):
    """Pesos por clase: las semanas con brote próximo son minoría (se calculan con el propio conjunto)."""
    pos = d.filter("label = 1").count() / d.count()
    return d.withColumn("peso", F.when(F.col("label") == 1, 0.5 / pos).otherwise(0.5 / (1 - pos)))


def auc_pr(pred):
    return BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="probability",
                                         metricName="areaUnderPR").evaluate(pred)


def con_umbral(pred, umbral, nombre="prediction_umbral"):
    p1 = vector_to_array("probability")[1]
    return pred.withColumn(nombre, (p1 >= umbral).cast("double"))


def partes_pliegue(df, ini, fin):
    """Entrenamiento (todo lo anterior, con 4 semanas de separación) y validación (años ini..fin)."""
    vmin = df.filter(F.col("ano") == ini).agg(F.min("idx")).first()[0]
    train = df.filter(F.col("idx") < vmin - HORIZONTE)
    val = df.filter((F.col("ano") >= ini) & (F.col("ano") <= fin))
    return train, val


def main():
    t0 = time.perf_counter()
    spark = sesion("10_modelo_definitivo")
    df = preparar_extendido(spark.read.parquet(ruta("curated", "serie_semanal_trujillo"))).cache()
    train_full = df.filter(F.col("ano") <= FIN_ENTRENAMIENTO)
    test = df.filter(F.col("ano") > FIN_ENTRENAMIENTO)
    pliegues = {(i, f): partes_pliegue(df.filter(F.col("ano") <= FIN_ENTRENAMIENTO), i, f) for i, f in PLIEGUES}
    info_pliegues = []
    for (i, f), (tr, va) in pliegues.items():
        info_pliegues.append({"validacion": f"{i}-{f}", "filas_entrenamiento": tr.count(), "filas_validacion": va.count(),
                              "positivos_entrenamiento": tr.filter("label = 1").count(),
                              "positivos_validacion": va.filter("label = 1").count()})
    print(info_pliegues)

    # ---------------------------------------------------------------- validación cruzada
    resultados = []
    for familia, rejilla in REJILLAS.items():
        for nombre_set, variables in CONJUNTOS.items():
            for params in rejilla:
                aucs = []
                for (i, f), (tr, va) in pliegues.items():
                    if va.filter("label = 1").count() == 0:
                        aucs.append(None)                     # sin brotes en la validación: AUC-PR no definida
                        continue
                    m = construir(familia, params, variables).fit(con_peso(tr))
                    aucs.append(round(auc_pr(m.transform(va)), 4))
                validos = [a for a in aucs if a is not None]
                resultados.append({"familia": familia, "variables": nombre_set, "parametros": params,
                                   "auc_pr_por_pliegue": aucs,
                                   "auc_pr_medio": round(sum(validos) / len(validos), 4) if validos else None})
        print(familia, "listo", round(time.perf_counter() - t0), "s")
    resultados.sort(key=lambda r: -(r["auc_pr_medio"] or -1))
    mejor = resultados[0]
    mejor_por_familia = {fam: next(r for r in resultados if r["familia"] == fam) for fam in REJILLAS}

    # ---------------------------------------------------------------- umbral con predicciones fuera de muestra
    oof = []
    for (i, f), (tr, va) in pliegues.items():
        if va.filter("label = 1").count() == 0:
            continue
        m = construir(mejor["familia"], mejor["parametros"], CONJUNTOS[mejor["variables"]]).fit(con_peso(tr))
        oof += [(float(r["p"]), float(r["label"])) for r in
                m.transform(va).select(vector_to_array("probability")[1].alias("p"), "label").collect()]
    oof = pd.DataFrame(oof, columns=["p", "label"])
    barrido = []
    for u in [round(x * 0.05, 2) for x in range(1, 20)]:
        pred = oof["p"] >= u
        vp = int(((pred) & (oof.label == 1)).sum()); fp = int(((pred) & (oof.label == 0)).sum())
        fn = int(((~pred) & (oof.label == 1)).sum())
        barrido.append({"umbral": u, "precision": round(vp / (vp + fp), 3) if vp + fp else 0.0,
                        "sensibilidad": round(vp / (vp + fn), 3) if vp + fn else 0.0})
    aptos = [b for b in barrido if b["sensibilidad"] >= SENSIBILIDAD_MINIMA]
    umbral = max(aptos, key=lambda b: (b["precision"], b["umbral"]))["umbral"] if aptos else 0.5

    # ---------------------------------------------------------------- prueba (una sola vez)
    def ajustar_y_probar(familia, params, variables):
        modelo = construir(familia, params, variables).fit(con_peso(train_full))
        return modelo, modelo.transform(con_peso(test)).cache()

    modelo, pred = ajustar_y_probar(mejor["familia"], mejor["parametros"], CONJUNTOS[mejor["variables"]])
    pred_u = con_umbral(pred, umbral)
    otras = {}
    for fam, r in mejor_por_familia.items():
        if fam == mejor["familia"] and r is mejor:
            continue
        _, p = ajustar_y_probar(fam, r["parametros"], CONJUNTOS[r["variables"]])
        otras[fam] = {"variables": r["variables"], "parametros": r["parametros"], "auc_pr_cv": r["auc_pr_medio"],
                      "prueba": base.metricas(p)}
    # modelo base (etapa 9) y regla actual, recalculados aquí para comparar sobre la misma prueba
    mb = construir("regresion_logistica", dict(regParam=0.01, elasticNetParam=0.0), base.VARIABLES).fit(con_peso(train_full))
    pred_base = mb.transform(con_peso(test))
    regla = (test.withColumn("prediction_regla", (F.col("casos") > UMBRAL_BROTE).cast("double"))
             .withColumn("score_regla", F.col("log_casos")))

    clf = modelo.stages[-1]
    variables = CONJUNTOS[mejor["variables"]]
    if mejor["familia"] == "regresion_logistica":
        imp = [(v, round(float(c), 3)) for v, c in zip(variables, clf.coefficients.toArray())]
    else:
        imp = [(v, round(float(c), 3)) for v, c in zip(variables, clf.featureImportances.toArray())]
    imp.sort(key=lambda x: -abs(x[1]))

    informe = {
        "diseno": {"particion": "entrenamiento 2000-2014, prueba 2015-2024", "pliegues_validacion_cruzada": info_pliegues,
                   "separacion_entre_entrenamiento_y_validacion_semanas": HORIZONTE, "criterio_de_seleccion": "AUC-PR medio en validación cruzada",
                   "regla_del_umbral": f"mayor precisión con sensibilidad >= {SENSIBILIDAD_MINIMA} en las predicciones fuera de muestra",
                   "rejillas": REJILLAS, "conjuntos_de_variables": {k: len(v) for k, v in CONJUNTOS.items()},
                   "configuraciones_evaluadas": len(resultados)},
        "validacion_cruzada_ordenada": resultados,
        "seleccion": {"familia": mejor["familia"], "variables": mejor["variables"], "parametros": mejor["parametros"],
                      "auc_pr_cv": mejor["auc_pr_medio"], "umbral_elegido": umbral},
        "barrido_de_umbrales_cv": barrido,
        "prueba": {
            "filas_prueba": test.count(), "positivos_prueba": test.filter("label = 1").count(),
            "modelo_definitivo_umbral_0_5": base.metricas(pred),
            "modelo_definitivo_umbral_elegido": {"umbral": umbral, **base.metricas(pred_u, "prediction_umbral", "probability")},
            "modelo_base_regresion_logistica": base.metricas(pred_base),
            "regla_actual_persistencia": base.metricas(regla, "prediction_regla", "score_regla"),
            "otras_familias_mejor_configuracion": otras,
        },
        "anticipacion_modelo_definitivo_umbral_elegido": base.anticipacion(pred_u, "prediction_umbral"),
        "anticipacion_modelo_base": base.anticipacion(mb.transform(con_peso(test)), "prediction"),
        "anticipacion_regla": base.anticipacion(regla, "prediction_regla"),
        "importancia_de_variables": imp,
        "probabilidad_2023_se1_se12": [
            {"semana": r["semana"], "casos": r["casos"], "prob": round(float(r["p"]), 3)}
            for r in pred.filter("ano = 2023 AND semana <= 12").orderBy("semana")
            .select("semana", "casos", vector_to_array("probability")[1].alias("p")).collect()],
        "segundos": round(time.perf_counter() - t0, 1),
    }
    guardar_json("10_modelo_definitivo.json", informe)
    print({k: informe[k] for k in ("seleccion",)})
    print({k: v for k, v in informe["prueba"].items() if k != "otras_familias_mejor_configuracion"})
    spark.stop()


if __name__ == "__main__":
    main()
