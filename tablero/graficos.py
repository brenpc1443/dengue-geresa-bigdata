"""Datos y gráficos del tablero, compartidos por la aplicación en vivo (app.py) y la foto estática (exportar_html.py).

Lee el esquema estrella de la base "dengue" con Athena. Sin dependencias de Streamlit.
Variables opcionales: AWS_REGION (us-east-1), ATHENA_WORKGROUP (dengue), ATHENA_DATABASE (dengue).
"""
import os
import time

import altair as alt
import boto3
import pandas as pd

REGION = os.environ.get("AWS_REGION", "us-east-1")
GRUPO = os.environ.get("ATHENA_WORKGROUP", "dengue")
BASE = os.environ.get("ATHENA_DATABASE", "dengue")
MIN_CASOS_PCT = 30  # un porcentaje anual con menos casos que esto no es interpretable
UMBRAL = 17  # casos/semana: máximo semanal de la provincia de Trujillo en 2018-2022 (línea base del informe)

# Paleta de referencia validada: un tono azul para magnitud y naranja para el segundo contexto (temperatura).
AZUL, NARANJA, GRIS, TEXTO = "#257de0", "#f47230", "#666666", "#191919"


def consultar(sql: str) -> pd.DataFrame:
    athena = boto3.Session(region_name=REGION).client("athena")
    qid = athena.start_query_execution(QueryString=sql, WorkGroup=GRUPO,
                                       QueryExecutionContext={"Database": BASE})["QueryExecutionId"]
    while True:
        e = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if e["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(0.5)
    if e["State"] != "SUCCEEDED":
        raise RuntimeError(f"Athena {e['State']}: {e.get('StateChangeReason')}")
    filas, token = [], None
    while True:
        kw = {"QueryExecutionId": qid, **({"NextToken": token} if token else {})}
        r = athena.get_query_results(**kw)
        filas += [[c.get("VarCharValue") for c in f["Data"]] for f in r["ResultSet"]["Rows"]]
        token = r.get("NextToken")
        if not token:
            break
    return pd.DataFrame(filas[1:], columns=filas[0])


def semanal(consulta=consultar) -> pd.DataFrame:
    df = consulta("""
        SELECT t.tiempo_id, t.ano, t.semana, CAST(t.inicio_semana AS varchar) AS inicio_semana,
               coalesce(sum(f.casos), 0) AS casos, max(c.temp_media_c) AS temp_media_c
        FROM dim_tiempo t
        LEFT JOIN fact_casos f ON f.tiempo_id = t.tiempo_id
        LEFT JOIN dim_clima c ON c.tiempo_id = t.tiempo_id
        GROUP BY 1, 2, 3, 4 ORDER BY 1""")
    df = df.astype({"ano": int, "semana": int, "casos": int})
    df["inicio_semana"] = pd.to_datetime(df["inicio_semana"])
    df["temp_media_c"] = pd.to_numeric(df["temp_media_c"])
    df["sobre_umbral"] = df["casos"] > UMBRAL
    return df


def por_distrito(consulta=consultar) -> pd.DataFrame:
    df = consulta("""
        SELECT t.ano, d.distrito, sum(f.casos) AS casos
        FROM fact_casos f JOIN dim_tiempo t ON t.tiempo_id = f.tiempo_id
        JOIN dim_distrito d ON d.ubigeo = f.ubigeo GROUP BY 1, 2""")
    return df.astype({"ano": int, "casos": int})


def por_gravedad(consulta=consultar) -> pd.DataFrame:
    df = consulta("""
        SELECT t.ano, p.diagnostico, sum(f.casos) AS casos
        FROM fact_casos f JOIN dim_tiempo t ON t.tiempo_id = f.tiempo_id
        JOIN dim_perfil p ON p.perfil_id = f.perfil_id GROUP BY 1, 2""")
    return df.astype({"ano": int, "casos": int})


def _eje_x(s: pd.DataFrame):
    return alt.X("inicio_semana:T", title=None,
                 scale=alt.Scale(domain=[s["inicio_semana"].min().isoformat(), s["inicio_semana"].max().isoformat()]))


def g_casos(s: pd.DataFrame):
    """1 · Casos semanales frente al umbral."""
    linea = alt.Chart(s).mark_line(color=AZUL, strokeWidth=2).encode(
        x=_eje_x(s), y=alt.Y("casos:Q", title="Casos por semana"),
        tooltip=[alt.Tooltip("inicio_semana:T", title="Semana que inicia"), alt.Tooltip("casos:Q", title="Casos"),
                 alt.Tooltip("sobre_umbral:N", title="Sobre el umbral")])
    regla = alt.Chart(pd.DataFrame({"y": [UMBRAL]})).mark_rule(color=GRIS, strokeDash=[6, 4]).encode(y="y:Q")
    etiqueta = alt.Chart(pd.DataFrame({"y": [UMBRAL], "t": [f"Umbral: {UMBRAL} casos/semana"]})).mark_text(
        align="left", dx=4, dy=-8, color=GRIS).encode(y="y:Q", text="t:N", x=alt.value(4))
    return (linea + regla + etiqueta).properties(height=260, width="container")


def g_temperatura(s: pd.DataFrame):
    """2 · Temperatura media semanal, en un panel aparte (nunca doble eje)."""
    return alt.Chart(s).mark_line(color=NARANJA, strokeWidth=2).encode(
        x=_eje_x(s), y=alt.Y("temp_media_c:Q", title="°C", scale=alt.Scale(zero=False)),
        tooltip=[alt.Tooltip("inicio_semana:T", title="Semana que inicia"),
                 alt.Tooltip("temp_media_c:Q", title="Temp. media (°C)", format=".1f")]
    ).properties(height=160, width="container")


def tabla_distritos(d: pd.DataFrame, minimo: int = 0) -> pd.DataFrame:
    """Casos por distrito en el periodo; con `minimo` se omiten los distritos con menos casos (control de reidentificación)."""
    t = d.groupby("distrito", as_index=False)["casos"].sum().sort_values("casos", ascending=False)
    return t[t["casos"] >= minimo]


def g_distritos(tabla: pd.DataFrame):
    """3 · Casos por distrito."""
    barras = alt.Chart(tabla).mark_bar(color=AZUL, cornerRadiusEnd=4, size=14).encode(
        y=alt.Y("distrito:N", sort="-x", title=None), x=alt.X("casos:Q", title="Casos"),
        tooltip=["distrito:N", alt.Tooltip("casos:Q", format=",")])
    texto = barras.mark_text(align="left", dx=4, color=TEXTO).encode(text=alt.Text("casos:Q", format=","))
    return (barras + texto).properties(height=330, width="container")


def tabla_gravedad(g: pd.DataFrame) -> pd.DataFrame:
    tot = g.groupby("ano")["casos"].sum()
    sev = g[g["diagnostico"].isin(["A97.1", "A97.2"])].groupby("ano")["casos"].sum()
    df = pd.DataFrame({"ano": tot.index, "pct": (sev.reindex(tot.index).fillna(0) / tot * 100).values,
                       "casos": tot.values})
    df.loc[df["casos"] < MIN_CASOS_PCT, "pct"] = float("nan")  # año con muy pocos casos: sin porcentaje
    return df


def g_gravedad(gravedad: pd.DataFrame):
    """4 · % de casos con signos de alarma o graves, por año."""
    gravedad = gravedad.dropna(subset=["pct"])
    return alt.Chart(gravedad).mark_line(color=AZUL, strokeWidth=2,
                                         point=alt.OverlayMarkDef(size=60, filled=True, color=AZUL)).encode(
        x=alt.X("ano:O", title=None), y=alt.Y("pct:Q", title="% de los casos del año"),
        tooltip=[alt.Tooltip("ano:O", title="Año"), alt.Tooltip("pct:Q", title="% con alarma o grave", format=".1f"),
                 alt.Tooltip("casos:Q", title="Casos del año", format=",")]).properties(height=330, width="container")


def tabla_semanas_sobre_umbral(s: pd.DataFrame) -> pd.DataFrame:
    return s.groupby("ano", as_index=False)["sobre_umbral"].sum().rename(columns={"sobre_umbral": "semanas"})


def g_semanas(sob: pd.DataFrame):
    """5 · Semanas sobre el umbral, por año."""
    barras = alt.Chart(sob).mark_bar(color=AZUL, cornerRadiusEnd=4).encode(
        x=alt.X("ano:O", title=None), y=alt.Y("semanas:Q", title="Semanas"),
        tooltip=[alt.Tooltip("ano:O", title="Año"), alt.Tooltip("semanas:Q", title="Semanas sobre el umbral")])
    return (barras + barras.mark_text(dy=-6, color=TEXTO).encode(text="semanas:Q")).properties(height=220, width="container")


def resumen(s: pd.DataFrame) -> dict:
    u = s.iloc[-1]
    return {"casos": int(s["casos"].sum()), "semanas_sobre": int(s["sobre_umbral"].sum()),
            "ultima": f"{int(u['ano'])}-SE{int(u['semana']):02d}", "ultima_casos": int(u["casos"]),
            "ultima_sobre": bool(u["sobre_umbral"])}
