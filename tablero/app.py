"""Tablero de vigilancia del dengue (provincia de Trujillo) sobre el esquema estrella de Oro.

Lee, con Athena, las tablas fact_casos, dim_tiempo, dim_distrito, dim_perfil y dim_clima de la base "dengue".
Uso:  AWS_PROFILE=<perfil> streamlit run tablero/app.py
Variables opcionales: AWS_REGION (us-east-1), ATHENA_WORKGROUP (dengue), ATHENA_DATABASE (dengue).
Cada consulta escanea KB (Athena cobra un mínimo de 10 MB): el costo por visita es una fracción de centavo.
"""
import os
import time

import altair as alt
import boto3
import pandas as pd
import streamlit as st

REGION = os.environ.get("AWS_REGION", "us-east-1")
GRUPO = os.environ.get("ATHENA_WORKGROUP", "dengue")
BASE = os.environ.get("ATHENA_DATABASE", "dengue")
UMBRAL = 17  # casos/semana: máximo semanal de la provincia de Trujillo en 2018-2022 (línea base del informe)

# Paleta de referencia validada: un tono azul para magnitud y naranja para el segundo contexto (temperatura).
AZUL, NARANJA, GRIS, TEXTO = "#257de0", "#f47230", "#666666", "#191919"

st.set_page_config(page_title="Dengue en Trujillo", layout="wide")


@st.cache_data(ttl=3600, show_spinner="Consultando Athena...")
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


def semanal() -> pd.DataFrame:
    df = consultar("""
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


def por_distrito() -> pd.DataFrame:
    df = consultar("""
        SELECT t.ano, d.distrito, sum(f.casos) AS casos
        FROM fact_casos f JOIN dim_tiempo t ON t.tiempo_id = f.tiempo_id
        JOIN dim_distrito d ON d.ubigeo = f.ubigeo GROUP BY 1, 2""")
    return df.astype({"ano": int, "casos": int})


def por_gravedad() -> pd.DataFrame:
    df = consultar("""
        SELECT t.ano, p.diagnostico, sum(f.casos) AS casos
        FROM fact_casos f JOIN dim_tiempo t ON t.tiempo_id = f.tiempo_id
        JOIN dim_perfil p ON p.perfil_id = f.perfil_id GROUP BY 1, 2""")
    return df.astype({"ano": int, "casos": int})


sem, dis, gra = semanal(), por_distrito(), por_gravedad()

st.title("Vigilancia del dengue en la provincia de Trujillo")
st.caption("GERESA La Libertad · casos notificados (MINSA/CDC), clima de la estación del aeropuerto (NOAA) · "
           f"datos hasta {int(sem['ano'].max())}, no son tiempo real.")

a0, a1 = int(sem["ano"].min()), int(sem["ano"].max())
desde, hasta = st.slider("Periodo (años)", a0, a1, (2018, a1))
s = sem[sem["ano"].between(desde, hasta)]
d = dis[dis["ano"].between(desde, hasta)]
g = gra[gra["ano"].between(desde, hasta)]

# ── Indicadores principales ──────────────────────────────────────────────────────────────────────
ultima = s.iloc[-1]
c1, c2, c3 = st.columns(3)
c1.metric("Casos en el periodo", f"{int(s['casos'].sum()):,}")
c2.metric(f"Semanas sobre el umbral ({UMBRAL} casos)", int(s["sobre_umbral"].sum()))
estado = "▲ Sobre el umbral" if ultima["sobre_umbral"] else "● Bajo el umbral"
c3.metric(f"Última semana ({int(ultima['ano'])}-SE{int(ultima['semana']):02d})", f"{int(ultima['casos'])} casos",
          estado, delta_color="inverse" if ultima["sobre_umbral"] else "off")

x = alt.X("inicio_semana:T", title=None,
          scale=alt.Scale(domain=[s["inicio_semana"].min().isoformat(), s["inicio_semana"].max().isoformat()]))

# 1 · Casos semanales y umbral
st.subheader("1 · Casos semanales frente al umbral de alerta")
linea = alt.Chart(s).mark_line(color=AZUL, strokeWidth=2).encode(
    x=x, y=alt.Y("casos:Q", title="Casos por semana"),
    tooltip=[alt.Tooltip("inicio_semana:T", title="Semana que inicia"), alt.Tooltip("casos:Q", title="Casos"),
             alt.Tooltip("sobre_umbral:N", title="Sobre el umbral")])
regla = alt.Chart(pd.DataFrame({"y": [UMBRAL]})).mark_rule(color=GRIS, strokeDash=[6, 4]).encode(y="y:Q")
etiqueta = alt.Chart(pd.DataFrame({"y": [UMBRAL], "t": [f"Umbral: {UMBRAL} casos/semana"]})).mark_text(
    align="left", dx=4, dy=-8, color=GRIS).encode(y="y:Q", text="t:N", x=alt.value(4))
st.altair_chart((linea + regla + etiqueta).properties(height=260), width="stretch")

# 2 · Temperatura (panel aparte, mismo eje de tiempo: nunca doble eje)
st.subheader("2 · Temperatura media semanal (mismo periodo)")
temp = alt.Chart(s).mark_line(color=NARANJA, strokeWidth=2).encode(
    x=x, y=alt.Y("temp_media_c:Q", title="°C", scale=alt.Scale(zero=False)),
    tooltip=[alt.Tooltip("inicio_semana:T", title="Semana que inicia"),
             alt.Tooltip("temp_media_c:Q", title="Temp. media (°C)", format=".1f")])
st.altair_chart(temp.properties(height=160), width="stretch")
st.caption("En el informe, la temperatura se adelanta unas 9 semanas a los casos (correlación máxima 0.496): "
           "una semana fresca no descarta un brote que se gesta por calor previo.")

colA, colB = st.columns(2)
with colA:
    st.subheader("3 · Casos por distrito")
    tabla_d = d.groupby("distrito", as_index=False)["casos"].sum().sort_values("casos", ascending=False)
    barras = alt.Chart(tabla_d).mark_bar(color=AZUL, cornerRadiusEnd=4, size=14).encode(
        y=alt.Y("distrito:N", sort="-x", title=None), x=alt.X("casos:Q", title="Casos"),
        tooltip=["distrito:N", alt.Tooltip("casos:Q", format=",")])
    texto = barras.mark_text(align="left", dx=4, color=TEXTO).encode(text=alt.Text("casos:Q", format=","))
    st.altair_chart((barras + texto).properties(height=330), width="stretch")
with colB:
    st.subheader("4 · Casos con signos de alarma o graves")
    tot = g.groupby("ano")["casos"].sum()
    sev = g[g["diagnostico"].isin(["A97.1", "A97.2"])].groupby("ano")["casos"].sum()
    gravedad = pd.DataFrame({"ano": tot.index, "pct": (sev.reindex(tot.index).fillna(0) / tot * 100).values,
                             "casos": tot.values})
    ln = alt.Chart(gravedad).mark_line(color=AZUL, strokeWidth=2,
                                       point=alt.OverlayMarkDef(size=60, filled=True)).encode(
        x=alt.X("ano:O", title=None), y=alt.Y("pct:Q", title="% de los casos del año"),
        tooltip=[alt.Tooltip("ano:O", title="Año"), alt.Tooltip("pct:Q", title="% con alarma o grave", format=".1f"),
                 alt.Tooltip("casos:Q", title="Casos del año", format=",")])
    st.altair_chart(ln.properties(height=330), width="stretch")

# 5 · Semanas sobre el umbral por año
st.subheader("5 · Semanas sobre el umbral, por año")
sob = s.groupby("ano", as_index=False)["sobre_umbral"].sum().rename(columns={"sobre_umbral": "semanas"})
b5 = alt.Chart(sob).mark_bar(color=AZUL, cornerRadiusEnd=4).encode(
    x=alt.X("ano:O", title=None), y=alt.Y("semanas:Q", title="Semanas"),
    tooltip=[alt.Tooltip("ano:O", title="Año"), alt.Tooltip("semanas:Q", title="Semanas sobre el umbral")])
t5 = b5.mark_text(dy=-6, color=TEXTO).encode(text="semanas:Q")
st.altair_chart((b5 + t5).properties(height=220), width="stretch")

# ── Tabla de respaldo y fichas de los indicadores ────────────────────────────────────────────────
with st.expander("Ver los datos en tabla"):
    st.dataframe(s[["ano", "semana", "inicio_semana", "casos", "sobre_umbral", "temp_media_c"]],
                 width="stretch", hide_index=True)
with st.expander("Ficha de los indicadores (definición, fórmula, frecuencia, responsable)"):
    st.markdown(f"""
| Indicador | Definición | Fórmula | Frecuencia | Responsable |
|---|---|---|---|---|
| Casos semanales | Casos de dengue notificados en la provincia de Trujillo por semana epidemiológica | suma de `casos` del hecho por semana | semanal | Epidemiología, GERESA La Libertad |
| Semanas sobre el umbral | Semanas con más de {UMBRAL} casos | conteo de semanas con casos > {UMBRAL} | semanal | Epidemiología |
| Casos por distrito | Casos acumulados en el periodo por distrito | suma de `casos` por `ubigeo` | semanal | Red de Salud Trujillo |
| % con alarma o grave | Proporción de casos A97.1 y A97.2 sobre el total del año | (A97.1 + A97.2) / total × 100 | anual | Epidemiología |
| Temperatura media | Media semanal de la estación del aeropuerto | `temp_media_c` de `dim_clima` | semanal | Epidemiología |

Umbral: máximo semanal 2018-2022 (línea base del informe). Es una decisión del equipo, no un estándar oficial.
Los casos son notificados, no reales; el clima es de una sola estación para toda la provincia.""")
