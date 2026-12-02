"""Tablero de vigilancia del dengue (provincia de Trujillo) sobre el esquema estrella de Oro.

Lee, con Athena, las tablas fact_casos, dim_tiempo, dim_distrito, dim_perfil y dim_clima de la base "dengue".
Uso:  AWS_PROFILE=<perfil> streamlit run tablero/app.py
Cada consulta escanea KB (Athena cobra un mínimo de 10 MB): el costo por visita es una fracción de centavo.
La versión sin servidor es `exportar_html.py` (foto estática); ambas usan los gráficos de `graficos.py`.
"""
import pathlib
import sys

import streamlit as st

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import graficos as G  # noqa: E402

st.set_page_config(page_title="Dengue en Trujillo", layout="wide")


@st.cache_data(ttl=3600, show_spinner="Consultando Athena...")
def datos():
    return G.semanal(), G.por_distrito(), G.por_gravedad()


sem, dis, gra = datos()

st.title("Vigilancia del dengue en la provincia de Trujillo")
st.caption("GERESA La Libertad · casos notificados (MINSA/CDC), clima de la estación del aeropuerto (NOAA) · "
           f"datos hasta {int(sem['ano'].max())}, no son tiempo real.")

a0, a1 = int(sem["ano"].min()), int(sem["ano"].max())
desde, hasta = st.slider("Periodo (años)", a0, a1, (2018, a1))
s = sem[sem["ano"].between(desde, hasta)]
d = dis[dis["ano"].between(desde, hasta)]
g = gra[gra["ano"].between(desde, hasta)]

r = G.resumen(s)
c1, c2, c3 = st.columns(3)
c1.metric("Casos en el periodo", f"{r['casos']:,}")
c2.metric(f"Semanas sobre el umbral ({G.UMBRAL} casos)", r["semanas_sobre"])
c3.metric(f"Última semana ({r['ultima']})", f"{r['ultima_casos']} casos",
          "▲ Sobre el umbral" if r["ultima_sobre"] else "● Bajo el umbral",
          delta_color="inverse" if r["ultima_sobre"] else "off")

st.subheader("1 · Casos semanales frente al umbral de alerta")
st.altair_chart(G.g_casos(s), width="stretch")

st.subheader("2 · Temperatura media semanal (mismo periodo)")
st.altair_chart(G.g_temperatura(s), width="stretch")
st.caption("En el informe, la temperatura se adelanta unas 9 semanas a los casos (correlación máxima 0.496): "
           "una semana fresca no descarta un brote que se gesta por calor previo. "
           "El hueco de 2020 es falta de datos de clima en la fuente.")

colA, colB = st.columns(2)
with colA:
    st.subheader("3 · Casos por distrito")
    st.altair_chart(G.g_distritos(G.tabla_distritos(d)), width="stretch")
with colB:
    st.subheader("4 · Casos con signos de alarma o graves")
    st.altair_chart(G.g_gravedad(G.tabla_gravedad(g)), width="stretch")
    st.caption(f"Los años con menos de {G.MIN_CASOS_PCT} casos no muestran porcentaje.")

st.subheader("5 · Semanas sobre el umbral, por año")
st.altair_chart(G.g_semanas(G.tabla_semanas_sobre_umbral(s)), width="stretch")

with st.expander("Ver los datos en tabla"):
    st.dataframe(s[["ano", "semana", "inicio_semana", "casos", "sobre_umbral", "temp_media_c"]],
                 width="stretch", hide_index=True)
with st.expander("Ficha de los indicadores (definición, fórmula, frecuencia, responsable)"):
    st.markdown(f"""
| Indicador | Definición | Fórmula | Frecuencia | Responsable |
|---|---|---|---|---|
| Casos semanales | Casos de dengue notificados en la provincia de Trujillo por semana epidemiológica | suma de `casos` del hecho por semana | semanal | Epidemiología, GERESA La Libertad |
| Semanas sobre el umbral | Semanas con más de {G.UMBRAL} casos | conteo de semanas con casos > {G.UMBRAL} | semanal | Epidemiología |
| Casos por distrito | Casos acumulados en el periodo por distrito | suma de `casos` por `ubigeo` | semanal | Red de Salud Trujillo |
| % con alarma o grave | Proporción de casos A97.1 y A97.2 sobre el total del año | (A97.1 + A97.2) / total × 100 | anual | Epidemiología |
| Temperatura media | Media semanal de la estación del aeropuerto | `temp_media_c` de `dim_clima` | semanal | Epidemiología |

Umbral: máximo semanal 2018-2022 (línea base del informe). Es una decisión del equipo, no un estándar oficial.
Los casos son notificados, no reales; el clima es de una sola estación para toda la provincia.""")
