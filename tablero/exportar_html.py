"""Foto estática del tablero: una sola página HTML con los gráficos y los datos incrustados, sin servidor.

Uso:  AWS_PROFILE=<perfil> python tablero/exportar_html.py [--desde 2018] [--hasta 2024] [--salida docs/index.html]
La página carga Vega desde un CDN (necesita internet al abrirla) y no consulta AWS: es una foto, no un tablero en vivo.
Por prudencia con la reidentificación, el gráfico por distrito omite los distritos con menos de 5 casos en el periodo.
"""
import argparse
import datetime
import html
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import graficos as G  # noqa: E402

MINIMO_DISTRITO = 5

p = argparse.ArgumentParser()
p.add_argument("--desde", type=int, default=2018)
p.add_argument("--hasta", type=int, default=None)
p.add_argument("--salida", default=str(pathlib.Path(__file__).parent.parent / "docs" / "index.html"))
a = p.parse_args()

sem, dis, gra = G.semanal(), G.por_distrito(), G.por_gravedad()
hasta = a.hasta or int(sem["ano"].max())
s = sem[sem["ano"].between(a.desde, hasta)]
d = dis[dis["ano"].between(a.desde, hasta)]
g = gra[gra["ano"].between(a.desde, hasta)]
r = G.resumen(s)

t_dis = G.tabla_distritos(d, MINIMO_DISTRITO)
omitidos = sorted(set(G.tabla_distritos(d)["distrito"]) - set(t_dis["distrito"]))
t_grav = G.tabla_gravedad(g)
t_sob = G.tabla_semanas_sobre_umbral(s)
graficos = [
    ("v1", "1 · Casos semanales frente al umbral de alerta", G.g_casos(s), None),
    ("v2", "2 · Temperatura media semanal (mismo periodo)", G.g_temperatura(s),
     "En el informe, la temperatura se adelanta unas 9 semanas a los casos (correlación máxima 0.496): "
     "una semana fresca no descarta un brote que se gesta por calor previo. "
     "El hueco de 2020 es falta de datos de clima en la fuente."),
    ("v3", "3 · Casos por distrito", G.g_distritos(t_dis),
     f"Se omiten los distritos con menos de {MINIMO_DISTRITO} casos en el periodo ({', '.join(omitidos) or 'ninguno'})."),
    ("v4", "4 · Casos con signos de alarma o graves", G.g_gravedad(t_grav),
     f"Los años con menos de {G.MIN_CASOS_PCT} casos no muestran porcentaje: con tan pocos casos no es interpretable."),
    ("v5", "5 · Semanas sobre el umbral, por año", G.g_semanas(t_sob), None),
]


def tabla_html(df, columnas):
    cab = "".join(f"<th>{html.escape(n)}</th>" for n in columnas.values())
    filas = "".join("<tr>" + "".join(f"<td>{html.escape(str(v))}</td>" for v in fila) + "</tr>"
                    for fila in df[list(columnas)].itertuples(index=False))
    return f"<table><thead><tr>{cab}</tr></thead><tbody>{filas}</tbody></table>"


def json_seguro(spec):
    return json.dumps(spec).replace("</", "<\\/")


estado = ("▲ Sobre el umbral" if r["ultima_sobre"] else "● Bajo el umbral")
figuras = "".join(
    f'<section><h2>{html.escape(titulo)}</h2><div id="{vid}" class="grafico" role="img" '
    f'aria-label="{html.escape(titulo)}"></div>{f"<p class=nota>{html.escape(nota)}</p>" if nota else ""}</section>'
    for vid, titulo, _, nota in graficos)
embebidos = "\n".join(f"vegaEmbed('#{vid}', {json_seguro(ch.to_dict())}, opts);" for vid, _, ch, _ in graficos)
tablas = (
    "<h3>Casos y temperatura por año</h3>" +
    tabla_html(s.groupby("ano", as_index=False).agg(casos=("casos", "sum"), temp_media_c=("temp_media_c", "mean")).round(1)
               .merge(t_sob, on="ano"), {"ano": "Año", "casos": "Casos", "semanas": "Semanas sobre el umbral",
                                         "temp_media_c": "Temp. media (°C)"}) +
    "<h3>Casos por distrito</h3>" + tabla_html(t_dis, {"distrito": "Distrito", "casos": "Casos"}) +
    "<h3>Casos con signos de alarma o graves</h3>" +
    tabla_html(t_grav.round(1).fillna("sin dato (pocos casos)"), {"ano": "Año", "casos": "Casos del año", "pct": "% con alarma o grave"}))

PAGINA = f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Vigilancia del dengue en Trujillo</title>
<style>
  :root {{ color-scheme: light; --texto:#191919; --suave:#666666; --linea:#e3e3e3; --fondo:#ffffff; --alerta:#dc3c3d; }}
  body {{ font: 16px/1.5 system-ui, "Segoe UI", Arial, sans-serif; color: var(--texto); background: var(--fondo);
         max-width: 980px; margin: 0 auto; padding: 24px 16px 64px; }}
  h1 {{ font-size: 1.6rem; margin: 0 0 4px; }} h2 {{ font-size: 1.1rem; margin: 28px 0 8px; }}
  h3 {{ font-size: 1rem; margin: 20px 0 6px; }}
  .sub, .nota {{ color: var(--suave); font-size: .9rem; margin: 4px 0; }}
  .aviso {{ border: 1px solid var(--linea); border-left: 4px solid var(--suave); padding: 8px 12px; margin: 16px 0;
           font-size: .9rem; color: var(--suave); }}
  .kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin: 16px 0; }}
  .kpi {{ border: 1px solid var(--linea); border-radius: 8px; padding: 12px 14px; }}
  .kpi b {{ display: block; font-size: 1.8rem; line-height: 1.2; }} .kpi span {{ color: var(--suave); font-size: .85rem; }}
  .kpi .alerta {{ color: var(--alerta); font-weight: 600; }}
  .grafico {{ width: 100%; }}
  details {{ margin-top: 28px; }} summary {{ cursor: pointer; font-weight: 600; }}
  table {{ border-collapse: collapse; width: 100%; font-size: .9rem; margin: 6px 0 12px; }}
  th, td {{ border-bottom: 1px solid var(--linea); padding: 4px 8px; text-align: right; }}
  th:first-child, td:first-child {{ text-align: left; }}
</style>
</head>
<body>
<h1>Vigilancia del dengue en la provincia de Trujillo</h1>
<p class="sub">GERESA La Libertad · casos notificados (MINSA/CDC) · clima de la estación del aeropuerto (NOAA)</p>
<p class="sub">Periodo {a.desde}–{hasta} · foto estática generada el {datetime.date.today().isoformat()} · datos hasta {int(sem['ano'].max())}, no es tiempo real.</p>
<div class="aviso">Esta página es una foto: no consulta datos nuevos. El tablero en vivo está en <code>tablero/app.py</code>.
Los casos son notificados, no reales; el clima viene de una sola estación para toda la provincia.</div>
<div class="kpis">
  <div class="kpi"><b>{r['casos']:,}</b><span>Casos en el periodo</span></div>
  <div class="kpi"><b>{r['semanas_sobre']}</b><span>Semanas sobre el umbral ({G.UMBRAL} casos)</span></div>
  <div class="kpi"><b>{r['ultima_casos']} casos</b><span>Última semana ({r['ultima']}) ·
    <span class="{'alerta' if r['ultima_sobre'] else ''}">{estado}</span></span></div>
</div>
{figuras}
<details><summary>Ver los datos en tabla</summary>{tablas}</details>
<details><summary>Ficha de los indicadores</summary>
<table><thead><tr><th>Indicador</th><th>Definición</th><th>Fórmula</th><th>Frecuencia</th></tr></thead><tbody>
<tr><td>Casos semanales</td><td>Casos notificados en la provincia por semana epidemiológica</td><td>suma de casos por semana</td><td>semanal</td></tr>
<tr><td>Semanas sobre el umbral</td><td>Semanas con más de {G.UMBRAL} casos</td><td>conteo de semanas con casos &gt; {G.UMBRAL}</td><td>semanal</td></tr>
<tr><td>Casos por distrito</td><td>Casos acumulados en el periodo por distrito</td><td>suma de casos por distrito</td><td>semanal</td></tr>
<tr><td>% con alarma o grave</td><td>Proporción de casos A97.1 y A97.2 sobre el total del año</td><td>(A97.1 + A97.2) / total × 100</td><td>anual</td></tr>
<tr><td>Temperatura media</td><td>Media semanal de la estación del aeropuerto</td><td>promedio de la temperatura media diaria</td><td>semanal</td></tr>
</tbody></table>
<p class="nota">Umbral: máximo semanal 2018–2022 (línea base del informe). Es una decisión del equipo, no un estándar oficial.</p>
</details>
<script src="https://cdn.jsdelivr.net/npm/vega@6"></script>
<script src="https://cdn.jsdelivr.net/npm/vega-lite@6"></script>
<script src="https://cdn.jsdelivr.net/npm/vega-embed@7"></script>
<script>
const opts = {{ actions: false, renderer: "svg" }};
{embebidos}
</script>
</body>
</html>
"""
salida = pathlib.Path(a.salida)
salida.parent.mkdir(parents=True, exist_ok=True)
salida.write_text(PAGINA, encoding="utf-8")
print(f"escrito {salida} ({salida.stat().st_size / 1024:.0f} KB); distritos omitidos: {omitidos or 'ninguno'}")
