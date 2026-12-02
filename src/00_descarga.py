"""Etapa 0 - Descarga de las tres fuentes oficiales a FUENTES_DIR (solo biblioteca estándar).

    FUENTES_DIR=fuentes python src/00_descarga.py

Fuentes (las mismas que cita el README):
  dengue  MINSA/CDC, datosabiertos.gob.pe (pide el prefijo www y un User-Agent de navegador)
  clima   NOAA NCEI, Global Summary of the Day, estación 84501099999
  rumores CDC Perú, listado por año (POST listado_ajax, categoría 15) y un PDF por reporte
Es repetible: no vuelve a bajar un archivo que ya existe con el tamaño esperado.
Al terminar compara los hash con resultados/01_ingesta_manifiesto.json y avisa si la fuente cambió
(el portal reemplaza el archivo cuando actualiza el dataset; riesgo R6 del informe).
"""
import concurrent.futures as cf
import hashlib
import json
import re
import urllib.parse
import urllib.request
from pathlib import Path

from comun import FUENTES, RAIZ_REPO, Cronometro

UA = {"User-Agent": "Mozilla/5.0"}
DENGUE_URL = "https://www.datosabiertos.gob.pe/sites/default/files/datos_abiertos_vigilancia_dengue_2000_2024.csv"
CLIMA_URL = ("https://www.ncei.noaa.gov/access/services/data/v1?dataset=global-summary-of-the-day"
             "&stations=84501099999&startDate=1990-01-01&endDate=2025-12-31&format=csv")
RUMORES_LISTADO = "https://epipublic.dge.gob.pe/publico/listado_ajax"
RUMORES_BASE = "https://epipublic.dge.gob.pe/"
ANOS_RUMORES = range(2020, 2026)


def abrir(url, datos=None, reintentos=4):
    for i in range(reintentos):
        try:
            req = urllib.request.Request(url, data=datos, headers=UA)
            return urllib.request.urlopen(req, timeout=120)
        except Exception:
            if i == reintentos - 1:
                raise


def bajar(url, destino):
    """Descarga a un temporal y renombra al terminar; omite si ya existe con el tamaño del servidor."""
    destino = Path(destino)
    destino.parent.mkdir(parents=True, exist_ok=True)
    with abrir(url) as r:
        esperado = int(r.headers.get("Content-Length", -1))
        if destino.exists() and destino.stat().st_size == esperado:
            return destino.stat().st_size
        tmp = destino.with_suffix(destino.suffix + ".parte")
        with open(tmp, "wb") as f:
            while bloque := r.read(1 << 20):
                f.write(bloque)
    if esperado >= 0 and tmp.stat().st_size != esperado:
        raise SystemExit(f"Descarga incompleta: {url} ({tmp.stat().st_size} de {esperado} bytes)")
    tmp.replace(destino)
    return destino.stat().st_size


def sha256(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def urls_rumores(ano):
    cuerpo = urllib.parse.urlencode({"bq_categoria": 15, "bq_anio": ano}).encode()
    html = abrir(RUMORES_LISTADO, cuerpo).read().decode("utf-8", "replace")
    return sorted(set(re.findall(r"uploads/rumores/[A-Za-z0-9_.-]+\.pdf", html)))


def main():
    reloj = Cronometro()
    FUENTES.mkdir(parents=True, exist_ok=True)
    n = bajar(DENGUE_URL, FUENTES / "dengue_vigilancia_2000_2024.csv")
    print(f"dengue   {n / 2**20:8.1f} MiB")
    n = bajar(CLIMA_URL, FUENTES / "clima_trujillo_aeropuerto_noaa_1990_2025.csv")
    print(f"clima    {n / 2**20:8.1f} MiB")
    tareas = []
    for ano in ANOS_RUMORES:
        rutas = urls_rumores(ano)
        if not rutas:
            raise SystemExit(f"El listado de rumores {ano} vino vacío: la página cambió o no respondió.")
        for r in rutas:
            tareas.append((RUMORES_BASE + r, FUENTES / "rumores_cdc" / str(ano) / Path(r).name))
        print(f"rumores {ano}: {len(rutas)} reportes en el listado")
    fallos = []
    with cf.ThreadPoolExecutor(8) as ex:
        futuros = {ex.submit(bajar, u, d): u for u, d in tareas}
        for f in cf.as_completed(futuros):
            try:
                f.result()
            except Exception as e:  # algunos PDF del listado no existen en el servidor (p. ej. rumores_202091.pdf)
                fallos.append((futuros[f], str(e)[:80]))
    print(f"rumores  {len(tareas) - len(fallos)} PDF descargados, {len(fallos)} no disponibles")
    for u, e in fallos:
        print("  no disponible:", u, "-", e)

    previo = RAIZ_REPO / "resultados" / "01_ingesta_manifiesto.json"
    if previo.exists():
        esperado = {a["archivo"]: a["sha256"] for a in json.loads(previo.read_text(encoding="utf-8"))["archivos"]
                    if len(a["sha256"]) == 64}
        for nombre, h in esperado.items():
            p = FUENTES / nombre
            if p.exists():
                print(f"{nombre}: {'coincide con el manifiesto anterior' if sha256(p) == h else 'CAMBIÓ respecto del manifiesto anterior (la fuente se actualizó)'}")
    print(f"listo en {reloj()} s")


if __name__ == "__main__":
    main()
