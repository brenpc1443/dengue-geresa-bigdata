# Tablero de vigilancia del dengue

Streamlit sobre el esquema estrella de Oro (Athena). Cinco indicadores: casos semanales frente al umbral, temperatura media, casos por distrito, % de casos con signos de alarma o graves y semanas sobre el umbral por año. Cada gráfico tiene su definición en la ficha del propio tablero.

```
pip install -r tablero/requirements.txt
AWS_PROFILE=<perfil> streamlit run tablero/app.py
```

Requiere que `dw/construir_estrella.py` haya creado las tablas en la base `dengue`. Cada visita escanea unos KB en Athena (costo por debajo de una centésima de centavo) y se guarda una hora en caché.

Límites: los datos llegan hasta 2024 (no es tiempo real); el umbral de 17 casos/semana es el máximo semanal 2018-2022 de la línea base del informe, no un estándar oficial; el clima es de una sola estación para toda la provincia.

## Foto estática sin servidor (`exportar_html.py`)

Genera `docs/index.html`: una sola página con los gráficos y los datos incrustados, sin Streamlit ni consultas en vivo.

```
AWS_PROFILE=<perfil> python tablero/exportar_html.py [--desde 2018] [--hasta 2024] [--salida docs/index.html]
```

- Comparte los gráficos con `app.py` a través de `graficos.py`: ambos muestran los mismos números.
- Es una foto del día en que se generó (la fecha va en la página). Para actualizarla hay que volver a ejecutar el script.
- Carga Vega desde un CDN: necesita internet al abrirla. No consulta AWS ni lleva credenciales.
- Control de privacidad: el gráfico por distrito omite los distritos con menos de 5 casos y el porcentaje anual no se calcula en años con menos de 30 casos.
- Para publicarla: GitHub Pages (Settings → Pages → rama y carpeta `/docs`) o una URL prefirmada de S3 (dura hasta 7 días y deja de funcionar al borrar la clave que la firmó).
