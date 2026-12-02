# Tablero de vigilancia del dengue

Streamlit sobre el esquema estrella de Oro (Athena). Cinco indicadores: casos semanales frente al umbral, temperatura media, casos por distrito, % de casos con signos de alarma o graves y semanas sobre el umbral por año. Cada gráfico tiene su definición en la ficha del propio tablero.

```
pip install -r tablero/requirements.txt
AWS_PROFILE=<perfil> streamlit run tablero/app.py
```

Requiere que `dw/construir_estrella.py` haya creado las tablas en la base `dengue`. Cada visita escanea unos KB en Athena (costo por debajo de una centésima de centavo) y se guarda una hora en caché.

Límites: los datos llegan hasta 2024 (no es tiempo real); el umbral de 17 casos/semana es el máximo semanal 2018-2022 de la línea base del informe, no un estándar oficial; el clima es de una sola estación para toda la provincia.
