SELECT sum(casos) AS casos_en_hechos, 70564 AS casos_esperados FROM fact_casos;
SELECT count(*) AS hechos_sin_tiempo FROM fact_casos f LEFT JOIN dim_tiempo t ON t.tiempo_id = f.tiempo_id WHERE t.tiempo_id IS NULL;
SELECT count(*) AS hechos_sin_distrito FROM fact_casos f LEFT JOIN dim_distrito d ON d.ubigeo = f.ubigeo WHERE d.ubigeo IS NULL;
SELECT count(*) AS hechos_sin_perfil FROM fact_casos f LEFT JOIN dim_perfil p ON p.perfil_id = f.perfil_id WHERE p.perfil_id IS NULL;
SELECT count(*) AS hechos_sin_clima FROM fact_casos f LEFT JOIN dim_clima c ON c.tiempo_id = f.tiempo_id WHERE c.tiempo_id IS NULL;
SELECT count(*) AS semanas_distinto_de_oro FROM (SELECT tiempo_id, ubigeo, sum(casos) AS n FROM fact_casos GROUP BY 1, 2) f FULL JOIN (SELECT ano * 100 + semana AS tiempo_id, ubigeo, casos AS n FROM casos_semana_distrito) o ON f.tiempo_id = o.tiempo_id AND f.ubigeo = o.ubigeo WHERE f.n IS DISTINCT FROM o.n;
SELECT (SELECT count(*) FROM dim_tiempo) AS tiempos, (SELECT count(*) FROM dim_distrito) AS distritos, (SELECT count(*) FROM dim_perfil) AS perfiles, (SELECT count(*) FROM dim_clima) AS climas, (SELECT count(*) FROM fact_casos) AS hechos
