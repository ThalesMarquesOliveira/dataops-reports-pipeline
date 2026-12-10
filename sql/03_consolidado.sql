CREATE OR REPLACE VIEW gold_realizado_vs_planejado AS
-- pre-agregacao por (data, origem, formato, objetivo) evita fan-out cartesiano com audiencia/regiao
WITH realizado AS (
    SELECT
        run_id
        , data
        , unaccent(LOWER(origem)) AS k_origem
        , unaccent(LOWER(formato)) AS k_formato
        , unaccent(LOWER(objetivo)) AS k_objetivo
        , MIN(origem) AS origem
        , MIN(formato) AS formato
        , MIN(objetivo) AS objetivo
        , SUM(clicks_realizado) AS clicks_realizado
        , SUM(receita_realizada) AS receita_realizada
    FROM silver_realizado_taxonomia
    GROUP BY 1, 2, 3, 4, 5
)
, planejado AS (
    SELECT
        run_id
        , data
        , unaccent(LOWER(origem)) AS k_origem
        , unaccent(LOWER(formato)) AS k_formato
        , unaccent(LOWER(objetivo)) AS k_objetivo
        , MIN(origem) AS origem
        , MIN(formato) AS formato
        , MIN(objetivo) AS objetivo
        , SUM(clicks_planejado) AS clicks_planejado
        , SUM(receita_planejado) AS receita_planejado
    FROM silver_planejado_diario
    GROUP BY 1, 2, 3, 4, 5
)
SELECT
    COALESCE(r.run_id, p.run_id) AS run_id
    , COALESCE(r.data, p.data) AS data
    , COALESCE(p.origem, r.origem) AS origem
    , COALESCE(p.formato, r.formato) AS formato
    , COALESCE(p.objetivo, r.objetivo) AS objetivo
    , COALESCE(r.clicks_realizado, 0) AS clicks_realizado
    , COALESCE(r.receita_realizada, 0) AS receita_realizada
    , COALESCE(p.clicks_planejado, 0) AS clicks_planejado
    , COALESCE(p.receita_planejado, 0) AS receita_planejado
FROM realizado r
FULL OUTER JOIN planejado p
    ON r.run_id = p.run_id
    AND r.data = p.data
    AND r.k_origem = p.k_origem
    AND r.k_formato = p.k_formato
    AND r.k_objetivo = p.k_objetivo;