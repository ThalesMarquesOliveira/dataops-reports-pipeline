WITH gold AS (
    SELECT
        COALESCE(SUM(clicks_realizado), 0) AS cr
        , COALESCE(SUM(receita_realizada), 0) AS rr
        , COALESCE(SUM(clicks_planejado), 0) AS cp
        , COALESCE(SUM(receita_planejado), 0) AS rp
    FROM gold_realizado_vs_planejado
    WHERE run_id = %(run_id)s
)
, orig_real AS (
    SELECT
        COALESCE(SUM(clicks), 0) AS cr
        , COALESCE(SUM(cost), 0) AS rr
    FROM bronze_media_performance
    WHERE run_id = %(run_id)s
)
, orig_plan AS (
    SELECT
        COALESCE(SUM(clicks_planejado), 0) AS cp
        , COALESCE(SUM(receita_planejado), 0) AS rp
    FROM bronze_planejado
    WHERE run_id = %(run_id)s
)
SELECT
    ABS(g.cr - r.cr) AS delta_clicks_real
    , ABS(g.rr - r.rr) AS delta_receita_real
    , ABS(g.cp - p.cp) AS delta_clicks_plan
    , ABS(g.rp - p.rp) AS delta_receita_plan
FROM gold g
CROSS JOIN orig_real r
CROSS JOIN orig_plan p;