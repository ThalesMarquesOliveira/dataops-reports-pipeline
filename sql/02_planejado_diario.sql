CREATE OR REPLACE VIEW silver_planejado_diario AS
WITH base AS (
    SELECT
        run_id
        , TRIM(origem) AS origem
        , TRIM(formato) AS formato
        , TRIM(objetivo) AS objetivo
        , periodo_inicio
        , periodo_fim
        -- periodo inclusivo (+1); divisao em NUMERIC evita erro acumulado de dizima
        , (periodo_fim - periodo_inicio + 1) AS qtd_dias
        , clicks_planejado
        , receita_planejado
    FROM bronze_planejado
)
SELECT
    b.run_id
    , gs.dia::DATE AS data
    , b.origem
    , b.formato
    , b.objetivo
    , b.clicks_planejado / b.qtd_dias AS clicks_planejado
    , b.receita_planejado / b.qtd_dias AS receita_planejado
FROM base b
CROSS JOIN LATERAL GENERATE_SERIES(b.periodo_inicio, b.periodo_fim, INTERVAL '1 day') AS gs(dia);