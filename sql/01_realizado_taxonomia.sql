CREATE OR REPLACE VIEW silver_realizado_taxonomia AS
SELECT
    run_id
    , report_date AS data
    , TRIM(SPLIT_PART(campaign_name, '_', 1)) AS origem
    , TRIM(SPLIT_PART(campaign_name, '_', 2)) AS formato
    , TRIM(SPLIT_PART(campaign_name, '_', 3)) AS objetivo
    , TRIM(SPLIT_PART(campaign_name, '_', 4)) AS audiencia
    , TRIM(SPLIT_PART(campaign_name, '_', 5)) AS regiao
    , clicks::NUMERIC AS clicks_realizado
    -- API retorna apenas cost como metrica monetaria; mapeado aqui para receita_realizada
    , cost::NUMERIC AS receita_realizada
FROM bronze_media_performance;