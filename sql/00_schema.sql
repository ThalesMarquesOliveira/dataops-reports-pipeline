CREATE EXTENSION IF NOT EXISTS unaccent;

CREATE TABLE IF NOT EXISTS bronze_media_performance (
    run_id TEXT NOT NULL
    , report_date DATE NOT NULL
    , platform TEXT NOT NULL
    , campaign_name TEXT NOT NULL
    , clicks INTEGER NOT NULL
    , impressions INTEGER NOT NULL
    , cost NUMERIC(24, 12) NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze_planejado (
    run_id TEXT NOT NULL
    , origem TEXT NOT NULL
    , formato TEXT NOT NULL
    , objetivo TEXT NOT NULL
    , periodo_inicio DATE NOT NULL
    , periodo_fim DATE NOT NULL
    , clicks_planejado NUMERIC(24, 12) NOT NULL
    , receita_planejado NUMERIC(24, 12) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_bronze_media_run_id ON bronze_media_performance (run_id);
CREATE INDEX IF NOT EXISTS idx_bronze_planejado_run_id ON bronze_planejado (run_id);