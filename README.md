# dataops-reports-pipeline

Pipeline de DataOps que coleta relatórios de uma API OAuth 2.0, cruza transações e produtos removendo dados pessoais (PII) com Polars e reconcilia **Realizado × Planejado** no PostgreSQL 17 usando camadas Medallion (`bronze_*` → `silver_*` → `gold_*`).

## Como rodar

1. Copie o exemplo de variáveis e aponte suas credenciais locais (`credenciais.json` nunca entra no Git):
   ```bash
   cp .env.example .env
   ```

2. Suba o PostgreSQL 17 e a API FastAPI (container multi-stage rodando como usuário non-root `appuser`):
   ```bash
   docker compose up -d --build
   curl http://localhost:8000/health
   ```

3. Dispare o pipeline pela API ou pela CLI:
   ```bash
   # Via API (process_id, start e end são opcionais)
   curl -X POST http://localhost:8000/v1/pipelines/run \
     -H "Content-Type: application/json" \
     -d '{}'

   # Ou via CLI local
   uv run dataops run
   ```

Os artefatos finais ficam em `data/gold/<process_id>/`:
- `transactions_products.csv` (9 colunas, data `DD/MM/YYYY`, UTF-8, sem PII)
- `planejado_vs_realizado.csv` (`FULL OUTER JOIN` diário, sem fan-out, `|Δ totais| < 1e-6`)
- `audit_report.json` (contagens, deltas de auditoria e nota de schema drift)

## Testes e qualidade

```bash
uv run ruff check src tests
uv run pyright src
uv run pytest -v
```

Os testes cobrem regras puras de domínio (`tests/test_domain_core.py`), integração real das queries SQL no PostgreSQL 17 (`tests/test_sql_reconciliation.py`) e fluxo E2E com resiliência HTTP 401/202 e escrita em disco (`tests/test_pipeline_e2e.py`).

## Decisões e trade-offs

- **Estilo orientado a funções:** evitei criar `class Service`, `Client` ou `Protocol`. Uso `@dataclass(frozen=True, slots=True)` apenas como struct imutável de dados (zero métodos) e `BaseModel`/`BaseSettings` na borda do FastAPI. Dependências entram como funções (`Callable`/`partial`) e o cache do token OAuth com `asyncio.Lock` vive numa closure em `infra/reports_api.py`.
- **Polars + `Decimal` em vez de Pandas:** o volume tabular em Python é pequeno (centenas de linhas), mas precisão monetária importa. Polars entrega `Decimal` nativo sem erro de `float64`, imagem Docker mais enxuta e código declarativo para o join e exportação de CSV.
- **SQL Medallion + anti-fan-out no PostgreSQL 17 (`sql/00` a `04`):** o realizado vem com 5 dimensões (`audiencia` e `regiao` extras) enquanto o planejado tem 3 (`origem`, `formato`, `objetivo`). Pré-agrego ambos por `(run_id, data, unaccent(LOWER(...)))` antes do `FULL OUTER JOIN` para não multiplicar o planejado, e valido os 4 deltas contra a Bronze (`< 1e-6`). Cada execução é isolada por `run_id`, evitando `TRUNCATE` global.
- **ADR — `cost` mapeado para `receita_realizada`:** durante a validação contra a API real, `media_performance` retornou apenas `cost` como coluna monetária (não existe campo `receita`). Optei por preservar `cost` intacto na Bronze (`bronze_media_performance`) e mapear explicitamente na Silver (`silver_realizado_taxonomia`), documentando a decisão aqui e no `audit_report.json`.
- **Zero Trust / PII:** os 6 campos sensíveis de `user_data` (`name`, `email`, `phone_number`, `address`, `zipcode`, `birthdate`) são descartados em `sanitize_transactions` antes mesmo de gravar a camada Bronze.
- **Porta do Postgres no host (`5433`):** expus o Postgres do Compose em `${POSTGRES_PORT:-5433}:5432` para evitar conflito com instalações locais de PostgreSQL na `5432`.

## Execução oficial

- **`process_id`:** `3c0f1183-688f-4f6b-82f5-fe0fed365962`
- **`transactions_products.csv`:** 439 linhas (9 colunas, `DD/MM/YYYY`, UTF-8, zero PII)
- **`planejado_vs_realizado.csv`:** 850 linhas (`FULL OUTER JOIN`, maior delta matemático: `1.0E-15`)