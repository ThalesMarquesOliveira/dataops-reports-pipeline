# dataops-reports-pipeline

Pipeline de DataOps que coleta relatórios de uma API OAuth 2.0, cruza transações e produtos removendo dados pessoais (PII) com **Polars** e reconcilia **Realizado × Planejado** no **PostgreSQL 17** usando camadas Medallion (`bronze_*` → `silver_*` → `gold_*`).

---

## Estrutura do projeto

```text
├── input/planejado.csv          # Planejamento de entrada
├── sql/
│   ├── 00_schema.sql            # Extensão unaccent + tabelas Bronze (isoladas por run_id)
│   ├── 01_realizado_taxonomia.sql  # Silver: split de campaign_name em 5 dimensões
│   ├── 02_planejado_diario.sql  # Silver: quebra diária inclusiva em NUMERIC
│   ├── 03_consolidado.sql       # Gold: pré-agregação anti-fan-out + FULL OUTER JOIN
│   └── 04_auditoria_totais.sql  # Prova matemática Gold vs Bronze (|Δ| < 1e-6)
├── src/dataops/
│   ├── shared/                  # Result[T, E] e AppSettings (SecretStr)
│   ├── features/                # Regras puras: ingestion, transactions_join (Polars), reconciliation
│   ├── infra/                   # I/O isolado: reports_api (closure + Lock), postgres, storage
│   ├── main.py                  # FastAPI + orquestração do pipeline
│   └── cli.py                   # CLI (`uv run dataops run`)
├── tests/                       # Domínio puro, integração SQL (PG 17) e E2E
├── Dockerfile                   # Multi-stage, Python 3.13, non-root (appuser)
└── docker-compose.yml           # PostgreSQL 17 + API com healthchecks
```

---

## Como rodar

### 1. Configurar ambiente
Copie o modelo de variáveis e preencha as credenciais da API (`API_URL`, `API_CLIENT_ID`, `API_CLIENT_SECRET` e `API_JWT_KEY`) no `.env` (nunca versionado). Para execução local via CLI, você também pode apontar `CREDENTIALS_FILE=credenciais.json`:

```bash
cp .env.example .env
```

### 2. Subir PostgreSQL 17 e API
```bash
docker compose up -d --build
curl http://localhost:8000/health
```

### 3. Executar o pipeline
Pela API HTTP ou pela CLI (ambas executam exatamente o mesmo `run_pipeline`):

```bash
# Via API (process_id, start e end são opcionais)
curl -X POST http://localhost:8000/v1/pipelines/run \
  -H "Content-Type: application/json" \
  -d '{}'

# Via CLI dentro do container
docker compose exec -it api bash
dataops run

# Via CLI local
uv run dataops run
```

### Endpoints disponíveis

| Método | Rota | Descrição |
| :--- | :--- | :--- |
| `GET` | `/health` | Valida conexão com o PostgreSQL 17 e acesso ao `data_dir` |
| `POST` | `/v1/pipelines/run` | Executa o pipeline completo (aceita `process_id`, `start` e `end` opcionais) |
| `GET` | `/v1/artifacts/{process_id}` | Retorna os caminhos dos artefatos e o `audit_report.json` da execução |

Os arquivos finais são gravados de forma atômica em `data/gold/<process_id>/`:
- `transactions_products.csv` — 9 colunas, data `DD/MM/YYYY`, UTF-8, sem PII
- `planejado_vs_realizado.csv` — `FULL OUTER JOIN` diário sem fan-out
- `audit_report.json` — contagens, deltas de auditoria e nota de schema drift

---

## Testes e qualidade

Com o PostgreSQL 17 do Compose no ar:

```bash
uv run ruff check src tests
uv run pyright src
uv run pytest -v
```

- `tests/test_domain_core.py` — janela de 60 dias, taxonomia de 5 partes, sanitização de PII, produto órfão e tolerância de deltas.
- `tests/test_sql_reconciliation.py` — queries reais no PostgreSQL 17 (conservação de totais no `planejado.csv`, anti-fan-out com múltiplas audiências e casamento `unaccent`).
- `tests/test_pipeline_e2e.py` — renovação de token no `401`, retry no `202` e execução ponta a ponta com escrita em disco.

---

## Decisões e trade-offs

- **Orientado a funções (sem `class Service`/`Client`):** uso `@dataclass(frozen=True, slots=True)` apenas como struct imutável de dados (zero métodos) e `BaseModel`/`BaseSettings` na borda do FastAPI. Dependências entram via `Callable`/`partial`, e o cache do token OAuth com `asyncio.Lock` vive numa closure em `infra/reports_api.py`.
- **Polars + `Decimal` em vez de Pandas:** garante precisão monetária nativa (`pl.Decimal`) sem erro de `float64`, imagem Docker mais enxuta e código declarativo para o join e exportação de CSV.
- **SQL Medallion + anti-fan-out:** como o realizado possui `audiencia` e `regiao` extras em relação ao planejado, pré-agrego ambos por `(run_id, data, unaccent(LOWER(...)))` antes do `FULL OUTER JOIN` para não multiplicar o planejado. O isolamento por `run_id` garante idempotência sem `TRUNCATE` global.
- **ADR — `cost` mapeado para `receita_realizada`:** na API real, `media_performance` retorna apenas `cost` como métrica monetária (não existe campo `receita`). Mantive `cost` intacto na Bronze (`bronze_media_performance`) e fiz o mapeamento explícito na Silver (`silver_realizado_taxonomia`), registrando a decisão aqui e no `audit_report.json`.
- **Zero Trust / PII:** os 6 campos sensíveis de `user_data` (`name`, `email`, `phone_number`, `address`, `zipcode`, `birthdate`) são descartados em `sanitize_transactions` antes mesmo de gravar a Bronze.
- **Porta do Postgres no host (`5433`):** exposta via `${POSTGRES_PORT:-5433}:5432` para evitar conflito com instalações locais na `5432`.

---

## Execução oficial

| Campo | Valor |
| :--- | :--- |
| **`process_id`** | `3c0f1183-688f-4f6b-82f5-fe0fed365962` |
| **`transactions_products.csv`** | 439 linhas · 9 colunas · `DD/MM/YYYY` · zero PII |
| **`planejado_vs_realizado.csv`** | 850 linhas · `FULL OUTER JOIN` · maior delta `1.0E-15` |
