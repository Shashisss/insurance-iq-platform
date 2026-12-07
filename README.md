# Insurance IQ — a governed data platform

A metadata-driven insurance platform on Databricks. Six layers — bronze, silver, gold, semantic, agents,
audit — where every mapping, rule, measure and approval is a **row in a control table**, not code.

The rule the whole design follows:

> Automate what is deterministic. Validate what is inferred. Approve what carries business meaning. Trace everything.

## What is in here

```
notebooks/    16 pipeline notebooks — 24 tasks: run, discovery, drift, bronze, DQ, silver,
              six feeds, four products + gates, classify, draft measures, learn, reconcile, close
agent/        16 agent notebooks — DQ rules, schema drift, recovery, classification, LLM repair,
              measure drafting, fix learning, eval, budget, masks, relationships
_tools/       6 human surfaces — review card, chat lane, column trace, drift watch, promote, fixture
src/          the library: mapping engine, repair, rule engine, audit writer, semantic views,
              measure drafting, gold publisher, metadata reader, lane_b engine
tests/        3 suites — contract, mapping, drift (exposure violations must be 0)
skills/       the Lane B skill file and its tool contract
resources/    databricks.yml + jobs.yml for a bundle deploy
config/       dev / qa / prod
pylib/        product and DQ helpers used by the product notebooks
```

## The numbers it runs at

24 tasks · 11 silver tables · 6 gold products · 46 quality rules · 38 measures (31 approved) ·
5 domains · 26 dimensions · 5 relationships · 12 glossary terms · 0 exposure violations · ~15 min per run.

## Deploy

The notebooks reference `/src/pipeline/...` and the catalog `insurance`. To deploy elsewhere:

- change the workspace root (notebooks use absolute paths), or put this repo under `/src/pipeline` via a
  Databricks Repo;
- change the catalog in `src/common/config.py` and the job parameters;
- `databricks bundle deploy -t dev` with `resources/databricks.yml`.

## What is deliberately not here

No data, no secrets, no workspace-specific tokens. Job ids and the warehouse are configuration, not code.

## Known limits (deliberate)

Places where a person is required by design: approving a measure, approving a product column,
rejecting/revoking, approving a quality rule, confirming a classification.
Still open: quarantine replay, rename repair, approval routing, DQ thresholds, contracts, environments.
