# Databricks AI Gateway feature notebooks

Hardened, **parameterised**, **idempotent** Databricks notebooks that stand up and showcase the full
Unity AI Gateway feature set. No hardcoded workspace values — everything is a widget. Exported in
Databricks **source (`.py`) format**; import the folder via **Workspace → Import** or a Git folder.

## Run order
| # | Notebook | Configures |
|---|----------|-----------|
| 00 | `00_config.py` | Widgets (catalog, schema, endpoint, models, limits, guardrails) + shared idempotent helpers. `%run` by the others. |
| 01 | `01_provision_endpoint.py` | External-model served entities · provider keys from a secret scope · traffic splitting · fallback entity |
| 02 | `02_gateway_governance.py` | Rate limits (endpoint + per-user) · usage tracking · inference/payload logging · guardrails (PII, keywords, topics, safety) · failover |
| 03 | `03_observability.py` | Cost by endpoint ($) · per-user attribution · latency/status · guardrail spend · payload audit · routing/fallback |
| 04 | `04_smoke_tests.py` | Live validation: routing, PII masking, keyword filter, rate-limit 429 |

## Prerequisites
- **Serverless SQL warehouse or a cluster** (SDK + Spark available).
- **Permission** to create serving endpoints and `CAN MANAGE` on the endpoint.
- **Unity Catalog**: a catalog/schema you can create tables in (for inference logs).
- **Provider keys** in a Databricks **secret scope** (see `01`): `databricks secrets create-scope …` then `put-secret …`.
- For `03`: `USE SCHEMA, SELECT` on `system.billing`, `system.ai_gateway`, `system.serving`.

## Design notes
- **Idempotent:** `01`/`02` check-before-create and re-assert desired state — safe to re-run.
- **No secrets in code:** provider keys are referenced as `{{secrets/<scope>/<key>}}`.
- **Robust:** every external call is wrapped with a clear, actionable error message.
- **Portable:** point the widgets at any workspace/catalog/models — nothing here is workspace-specific.

> Prefer infrastructure-as-code? The companion **AI-Gateway-Terraform** repo provisions the same setup declaratively.

---

## Notice
Provided by **Databricks Field Engineering** for demonstration and enablement — **not an official
Databricks product**, offered **as-is without warranty**. All example data is **synthetic** (no real
customer or personal data); no secrets are included (provider keys are secret references). Databricks
features evolve — validate against your workspace's current APIs before production use. See `NOTICE.md`.
