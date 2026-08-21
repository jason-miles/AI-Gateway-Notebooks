# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Config & Helpers — Unity AI Gateway demo
# MAGIC
# MAGIC **Run this first, or `%run ./00_config` from the other notebooks.** It defines every
# MAGIC parameter as a **widget** (no hardcoded workspace values) and a set of small, **idempotent,
# MAGIC error-handled** helper functions the other notebooks reuse.
# MAGIC
# MAGIC | Notebook | What it configures |
# MAGIC |---|---|
# MAGIC | `01_provision_endpoint` | External-model served entities, traffic split, fallbacks, provider keys |
# MAGIC | `02_gateway_governance` | Rate limits, usage tracking, inference/payload logging, guardrails (PII, topics, keywords) |
# MAGIC | `03_observability` | Cost, per-user attribution, payload audit, routing/fallback (system tables) |
# MAGIC | `04_smoke_tests` | Live validation of routing, guardrails, and rate limits |
# MAGIC
# MAGIC **Why this matters:** the AI Gateway is one governed front door for every model. Configuring it
# MAGIC as code (or via these notebooks) means every downstream app inherits the same controls — you
# MAGIC don't re-implement governance per app.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters (widgets)
# MAGIC Everything a customer must change lives here. Nothing below is hardcoded.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "1 · UC catalog (for inference logs)")
dbutils.widgets.text("schema", "ai_gateway", "2 · UC schema (created if missing)")
dbutils.widgets.text("endpoint_name", "ai-gateway-demo", "3 · Serving endpoint name")
dbutils.widgets.text("inference_table_prefix", "aigw", "4 · Inference table name prefix")

# Provider keys are read from a Databricks secret scope (never inline). See 01 for setup.
dbutils.widgets.text("secret_scope", "ai_gateway", "5 · Secret scope holding provider keys")
dbutils.widgets.text("primary_key_name", "openai_api_key", "6 · Secret key: primary provider")
dbutils.widgets.text("fallback_key_name", "anthropic_api_key", "7 · Secret key: fallback provider")

# Served entities (external models). Provider ∈ openai | anthropic | ...
dbutils.widgets.text("primary_provider", "openai", "8 · Primary provider")
dbutils.widgets.text("primary_model", "gpt-4o", "9 · Primary external model")
dbutils.widgets.text("fallback_provider", "anthropic", "10 · Fallback provider")
dbutils.widgets.text("fallback_model", "claude-3-5-sonnet-20241022", "11 · Fallback external model")

# Governance
dbutils.widgets.text("requests_per_minute", "500", "12 · Endpoint rate limit (QPM)")
dbutils.widgets.text("per_user_requests_per_minute", "50", "13 · Per-user rate limit (QPM)")
dbutils.widgets.dropdown("pii_behavior", "MASK", ["NONE", "BLOCK", "MASK"], "14 · PII guardrail behaviour")
dbutils.widgets.text("blocked_keywords", "", "15 · Blocked keywords (comma-sep, optional)")
dbutils.widgets.text("allowed_topics", "", "16 · Allowed topics (comma-sep, optional)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Workspace client, config reader, and helpers

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, DatabricksError
import time, json

w = WorkspaceClient()


def _w(name: str) -> str:
    return dbutils.widgets.get(name).strip()


def require(name: str) -> str:
    """Read a widget and fail with a clear message if it's blank."""
    val = _w(name)
    if not val:
        raise ValueError(
            f"Required parameter '{name}' is empty. Set it in the widget bar at the top and re-run."
        )
    return val


def _csv(name: str):
    raw = _w(name)
    return [x.strip() for x in raw.split(",") if x.strip()] if raw else []


def cfg() -> dict:
    """All parameters as a validated dict."""
    c = {
        "catalog": require("catalog"),
        "schema": require("schema"),
        "endpoint_name": require("endpoint_name"),
        "inference_table_prefix": require("inference_table_prefix"),
        "secret_scope": require("secret_scope"),
        "primary_key_name": require("primary_key_name"),
        "fallback_key_name": _w("fallback_key_name"),
        "primary_provider": require("primary_provider"),
        "primary_model": require("primary_model"),
        "fallback_provider": _w("fallback_provider"),
        "fallback_model": _w("fallback_model"),
        "requests_per_minute": int(require("requests_per_minute")),
        "per_user_requests_per_minute": int(require("per_user_requests_per_minute")),
        "pii_behavior": require("pii_behavior"),
        "blocked_keywords": _csv("blocked_keywords"),
        "allowed_topics": _csv("allowed_topics"),
    }
    return c


def rest(method: str, path: str, body: dict | None = None, retries: int = 4):
    """REST wrapper over the authenticated SDK client with clear errors and
    exponential-backoff retry on transient failures (429 / 5xx / timeouts)."""
    transient = ("429", "too many", "rate limit", "timeout", "temporarily",
                 "500", "502", "503", "504", "unavailable")
    attempt = 0
    while True:
        try:
            return w.api_client.do(method, path, body=body)
        except DatabricksError as e:
            msg = str(e).lower()
            attempt += 1
            if attempt <= retries and any(t in msg for t in transient):
                wait = min(2 ** attempt, 30)
                print(f"  … transient error on {method} {path} (attempt {attempt}/{retries}); "
                      f"retrying in {wait}s")
                time.sleep(wait)
                continue
            raise RuntimeError(f"{method} {path} failed after {attempt} attempt(s): {e}") from e


def endpoint_exists(name: str) -> bool:
    try:
        w.serving_endpoints.get(name)
        return True
    except NotFound:
        return False


def wait_until_ready(name: str, timeout_min: int = 30):
    """Poll until the endpoint's config update finishes; clear message on failure/timeout."""
    deadline = time.time() + timeout_min * 60
    while time.time() < deadline:
        ep = w.serving_endpoints.get(name)
        state = ep.state
        ready = getattr(state, "ready", None)
        update = getattr(state, "config_update", None)
        print(f"  … {name}: ready={ready} config_update={update}")
        if str(update) in ("ServingEndpointDetailedConfigUpdate.NOT_UPDATING", "NOT_UPDATING", "None"):
            if str(ready) in ("EndpointStateReady.READY", "READY"):
                print(f"  ✅ {name} is READY")
                return ep
            if str(update) in ("UPDATE_FAILED", "ServingEndpointDetailedConfigUpdate.UPDATE_FAILED"):
                raise RuntimeError(f"Endpoint '{name}' config update FAILED — check the Serving UI logs.")
        time.sleep(15)
    raise TimeoutError(f"Endpoint '{name}' not READY within {timeout_min} min.")


def ensure_schema(catalog: str, schema: str):
    """Idempotently create the catalog schema used for inference logging."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    print(f"  ✅ schema `{catalog}`.`{schema}` ready")


print("✅ 00_config loaded — helpers: require, cfg, rest, endpoint_exists, wait_until_ready, ensure_schema")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Config summary

# COMMAND ----------

try:
    _c = cfg()
    print(json.dumps({k: v for k, v in _c.items() if "key" not in k}, indent=2))
    print("\nProvider keys are read from secret scope:", _c["secret_scope"],
          "→ keys:", _c["primary_key_name"], "/", _c["fallback_key_name"] or "(none)")
except Exception as e:
    print("⚠️  Fix the parameters above, then re-run. Detail:", e)
