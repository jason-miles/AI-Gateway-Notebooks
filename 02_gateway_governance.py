# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Gateway governance — limits, logging, guardrails, failover
# MAGIC
# MAGIC Applies the full **AI Gateway** policy to the endpoint from `01`. One idempotent call configures
# MAGIC every control; re-running just re-asserts the desired state.
# MAGIC
# MAGIC | Feature | What it does | Business value |
# MAGIC |---|---|---|
# MAGIC | **Rate limits** | Cap QPM endpoint-wide **and** per user | Stops runaway cost & noisy-neighbour abuse |
# MAGIC | **Usage tracking** | Token/latency/cost to `system.ai_gateway.usage` | "Who spent what on which model", in SQL |
# MAGIC | **Inference tables** | Full request+response to a UC Delta table | Audit, debug, build eval sets |
# MAGIC | **Guardrails — PII** | Detect & block/mask PII in/out | Protect PHI/PII (POPIA/GDPR/HIPAA) |
# MAGIC | **Guardrails — keywords/topics** | Block keywords / restrict to allowed topics | Keep the assistant on-policy |
# MAGIC | **Guardrails — safety** | Block unsafe/harmful content | Baseline content safety |
# MAGIC | **Fallbacks** | Auto-failover to a secondary served entity | Resilience with no app change |

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

c = cfg()

if not endpoint_exists(c["endpoint_name"]):
    raise RuntimeError(
        f"Endpoint '{c['endpoint_name']}' does not exist yet. Run 01_provision_endpoint first."
    )

# Inference logging needs a UC schema to write to — create it idempotently.
ensure_schema(c["catalog"], c["schema"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the `ai_gateway` policy
# MAGIC Each block below maps 1:1 to a feature in the table above. Empty/`NONE` options are omitted.

# COMMAND ----------

# --- Rate limits: an endpoint-wide ceiling + a per-user default -------------------------------
rate_limits = [
    {"calls": c["requests_per_minute"], "renewal_period": "minute", "key": "endpoint"},
    {"calls": c["per_user_requests_per_minute"], "renewal_period": "minute", "key": "user"},
]

# --- Guardrails: PII behaviour, optional keyword/topic filters, safety -------------------------
def guardrail_params(include_filters: bool) -> dict:
    p = {"safety": True}
    if c["pii_behavior"] != "NONE":
        p["pii"] = {"behavior": c["pii_behavior"]}
    if include_filters and c["blocked_keywords"]:
        p["invalid_keywords"] = c["blocked_keywords"]
    if include_filters and c["allowed_topics"]:
        p["valid_topics"] = c["allowed_topics"]
    return p

guardrails = {
    "input": guardrail_params(include_filters=True),    # keyword/topic filters apply to prompts
    "output": guardrail_params(include_filters=False),  # PII + safety also scrub responses
}

# --- Assemble the full gateway config ----------------------------------------------------------
ai_gateway = {
    "usage_tracking_config": {"enabled": True},
    "inference_table_config": {
        "enabled": True,
        "catalog_name": c["catalog"],
        "schema_name": c["schema"],
        "table_name_prefix": c["inference_table_prefix"],
    },
    "rate_limits": rate_limits,
    "guardrails": guardrails,
}
# Only enable automatic failover when a fallback served entity was provisioned in 01.
if c["fallback_model"]:
    ai_gateway["fallback_config"] = {"enabled": True}

print(json.dumps(ai_gateway, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply (idempotent)
# MAGIC > **Note on inference tables & storage:** the *UI* "Set up inference tables" dialog only accepts a
# MAGIC > catalog on **external** storage. The **API path used here has no such restriction** — it works on
# MAGIC > default/managed storage too. That's why we configure it in code.

# COMMAND ----------

try:
    rest("PUT", f"/api/2.0/serving-endpoints/{c['endpoint_name']}/ai-gateway", ai_gateway)
    print("✅ AI Gateway policy applied.")
    wait_until_ready(c["endpoint_name"])
except Exception as e:
    raise RuntimeError(
        "Applying the gateway policy failed. Check: (a) you have CAN MANAGE on the endpoint, "
        "(b) the catalog/schema exist and you can create tables there, (c) guardrail field names "
        f"match your workspace's API version. Detail: {e}"
    ) from e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify the applied policy

# COMMAND ----------

live = rest("GET", f"/api/2.0/serving-endpoints/{c['endpoint_name']}/ai-gateway")
print(json.dumps(live, indent=2))
print("\nInference logs will appear in:",
      f"`{c['catalog']}`.`{c['schema']}`.`{c['inference_table_prefix']}_payload` (within ~1 hour of first traffic)")

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ **Governance applied.** Guardrail tip: start PII in **MASK** and run new keyword/topic filters
# MAGIC in a **low** state first, watch the inference table, then tighten to **BLOCK**. Next:
# MAGIC `03_observability` to query cost & audit, then `04_smoke_tests` to prove the controls fire.
