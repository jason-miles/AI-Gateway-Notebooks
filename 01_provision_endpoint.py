# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Provision the AI Gateway endpoint
# MAGIC
# MAGIC Creates (or **idempotently updates**) one serving endpoint that fronts **multiple external
# MAGIC models** through the AI Gateway. This is the "one front door, many models" pattern.
# MAGIC
# MAGIC **Features shown here**
# MAGIC - **External model served entities** — call OpenAI / Anthropic / … behind one Databricks endpoint.
# MAGIC - **Provider key management** — keys are read from a **Databricks secret scope** (UC-governed), never inline.
# MAGIC - **Traffic splitting / routing** — send a % of traffic to each served entity; swap models with no app change.
# MAGIC - **Fallbacks** — a secondary served entity for resilience (failover config applied in `02`).
# MAGIC
# MAGIC **Business value:** apps target one stable URL. You change providers, split traffic for A/B, or
# MAGIC add a fallback centrally — downstream code never changes, and every call stays governed.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prerequisite: provider keys in a secret scope
# MAGIC Store each provider's API key in a Databricks secret scope (UC-governed). One-time, via the CLI:
# MAGIC ```bash
# MAGIC databricks secrets create-scope <secret_scope>
# MAGIC databricks secrets put-secret <secret_scope> <primary_key_name>    # paste the OpenAI key
# MAGIC databricks secrets put-secret <secret_scope> <fallback_key_name>   # paste the Anthropic key
# MAGIC ```
# MAGIC The endpoint references them as `{{secrets/<scope>/<key>}}` — the value never appears in config,
# MAGIC notebooks, or logs. The cell below checks the scope exists and warns clearly if not.

# COMMAND ----------

c = cfg()

# Verify the secret scope + keys exist before we try to use them (clear, early failure).
scopes = [s.name for s in w.secrets.list_scopes()]
if c["secret_scope"] not in scopes:
    raise RuntimeError(
        f"Secret scope '{c['secret_scope']}' not found. Create it and add the provider keys "
        f"(see the markdown cell above), or point the 'secret_scope' widget at an existing scope."
    )
_keys = [k.key for k in w.secrets.list_secrets(c["secret_scope"])]
for kn in [c["primary_key_name"]] + ([c["fallback_key_name"]] if c["fallback_model"] else []):
    if kn and kn not in _keys:
        raise RuntimeError(f"Secret '{kn}' not found in scope '{c['secret_scope']}'. Add it, then re-run.")
print(f"✅ secret scope '{c['secret_scope']}' has the required provider keys")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the served entities + traffic split

# COMMAND ----------

def served_entity(name: str, provider: str, model: str, scope: str, key_name: str) -> dict:
    """One external-model served entity. Key is a secret reference, never a literal.

    Works for any single-API-key provider — openai, anthropic, cohere, palm, ai21labs —
    via the `<provider>_config` / `<provider>_api_key` convention. Multi-field providers
    (amazon-bedrock, google-cloud-vertex-ai, databricks) need extra keys (region, project,
    workspace_url, …); extend the config dict accordingly for those.
    """
    return {
        "name": name,
        "external_model": {
            "name": model,
            "provider": provider,
            "task": "llm/v1/chat",
            f"{provider}_config": {f"{provider}_api_key": f"{{{{secrets/{scope}/{key_name}}}}}"},
        },
    }

entities = [served_entity("primary", c["primary_provider"], c["primary_model"],
                          c["secret_scope"], c["primary_key_name"])]
routes = [{"served_model_name": "primary", "traffic_percentage": 100}]

if c["fallback_model"]:
    entities.append(served_entity("fallback", c["fallback_provider"], c["fallback_model"],
                                  c["secret_scope"], c["fallback_key_name"]))
    # Primary takes all live traffic; the fallback is used on failure (failover enabled in 02).
    routes = [
        {"served_model_name": "primary", "traffic_percentage": 100},
        {"served_model_name": "fallback", "traffic_percentage": 0},
    ]

endpoint_config = {"served_entities": entities, "traffic_config": {"routes": routes}}
# Safe to print: keys are secret *references* (e.g. {{secrets/scope/key}}), never values.
print(json.dumps(endpoint_config, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create or update (idempotent — safe to re-run)

# COMMAND ----------

name = c["endpoint_name"]
try:
    if endpoint_exists(name):
        print(f"Endpoint '{name}' exists → updating its config (served entities + traffic).")
        rest("PUT", f"/api/2.0/serving-endpoints/{name}/config", endpoint_config)
    else:
        print(f"Endpoint '{name}' not found → creating.")
        rest("POST", "/api/2.0/serving-endpoints", {"name": name, "config": endpoint_config})
    wait_until_ready(name)
except Exception as e:
    raise RuntimeError(
        f"Provisioning '{name}' failed. Common causes: bad provider/model name, missing secret, "
        f"or no permission to create serving endpoints. Detail: {e}"
    ) from e

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ **Endpoint provisioned.** Continue to **`02_gateway_governance`** to layer on rate limits,
# MAGIC usage tracking, inference logging, guardrails, and failover. The invocation URL:

# COMMAND ----------

ep = w.serving_endpoints.get(name)
host = spark.conf.get("spark.databricks.workspaceUrl", "<workspace-host>")
print(f"POST https://{host}/serving-endpoints/{name}/invocations")
print("Served entities:", [e.get("name") for e in endpoint_config["served_entities"]])
