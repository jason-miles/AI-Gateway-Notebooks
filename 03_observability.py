# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Observability — cost, attribution & audit
# MAGIC
# MAGIC Everything the gateway logs is **queryable in SQL** — no bespoke pipeline. This notebook answers
# MAGIC the CFO's *"what does it cost?"*, the FinOps *"who spent it?"*, and compliance's *"what was said?"*.
# MAGIC
# MAGIC **Prerequisite:** read access to `system.billing`, `system.ai_gateway`, `system.serving`
# MAGIC (a metastore admin grants `USE SCHEMA, SELECT`). Cost tables lag a few hours for brand-new
# MAGIC endpoints; `system.ai_gateway.usage` populates within minutes.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

c = cfg()
ep = c["endpoint_name"]
payload_table = f"`{c['catalog']}`.`{c['schema']}`.`{c['inference_table_prefix']}_payload`"

# COMMAND ----------

# MAGIC %md
# MAGIC ## A · Cost by endpoint, last 14 days (USD) — the headline

# COMMAND ----------

display(spark.sql(f"""
SELECT u.usage_metadata.endpoint_name AS endpoint,
       ROUND(SUM(u.usage_quantity), 1)                                        AS dbus,
       ROUND(SUM(u.usage_quantity * lp.pricing.effective_list.default), 2)    AS list_cost_usd
FROM system.billing.usage u
JOIN system.billing.list_prices lp
  ON u.cloud = lp.cloud AND u.sku_name = lp.sku_name
 AND u.usage_start_time >= lp.price_start_time
 AND (lp.price_end_time IS NULL OR u.usage_start_time < lp.price_end_time)
WHERE u.billing_origin_product = 'MODEL_SERVING'
  AND u.usage_date >= current_date() - 14
  AND u.usage_metadata.endpoint_name IS NOT NULL
GROUP BY ALL ORDER BY list_cost_usd DESC LIMIT 20
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## B · Per-user attribution for THIS endpoint (the "who")
# MAGIC This is exactly what a single shared API key destroys — and what per-user identity restores.

# COMMAND ----------

display(spark.sql(f"""
SELECT requester, destination_model,
       COUNT(*)           AS requests,
       SUM(input_tokens)  AS input_tokens,
       SUM(output_tokens) AS output_tokens
FROM system.ai_gateway.usage
WHERE endpoint_name = '{ep}'
  AND event_time >= current_timestamp() - INTERVAL 7 DAY
GROUP BY ALL ORDER BY requests DESC LIMIT 25
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## C · Latency & status for THIS endpoint (SRE view)

# COMMAND ----------

display(spark.sql(f"""
SELECT destination_model, status_code,
       COUNT(*)                    AS requests,
       ROUND(AVG(latency_ms))      AS avg_latency_ms,
       ROUND(percentile(latency_ms, 0.95)) AS p95_latency_ms
FROM system.ai_gateway.usage
WHERE endpoint_name = '{ep}' AND event_time >= current_timestamp() - INTERVAL 7 DAY
GROUP BY ALL ORDER BY requests DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## D · What the gateway itself costs (guardrail evaluations)
# MAGIC Guardrails run a model on every request — that metered cost lands on its own `AI_GATEWAY` line,
# MAGIC so you can quantify (and tune) what your safety controls cost.

# COMMAND ----------

display(spark.sql("""
SELECT usage_date, ROUND(SUM(usage_quantity), 2) AS dbus
FROM system.billing.usage
WHERE billing_origin_product = 'AI_GATEWAY' AND usage_date >= current_date() - 30
GROUP BY ALL ORDER BY usage_date
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## E · Payload audit — the exact prompt & response
# MAGIC The "what did the agent actually say?" table. Auto-creates ~2–5 min after the first request.

# COMMAND ----------

try:
    display(spark.sql(f"""
    SELECT databricks_request_id, request_time, status_code, execution_duration_ms,
           request, response
    FROM {payload_table}
    ORDER BY request_time DESC LIMIT 10
    """))
except Exception as e:
    print(f"⚠️  {payload_table} not found yet. It appears within ~1 hour of the first request "
          f"through the endpoint (run 04_smoke_tests to generate traffic). Detail: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## F · Routing & fallback attempts (resilience view)
# MAGIC When the primary served entity fails, the gateway records each attempt — proof the fallback fired.

# COMMAND ----------

try:
    display(spark.sql(f"""
    SELECT endpoint_name, attempt.destination AS destination, attempt.priority AS priority,
           attempt.status_code AS status_code, COUNT(*) AS attempts
    FROM system.ai_gateway.usage
    LATERAL VIEW explode(routing_information.attempts) t AS attempt
    WHERE endpoint_name = '{ep}' AND event_time >= current_timestamp() - INTERVAL 7 DAY
    GROUP BY ALL ORDER BY attempts DESC
    """))
except Exception as e:
    print(f"⚠️  routing_information not available on this workspace's schema version yet. Detail: {e}")
