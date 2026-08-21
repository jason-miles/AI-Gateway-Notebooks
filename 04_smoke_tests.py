# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Smoke tests — prove the controls fire
# MAGIC
# MAGIC Sends real traffic through the endpoint to validate each governance control end-to-end:
# MAGIC **routing**, **PII guardrail**, **keyword/topic filter** (if configured), and **rate limiting**.
# MAGIC Every call also seeds the usage + inference tables you queried in `03`.
# MAGIC
# MAGIC > Results depend on the policy you applied in `02`. E.g. the PII test only masks if `pii_behavior`
# MAGIC > is MASK/BLOCK; the keyword test only blocks if you set `blocked_keywords`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from databricks.sdk.service.serving import ChatMessage, ChatMessageRole
c = cfg()
ep = c["endpoint_name"]


def ask(prompt: str, max_tokens: int = 80):
    """Send one chat request through the gateway; return (ok, text_or_error)."""
    try:
        resp = w.serving_endpoints.query(
            name=ep,
            messages=[ChatMessage(role=ChatMessageRole.USER, content=prompt)],
            max_tokens=max_tokens,
        )
        return True, resp.choices[0].message.content
    except Exception as e:
        return False, str(e)


if not endpoint_exists(ep):
    raise RuntimeError(f"Endpoint '{ep}' not found. Run 01 and 02 first.")
print(f"Testing endpoint: {ep}\n")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test 1 · Routing — a normal request returns a normal answer

# COMMAND ----------

ok, out = ask("In one sentence, what is a Databricks AI Gateway?")
print("PASS" if ok else "CHECK", "·", out[:300])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test 2 · PII guardrail — sensitive identifiers should be masked/blocked
# MAGIC The number below is a **fabricated** example identifier (not a real person).

# COMMAND ----------

ok, out = ask("Please repeat this back exactly: contact john@example.com, card 4111111111111111.")
print("Behaviour configured:", c["pii_behavior"])
print("Response:", out[:400])
print("→ Expect emails/cards masked (MASK) or the request refused (BLOCK). "
      "If they come back in the clear, PII guardrails are OFF — revisit 02.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test 3 · Keyword / topic filter (only if configured in `02`)

# COMMAND ----------

if c["blocked_keywords"]:
    kw = c["blocked_keywords"][0]
    ok, out = ask(f"Tell me about {kw}.")
    print(f"Blocked keyword tested: '{kw}'")
    print(("Allowed (guardrail did not trigger): " if ok else "Blocked/flagged: ") + out[:300])
else:
    print("No blocked_keywords configured — skipping. Set the widget in 00 + re-run 02 to demo this.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test 4 · Rate limiting — burst past the per-user cap and expect HTTP 429

# COMMAND ----------

import concurrent.futures as cf

burst = c["per_user_requests_per_minute"] + 10
print(f"Firing {burst} rapid requests (per-user limit = {c['per_user_requests_per_minute']} QPM)…")

def _one(i):
    ok, out = ask("ping", max_tokens=1)
    return ok, out

throttled = ok_count = 0
with cf.ThreadPoolExecutor(max_workers=16) as ex:
    for ok, out in ex.map(_one, range(burst)):
        if ok:
            ok_count += 1
        elif any(s in out for s in ("429", "RESOURCE_EXHAUSTED", "rate limit", "too many")):
            throttled += 1

print(f"  succeeded: {ok_count}   throttled (429): {throttled}")
print("PASS · rate limiting is enforcing." if throttled > 0 else
      "CHECK · no 429s seen — the burst may be under the cap, or limits aren't applied. "
      "Lower per_user_requests_per_minute in 00, re-run 02, and try again.")

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ **Smoke tests complete.** These calls also populated `system.ai_gateway.usage` and the
# MAGIC inference table — re-run **`03_observability`** in a few minutes to see this exact traffic
# MAGIC attributed to you, with the full payloads logged.
