"""Dummy workflow that fails the way a network blip does.

Validates that the supervisor re-runs a transient failure WITHOUT invoking the
fix agent, and reports it as an outside-service outage. Fails on attempt 1 and
succeeds on attempt 2, using a marker file to tell the attempts apart.
"""
import os
import sys
from pathlib import Path

FLAG = Path(__file__).resolve().parent / ".selftest_transient_attempt"

# SELFTEST_TRANSIENT_ALWAYS_FAIL=1 exercises the other branch: a transient
# failure that survives the retry and must be reported as an outage.
if os.environ.get("SELFTEST_TRANSIENT_ALWAYS_FAIL") != "1" and FLAG.exists():
    FLAG.unlink()
    print("Workflow completed successfully.")
    sys.exit(0)

FLAG.write_text("1", encoding="utf-8")
print("Shopify lookup failed: HTTPSConnectionPool(host='smyle-bv.myshopify.com', "
      "port=443): Max retries exceeded with url: /admin/api/2025-01/graphql.json")
sys.exit(1)
