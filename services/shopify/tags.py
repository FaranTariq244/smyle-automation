"""
Shopify order tags for shipments that will never have tracking.

About 40% of orders ship on untracked services (RM Nederland letter mail,
PostNL "non tracked" post). Odoo marks them fulfilled, so in Shopify they look
exactly like a tracked order whose tracking hasn't synced yet: Fulfilled, no
tracking. The customer-service AI agent (Engaige) reads order tags, so we tag
these orders to tell the two apart:

    untracked-shipment        shipped without tracking, by design
    ship:rm-mail              RM Nederland letter mail ("RM Gemengd Extra ...")
    ship:postnl-untracked     PostNL "Boxable non tracked" (EU/ROW, Belgium)

The tag is decided by the portal's delivery mode, never by a tracking code
merely being absent — a tracked method with no code is a real problem and must
stay untagged so it shows up as "tracking missing".

Writes only ever ADD tags (tagsAdd appends, never replaces) and never notify
the customer. Requires the write_orders scope (granted 2026-10-16).
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional, Tuple

from . import audit, client

log = logging.getLogger(__name__)

UNTRACKED_TAG = "untracked-shipment"
RM_MAIL_TAG = "ship:rm-mail"
POSTNL_UNTRACKED_TAG = "ship:postnl-untracked"

# Orders per tagsAdd request, sent as GraphQL aliases. Each tagsAdd costs
# 10 points, so 20 per request stays far inside the 1,000-point query limit.
BATCH_SIZE = 20


def tags_for(delivery_mode: str, shipper: str, has_tracking: bool) -> Optional[List[str]]:
    """Tags an order should carry, or None if it isn't an untracked shipment."""
    if has_tracking:
        return None
    mode = (delivery_mode or "").lower()
    if (shipper or "").strip().lower() == "rm nederland" or mode.startswith("rm gemengd"):
        return [UNTRACKED_TAG, RM_MAIL_TAG]
    if "non tracked" in mode:
        return [UNTRACKED_TAG, POSTNL_UNTRACKED_TAG]
    return None


def missing_tags(wanted: List[str], existing: List[str]) -> List[str]:
    """The subset of `wanted` the order doesn't carry yet (case-insensitive)."""
    have = {t.strip().lower() for t in existing or []}
    return [t for t in wanted if t.lower() not in have]


def add_tags_bulk(items: List[Tuple[str, str, List[str]]]) -> Dict[str, str]:
    """Add tags to many orders, BATCH_SIZE per request.

    `items` is [(order_gid, order_name, tags)]. Returns {order_name: result},
    where result is "OK" or "ERROR <reason>". One order's userError doesn't
    fail the rest of its batch; a request-level failure fails the whole batch.
    """
    results: Dict[str, str] = {}
    for i in range(0, len(items), BATCH_SIZE):
        batch = items[i:i + BATCH_SIZE]
        params = ", ".join(f"$id{n}: ID!, $tags{n}: [String!]!" for n in range(len(batch)))
        body = "\n".join(
            f"t{n}: tagsAdd(id: $id{n}, tags: $tags{n}) {{ userErrors {{ field message }} }}"
            for n in range(len(batch))
        )
        variables: Dict[str, Any] = {}
        for n, (gid, _name, tags) in enumerate(batch):
            variables[f"id{n}"] = gid
            variables[f"tags{n}"] = tags

        try:
            data = client.graphql(f"mutation({params}) {{\n{body}\n}}", variables)
        except Exception as exc:
            for gid, name, tags in batch:
                results[name] = f"ERROR {exc}"[:500]
                _audit(gid, name, tags, False, str(exc))
            log.error("tagsAdd batch of %d failed: %s", len(batch), exc)
            continue

        for n, (gid, name, tags) in enumerate(batch):
            errors = ((data or {}).get(f"t{n}") or {}).get("userErrors") or []
            if errors:
                detail = "; ".join(str(e.get("message")) for e in errors)
                results[name] = f"ERROR {detail}"
                _audit(gid, name, tags, False, detail)
            else:
                results[name] = "OK"
                _audit(gid, name, tags, True, "tags: " + ", ".join(tags))
    return results


def _audit(gid: str, name: str, tags: List[str], ok: bool, result: str) -> None:
    audit.record("tags_add", gid, "", None, None, False, ok, result[:500], name)
