"""
Shopify Admin API client for the Smyle store (smyle-bv.myshopify.com).

Authentication: an admin access token (shpat_...) issued to the
"Bridge Influencers" custom app installed on the store. Credentials are
read from (in priority order):
    1. environment variables
    2. shopify.env at the project root (gitignored)
    3. config_store

Required settings:
    SMYLE_SHOP_DOMAIN    e.g. "smyle-bv" (with or without .myshopify.com)
    SMYLE_ACCESS_TOKEN   shpat_...
Optional:
    SHOPIFY_API_VERSION  defaults to 2025-01

Token scopes: read_orders, write_price_rules, read_customers.
Note: read_orders (without read_all_orders) only exposes orders from the
last ~60 days.

API docs: https://shopify.dev/docs/api/admin-graphql
"""

from __future__ import annotations

import logging
import os
import re
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests

from config_store import get_setting

log = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_ROOT / "shopify.env"

_DEFAULT_API_VERSION = "2025-01"

_env_file_cache: Optional[Dict[str, str]] = None


def _load_env_file() -> Dict[str, str]:
    """Parse shopify.env (minimal .env format, supports inline # comments)."""
    global _env_file_cache
    if _env_file_cache is None:
        env: Dict[str, str] = {}
        if ENV_FILE.exists():
            for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, val = line.split("=", 1)
                env[key.strip()] = val.split("#", 1)[0].strip()
        _env_file_cache = env
    return _env_file_cache


def _get_config(key: str, default: Optional[str] = None) -> Optional[str]:
    return os.getenv(key) or _load_env_file().get(key) or get_setting(key, default)


def get_shop_domain() -> str:
    """Return the bare shop subdomain, e.g. "smyle-bv"."""
    domain = _get_config("SMYLE_SHOP_DOMAIN")
    if not domain:
        raise RuntimeError(
            "SMYLE_SHOP_DOMAIN not configured. "
            "Set it in shopify.env at the project root or as an env var."
        )
    return domain.replace(".myshopify.com", "")


def get_access_token() -> str:
    token = _get_config("SMYLE_ACCESS_TOKEN")
    if not token:
        raise RuntimeError(
            "SMYLE_ACCESS_TOKEN not configured. "
            "Set it in shopify.env at the project root or as an env var."
        )
    return token


def _base_url() -> str:
    version = _get_config("SHOPIFY_API_VERSION", _DEFAULT_API_VERSION)
    return f"https://{get_shop_domain()}.myshopify.com/admin/api/{version}"


def _headers() -> Dict[str, str]:
    return {
        "X-Shopify-Access-Token": get_access_token(),
        "Content-Type": "application/json",
    }


# Transport-level faults worth another attempt. requests raises these instead
# of returning a response, so the 429 handler below never sees them: a single
# ConnectTimeout to smyle-bv.myshopify.com used to abort whichever caller was
# unlucky (it took out the TikTok to-ship sync on 2026-09-08).
_TRANSIENT_EXC = (
    requests.exceptions.ConnectionError,   # includes ConnectTimeout
    requests.exceptions.Timeout,           # read timeout
    requests.exceptions.ChunkedEncodingError,
)
_RETRY_STATUS = (500, 502, 503, 504)   # 429 is handled separately (Retry-After)
_CONNECT_TIMEOUT = 15                  # seconds allowed just to open the socket


def _split_timeout(timeout):
    """Give the connect phase its own short cap.

    A scalar requests timeout covers connect AND read, so a stalled connect can
    eat the caller's whole budget before anything is retried. Keep the caller's
    value for the read and cap the connect at _CONNECT_TIMEOUT.
    """
    if timeout is None or isinstance(timeout, tuple):
        return timeout
    return (min(_CONNECT_TIMEOUT, timeout), timeout)


def _is_mutation(query: str) -> bool:
    """True when a GraphQL document contains a mutation operation.

    A mutation must not be replayed after the request has already gone out —
    the server may have applied it (a duplicate fulfillmentCreate, say) and
    only the reply got lost. Failures that prove the request never landed
    (connect timeout, 429) are still retried for mutations too.
    """
    return re.search(r"(?m)^\s*mutation\b", query) is not None


def _request_with_retry(method: str, url: str, max_retries: int = 5,
                        replay_safe: bool = True, **kwargs) -> requests.Response:
    """Send an HTTP request, retrying rate-limits and transient network faults.

    Retried with exponential backoff: 429 (honouring Retry-After), Shopify 5xx,
    and the transport errors in _TRANSIENT_EXC. When replay_safe is False only
    failures that cannot have reached Shopify are retried — see _is_mutation.
    """
    kwargs["timeout"] = _split_timeout(kwargs.get("timeout"))
    endpoint = url.split("?")[0]
    for attempt in range(max_retries + 1):
        last = attempt == max_retries
        try:
            resp = requests.request(method, url, **kwargs)
        except _TRANSIENT_EXC as exc:
            # A connect timeout never reached Shopify, so it is replayable even
            # for a mutation; anything else may have been applied server-side.
            safe = replay_safe or isinstance(exc, requests.exceptions.ConnectTimeout)
            if last or not safe:
                raise
            reason = f"{type(exc).__name__}: {str(exc)[:120]}"
            wait = min(2 * (2 ** attempt), 60.0)
        else:
            if resp.status_code == 429:
                pass                                  # never applied — always retry
            elif resp.status_code in _RETRY_STATUS and replay_safe:
                pass
            else:
                return resp
            if last:
                resp.raise_for_status()
                return resp
            reason = f"HTTP {resp.status_code}"
            wait = float(resp.headers.get("Retry-After", 2 * (2 ** attempt)))

        log.warning(
            "Shopify %s %s failed (%s) — retrying in %.1fs (attempt %d/%d)",
            method.upper(), endpoint, reason, wait, attempt + 1, max_retries,
        )
        time.sleep(wait)
    raise RuntimeError("unreachable")  # keeps type checkers happy


# Last reported leaky-bucket state, so bulk callers can pace themselves before
# Shopify has to push back. Updated on every GraphQL response.
_last_throttle: Dict[str, Any] = {}


def throttle_status() -> Dict[str, Any]:
    """Most recent {currentlyAvailable, maximumAvailable, restoreRate}, if known."""
    return dict(_last_throttle)


def wait_for_capacity(need_fraction: float = 0.25, timeout: float = 30.0) -> float:
    """Block until the cost bucket is at least `need_fraction` full.

    Cheap insurance for bulk writes: rather than sprinting until Shopify
    returns THROTTLED and then backing off, pause while the bucket refills.
    Returns how long we waited.
    """
    status = throttle_status()
    available = status.get("currentlyAvailable")
    maximum = status.get("maximumAvailable")
    restore = status.get("restoreRate") or 50
    if available is None or not maximum:
        return 0.0

    target = maximum * need_fraction
    if available >= target:
        return 0.0

    wait = min((target - available) / restore, timeout)
    if wait > 0:
        log.info("Shopify bucket at %s/%s — pausing %.1fs to refill",
                 available, maximum, wait)
        time.sleep(wait)
    return wait


def _is_throttled(body: Dict[str, Any]) -> bool:
    """True when a 200 response is actually a rate-limit rejection.

    GOTCHA: GraphQL throttling does NOT come back as HTTP 429. Shopify returns
    HTTP 200 with {"errors": [{"extensions": {"code": "THROTTLED"}}]} and no
    data, so the 429 handler in _request_with_retry never sees it.
    """
    for err in body.get("errors") or []:
        if isinstance(err, dict) and (err.get("extensions") or {}).get("code") == "THROTTLED":
            return True
    return False


def _throttle_wait(body: Dict[str, Any], attempt: int) -> float:
    """How long to wait before retrying a throttled query.

    Shopify reports the leaky bucket in extensions.cost, so we can wait exactly
    long enough for the missing points to be restored rather than guessing.
    """
    cost = (body.get("extensions") or {}).get("cost") or {}
    status = cost.get("throttleStatus") or {}
    needed = cost.get("requestedQueryCost") or 0
    available = status.get("currentlyAvailable")
    restore = status.get("restoreRate") or 50

    if available is not None and needed > available and restore:
        return min((needed - available) / restore + 0.25, 30.0)
    return min(1.0 * (2 ** attempt), 30.0)   # fall back to exponential backoff


def graphql(query: str, variables: Optional[Dict[str, Any]] = None,
            max_retries: int = 5) -> Dict[str, Any]:
    """Run a GraphQL query against the Admin API and return the `data` payload.

    Retries automatically when Shopify throttles the query. Raises RuntimeError
    for any other GraphQL error.
    """
    body: Dict[str, Any] = {}
    for attempt in range(max_retries + 1):
        resp = _request_with_retry(
            "POST",
            f"{_base_url()}/graphql.json",
            json={"query": query, "variables": variables or {}},
            headers=_headers(),
            timeout=120,
            replay_safe=not _is_mutation(query),
        )
        resp.raise_for_status()
        body = resp.json()

        cost = (body.get("extensions") or {}).get("cost") or {}
        if cost.get("throttleStatus"):
            _last_throttle.update(cost["throttleStatus"])

        if not _is_throttled(body):
            break

        if attempt == max_retries:
            raise RuntimeError(
                f"Shopify throttled this query {max_retries + 1} times in a row — "
                "reduce concurrency or page size."
            )
        wait = _throttle_wait(body, attempt)
        log.warning("Shopify THROTTLED — waiting %.1fs (attempt %d/%d)",
                    wait, attempt + 1, max_retries)
        time.sleep(wait)

    if "errors" in body:
        raise RuntimeError(f"Shopify GraphQL errors: {body['errors']}")
    if "data" not in body:
        raise RuntimeError(f"Shopify returned no data: {str(body)[:300]}")
    return body["data"]


def rest_get(endpoint: str, params: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
    """GET a REST Admin API endpoint, e.g. rest_get("shop.json")."""
    resp = _request_with_retry(
        "GET",
        f"{_base_url()}/{endpoint.lstrip('/')}",
        params=params,
        headers=_headers(),
        timeout=60,
    )
    resp.raise_for_status()
    return resp.json()


def test_connection() -> Dict[str, Any]:
    """Connectivity check; returns basic shop info (name, domain, currency)."""
    shop = rest_get("shop.json")["shop"]
    log.info("Connected to Shopify shop '%s' (%s)", shop["name"], shop["domain"])
    return shop


_ORDER_FIELDS = """
    id
    name
    createdAt
    sourceName
    tags
    email
    displayFinancialStatus
    displayFulfillmentStatus
    totalPriceSet { shopMoney { amount currencyCode } }
    discountCodes
    customer { firstName lastName email }
    shippingAddress { name city country zip }
    lineItems(first: 25) {
        edges { node { title quantity sku
            discountedUnitPriceSet { shopMoney { amount currencyCode } } } }
    }
"""


def search_orders(query: str, first: int = 25) -> List[Dict[str, Any]]:
    """Search orders with Shopify's order search syntax; returns order nodes.

    Examples: "discount_code:lera15", "name:#SMYLE99680", or free text
    (free text also matches tags).
    """
    data = graphql(
        """
        query($q: String!, $first: Int!) {
            orders(first: $first, query: $q, sortKey: CREATED_AT, reverse: true) {
                edges { node { %s } }
            }
        }
        """ % _ORDER_FIELDS,
        {"q": query, "first": first},
    )
    return [edge["node"] for edge in data["orders"]["edges"]]


def find_order_by_tiktok_id(tiktok_order_id: str) -> Optional[Dict[str, Any]]:
    """Find the Shopify order for an 18-digit TikTok Shop order ID.

    TikTok orders sync into Shopify with a tag "TikTokOrderID:<id>" (the
    sourceIdentifier field is not used), so we search by that tag. Returns
    the order node, or None if it never synced or is outside the ~60-day
    window the token can see.
    """
    orders = search_orders(f"tag:'TikTokOrderID:{tiktok_order_id}'", first=5)
    if not orders:
        log.warning("No Shopify order found for TikTok order %s", tiktok_order_id)
        return None
    if len(orders) > 1:
        log.warning(
            "Multiple Shopify orders matched TikTok order %s: %s",
            tiktok_order_id, [o["name"] for o in orders],
        )
    return orders[0]


def find_orders_by_discount_code(code: str, first: int = 25) -> List[Dict[str, Any]]:
    """List orders that used a given discount code (e.g. influencer codes)."""
    return search_orders(f"discount_code:{code}", first=first)
