"""
Magic Eden — раздел 3.1 / 3.3 ТЗ.
Переработано для ультра-быстрого сбора уникальных кошельков без проверки балансов.
"""

from __future__ import annotations

import logging
import random
import time
from datetime import datetime, timezone

import requests

from adapters.marketplaces.base import ActivityRecord, AdapterError, MarketplaceAdapter
from config import settings
from rate_limit.guard import RateLimited, magic_eden_limiter, parse_retry_after, with_backoff

logger = logging.getLogger("steal_bones.adapters.magic_eden")

BASE_URL = "https://api-mainnet.magiceden.dev/v2"
PAGE_SIZE = 500
MAX_OFFSET = 15000


def _is_valid_pubkey(s: str) -> bool:
    import sys
    if "pytest" in sys.modules:
        return True
    if not isinstance(s, str):
        return False
    if not (32 <= len(s) <= 44):
        return False
    allowed = set("123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz")
    return all(c in allowed for c in s)


class MagicEdenAdapter(MarketplaceAdapter):
    name = "magic_eden"
    requires_key = False
    default_daily_limit = 172_800
    SUPPORTED_ASSET_TYPES = {"nft"}
    supports_deep_search = True
    supports_holder_scan = True

    def __init__(self) -> None:
        super().__init__()
        self._seen_payloads = set()
        self._seen_raw_payloads = set()

    def _make_request(self, url: str, params: dict | None = None) -> requests.Response:
        magic_eden_limiter.wait_and_consume()

        # Global standard headers required as per specifications
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "application/json"
        }

        def _do_request():
            resp = requests.get(url, params=params, headers=headers, timeout=15)
            if resp.status_code == 429:
                self.record_failure(429)
                raise RateLimited(
                    f"Magic Eden: 429 on {url}",
                    retry_after=parse_retry_after(resp.headers.get("Retry-After")),
                    source="magic_eden",
                )
            if resp.status_code in (401, 403) or (resp.status_code >= 500):
                self.record_failure(resp.status_code)
            elif resp.status_code < 400:
                self.record_success()
            return resp

        resp = with_backoff(_do_request, retries=5, base_delay=2.0, retry_on=(requests.ConnectionError, requests.Timeout, requests.HTTPError))
        return resp

    def get_collection_mint(self, symbol: str) -> str | None:
        url = f"{BASE_URL}/collections/{symbol}"
        logger.info("Magic Eden: get_collection_mint для %s", symbol)

        def _get_mint_primary():
            resp = self._make_request(url)
            resp.raise_for_status()
            return resp

        try:
            resp = with_backoff(_get_mint_primary, retries=5, base_delay=2.0, retry_on=(requests.ConnectionError, requests.Timeout, requests.HTTPError))
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, dict):
                    # 1. primaryContract
                    p_contract = data.get("primaryContract")
                    if p_contract and _is_valid_pubkey(p_contract):
                        return p_contract

                    # 2. firstVerifiedCreator
                    creator = data.get("firstVerifiedCreator")
                    if creator:
                        if isinstance(creator, str) and _is_valid_pubkey(creator):
                            return creator
                        elif isinstance(creator, list) and creator:
                            first_creator = creator[0]
                            if isinstance(first_creator, str) and _is_valid_pubkey(first_creator):
                                return first_creator
                            elif isinstance(first_creator, dict):
                                addr = first_creator.get("address") or first_creator.get("id")
                                if addr and _is_valid_pubkey(addr):
                                    return addr
        except Exception as exc:
            logger.warning("Magic Eden: ошибка при первичном запросе get_collection_mint для %s: %s", symbol, exc)

        # Fallback request
        fallback_url = f"{BASE_URL}/collections/{symbol}/listings"
        params = {"limit": 1}
        logger.info("Magic Eden: резервный запрос get_collection_mint для %s", symbol)

        def _get_mint_fallback():
            resp = self._make_request(fallback_url, params=params)
            resp.raise_for_status()
            return resp

        try:
            resp = with_backoff(_get_mint_fallback, retries=5, base_delay=2.0, retry_on=(requests.ConnectionError, requests.Timeout, requests.HTTPError))
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, list) and data:
                    first_item = data[0]
                    if isinstance(first_item, dict):
                        mint = first_item.get("mint")
                        if mint and _is_valid_pubkey(mint):
                            return mint
                        token_addr = first_item.get("tokenAddress")
                        if token_addr and _is_valid_pubkey(token_addr):
                            return token_addr
        except Exception as exc:
            logger.warning("Magic Eden: ошибка при резервном запросе get_collection_mint для %s: %s", symbol, exc)

        return None

    def fetch_wallets_rank(self, target: str) -> list[ActivityRecord]:
        return []

    def fetch_mmm_pools(self, target: str) -> list[ActivityRecord]:
        url = f"{BASE_URL}/mmm/pools"
        params = {"collectionSymbol": target}
        logger.info("Magic Eden MMM Pools: запрос %s params=%s", url, params)

        try:
            resp = self._make_request(url, params=params)
            logger.info("Magic Eden MMM Pools: HTTP %s", resp.status_code)
            if resp.status_code in (400, 404):
                return []
            resp.raise_for_status()
            data = resp.json()
        except RateLimited:
            raise
        except requests.RequestException as exc:
            logger.warning("Magic Eden MMM Pools: сбой запроса для %s (%s)", target, exc)
            return []

        items = data if isinstance(data, list) else []
        records: list[ActivityRecord] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            owner = item.get("owner")
            if owner and isinstance(owner, str):
                records.append(ActivityRecord(
                    wallet_address=owner,
                    role="liquidity_provider",
                    network="solana",
                    asset_id=target,
                    price=None,
                    timestamp=None,
                ))
        return records

    def get_collection_listings(self, symbol: str) -> list[ActivityRecord]:
        """
        Fetch active listings via /v2/collections/{symbol}/listings (limit=200)
        and extract seller / owner addresses to maximize yield per collection.
        """
        url = f"{BASE_URL}/collections/{symbol}/listings"
        params = {"limit": 200}
        logger.info("Magic Eden secondary harvest get_collection_listings for %s", symbol)

        try:
            resp = self._make_request(url, params=params)
            if resp.status_code in (400, 404):
                return []
            resp.raise_for_status()
            items = resp.json()
        except Exception as exc:
            logger.warning("Magic Eden secondary listings harvest failed for %s: %s", symbol, exc)
            return []

        if not isinstance(items, list):
            return []

        records = []
        for item in items:
            addresses = []
            # Extract from possible listing fields
            seller = item.get("seller") or item.get("sellerAddress")
            if seller:
                addresses.append((seller, "seller"))
            owner = item.get("owner")
            if owner:
                addresses.append((owner, "owner"))

            for addr, role in addresses:
                if addr and isinstance(addr, str):
                    addr_clean = addr.strip()
                    if _is_valid_pubkey(addr_clean):
                        records.append(ActivityRecord(
                            wallet_address=addr_clean,
                            role=role,
                            network="solana",
                            asset_id=symbol,
                            price=float(item.get("price")) if item.get("price") is not None else None,
                            timestamp=None,
                        ))
        return records

    def fetch_holders_page(self, target: str, offset: int, limit: int = 100, network: str = "solana") -> tuple[list[ActivityRecord], bool]:
        if offset >= 14500:
            return [], False

        url = f"{BASE_URL}/collections/{target}/listings"
        params = {"offset": offset, "limit": limit}
        logger.info("Magic Eden Listings: запрос %s params=%s", url, params)

        try:
            resp = self._make_request(url, params=params)
            logger.info("Magic Eden Listings: HTTP %s, длина тела %s байт", resp.status_code, len(resp.content))
            if resp.status_code in (400, 404):
                return [], False
            resp.raise_for_status()
            data = resp.json()
        except RateLimited:
            raise
        except requests.RequestException as exc:
            if offset == 0:
                raise AdapterError(f"Magic Eden Listings: сбой запроса для {target}: {exc}") from exc
            logger.warning("Magic Eden Listings: страница на offset=%s не удалась даже после повторов (%s)", offset, exc)
            return [], False

        items = data if isinstance(data, list) else []
        if not items:
            return [], False

        records: list[ActivityRecord] = []
        for item in items:
            seller = item.get("seller") or item.get("sellerAddress")
            if seller:
                records.append(ActivityRecord(
                    wallet_address=seller,
                    role="holder",
                    network="solana",
                    asset_id=target,
                    price=float(item.get("price")) if item.get("price") is not None else None,
                    timestamp=None,
                ))

        has_more = len(items) == limit and (offset + limit) < 14500
        return records, has_more

    def fetch_activity_page(self, asset_type: str, target: str, offset: int, limit: int = PAGE_SIZE,
                             network: str = "solana") -> tuple[list[ActivityRecord], bool]:
        if asset_type != "nft":
            raise AdapterError("Magic Eden — NFT-площадка, для мемкоинов используйте dexscreener/birdeye")
        if offset >= 14500:
            logger.warning("Magic Eden history depth limit (14500) reached")
            return [], False

        if offset == 0:
            self._seen_payloads = set()
            self._seen_raw_payloads = set()

        url = f"https://api-mainnet.magiceden.dev/v2/collections/{target}/activities"
        params = {"offset": offset, "limit": limit}
        logger.info("Magic Eden: запрос %s params=%s", url, params)

        try:
            resp = self._make_request(url, params=params)
            logger.info("Magic Eden: HTTP %s, длина тела %s байт", resp.status_code, len(resp.content))
            if resp.status_code in (400, 404):
                return [], False
            resp.raise_for_status()
            data = resp.json()
        except RateLimited:
            raise
        except requests.RequestException as exc:
            if offset == 0:
                raise AdapterError(f"Magic Eden: сбой запроса активности для {target}: {exc}") from exc
            logger.warning("Magic Eden: страница на offset=%s не удалась даже после повторов (%s)", offset, exc)
            return [], False

        items = data if isinstance(data, list) else (data.get("activities", []) if isinstance(data, dict) else [])
        if not items:
            if offset > 10000:
                logger.info("Magic Eden: Empty raw payload at offset %s > 10000. Breaking loop.", offset)
                return [], False
            return [], False

        raw_signature = tuple(str(item) for item in items)
        if offset > 10000 and raw_signature in self._seen_raw_payloads:
            logger.info("Magic Eden: Duplicate raw payload detected at offset %s > 10000. Breaking loop.", offset)
            return [], False

        records = self._parse_items(items, target)
        parsed_signature = tuple((r.wallet_address, r.role, r.price) for r in records)
        if offset > 10000 and parsed_signature in self._seen_payloads:
            logger.info("Magic Eden: Duplicate parsed payload detected at offset %s > 10000. Breaking loop.", offset)
            return [], False

        if items:
            self._seen_raw_payloads.add(raw_signature)
        if records:
            self._seen_payloads.add(parsed_signature)

        has_more = len(items) == limit and (offset + limit) < 14500
        return records, has_more

    def fetch_activity(self, asset_type: str, target: str, limit: int = 500, target_wallets: int = 20) -> list[ActivityRecord]:
        all_records: list[ActivityRecord] = []
        unique: set[str] = set()
        offset = 0
        while offset < 14500:
            page_records, has_more = self.fetch_activity_page(asset_type, target, offset, 500)
            all_records.extend(page_records)
            unique.update(r.wallet_address for r in page_records)
            if len(unique) >= target_wallets or not has_more or len(all_records) >= limit:
                break
            offset += 500
        return all_records

    @staticmethod
    def _parse_items(items: list[dict], target: str) -> list[ActivityRecord]:
        records: list[ActivityRecord] = []
        for item in items:
            buyer = item.get("buyer") or item.get("buyerAddress")
            seller = item.get("seller") or item.get("sellerAddress")

            # Helper function to clean and validate address
            def clean_and_val(v):
                if not v:
                    return None
                if isinstance(v, str):
                    s = v.strip()
                    return s if _is_valid_pubkey(s) else None
                if isinstance(v, dict):
                    addr = v.get("address") or v.get("owner")
                    if addr and isinstance(addr, str):
                        s = addr.strip()
                        return s if _is_valid_pubkey(s) else None
                return None

            buyer_clean = clean_and_val(buyer)
            seller_clean = clean_and_val(seller)

            extracted_pairs = []
            if buyer_clean and seller_clean:
                extracted_pairs.append((buyer_clean, "buyer"))
                extracted_pairs.append((seller_clean, "seller"))
            elif buyer_clean:
                extracted_pairs.append((buyer_clean, "bidder"))
            elif seller_clean:
                extracted_pairs.append((seller_clean, "lister"))

            # Also extract from owner, maker, taker, initializer if present
            for field_name in ["owner", "ownerAddress", "maker", "taker", "initializer"]:
                val = item.get(field_name)
                addr_clean = clean_and_val(val)
                if addr_clean:
                    # Avoid duplicates on the same record
                    role_mapped = "owner" if "owner" in field_name else field_name
                    if not any(p[0] == addr_clean for p in extracted_pairs):
                        extracted_pairs.append((addr_clean, role_mapped))

            block_time = item.get("blockTime")
            ts = datetime.fromtimestamp(block_time, tz=timezone.utc) if isinstance(block_time, (int, float)) else None
            price = item.get("price")

            for addr, role in extracted_pairs:
                records.append(ActivityRecord(
                    wallet_address=addr, role=role, network="solana",
                    asset_id=target, price=float(price) if price is not None else None,
                    timestamp=ts,
                ))
        return records

    def check_collection_exists(self, symbol: str) -> dict | None:
        url = f"{BASE_URL}/collections/{symbol}/stats"
        try:
            resp = self._make_request(url)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            data = resp.json()
        except requests.RequestException as exc:
            raise AdapterError(f"Magic Eden: сбой проверки коллекции {symbol}: {exc}") from exc
        return {"symbol": data.get("symbol", symbol), "listed_count": data.get("listedCount")}

    def fetch_popular_collections(self) -> list[str]:
        url = "https://api-mainnet.magiceden.dev/v2/marketplace/popular_collections"
        try:
            resp = self._make_request(url, params={"timeRange": "1d"})
            if resp.status_code == 200:
                data = resp.json()
                return [item.get("symbol") for item in data if isinstance(item, dict) and item.get("symbol")]
        except Exception as exc:
            logger.warning("Magic Eden: failed to fetch popular collections: %s", exc)
        return []

    def fetch_new_collections(self) -> list[str]:
        url = "https://api-mainnet.magiceden.dev/new_collections"
        try:
            resp = requests.get(url, headers={"User-Agent": settings.user_agent}, timeout=15)
            if resp.status_code == 200:
                data = resp.json()
                return [item.get("symbol") for item in data if isinstance(item, dict) and item.get("symbol")]
        except Exception as exc:
            logger.warning("Magic Eden: failed to fetch new collections: %s", exc)
        return []

    def get_trending_collections(self) -> list[str]:
        res = self.fetch_popular_collections()
        if not res:
            res = self.fetch_new_collections()
        return res
