"""Search service with full eumdac filter support and >10k result handling."""

from __future__ import annotations

import itertools
import logging
import time
from dataclasses import dataclass

import eumdac
import requests.exceptions

from eumdac_fetch.env import ENV
from eumdac_fetch.models import SearchFilters

logger = logging.getLogger("eumdac_fetch")

# Transient exceptions worth retrying during search API calls
SEARCH_RETRYABLE = (
    ConnectionError,
    TimeoutError,
    OSError,
    requests.exceptions.RequestException,
)

DEFAULT_SEARCH_RETRIES = 3
DEFAULT_SEARCH_BACKOFF = 2.0


@dataclass
class CollectionInfo:
    """Information about a collection."""

    collection_id: str
    title: str
    abstract: str
    search_options: dict


@dataclass
class CollectionSummary:
    """Summary of a collection for listing."""

    collection_id: str
    title: str


@dataclass
class SearchResult:
    """Result of a product search."""

    total: int
    products: list
    filters_used: dict


def _retry(func, retries: int = DEFAULT_SEARCH_RETRIES, backoff: float = DEFAULT_SEARCH_BACKOFF):
    """Call *func* with retry on transient errors.

    Args:
        func: A zero-argument callable.
        retries: Maximum number of retries (total attempts = retries + 1).
        backoff: Base backoff in seconds (doubles each retry).

    Returns:
        The return value of *func*.
    """
    last_error = None
    for attempt in range(retries + 1):
        try:
            return func()
        except SEARCH_RETRYABLE as e:
            last_error = e
            if attempt < retries:
                wait = backoff * (2**attempt)
                logger.warning(
                    "Search API error (attempt %d/%d): %s. Retrying in %.1fs",
                    attempt + 1,
                    retries + 1,
                    e,
                    wait,
                )
                time.sleep(wait)
    raise last_error  # type: ignore[misc]


class SearchService:
    """Handles product searching with full filter support."""

    def __init__(self, token: eumdac.AccessToken):
        self.datastore = eumdac.DataStore(token)

    # noinspection PyUnresolvedReferences
    def get_collection(self, collection_id: str) -> eumdac.Collection:
        # noinspection SpellCheckingInspection
        """Get a collection by ID.

        Args:
            collection_id: The collection identifier (e.g. "EO:EUM:DAT:MSG:HRSEVIRI").

        Returns:
            The eumdac Collection object.
        """
        return self.datastore.get_collection(collection_id)

    def get_collection_info(self, collection_id: str) -> CollectionInfo:
        """Get detailed information about a collection.

        Args:
            collection_id: The collection identifier.

        Returns:
            CollectionInfo with title, abstract, and available search options.
        """
        collection = self.get_collection(collection_id)
        search_options = {}
        # noinspection PyBroadException
        try:
            search_options = collection.search_options
        except Exception:
            logger.warning("Could not retrieve search options for %s", collection_id)

        return CollectionInfo(
            collection_id=str(collection),
            title=collection.title,
            abstract=collection.abstract,
            search_options=search_options,
        )

    def list_collections(self) -> list[CollectionSummary]:
        """List all available collections.

        Returns:
            List of CollectionSummary objects with ID and title for each collection.
        """
        collections = []
        for collection in self.datastore.collections:
            collections.append(
                CollectionSummary(
                    collection_id=str(collection),
                    title=collection.title,
                )
            )
        return collections

    def count(self, collection_id: str, filters: SearchFilters) -> int:
        """Get total result count without fetching products (single API call with c=0).

        Args:
            collection_id: The collection identifier.
            filters: Search filter parameters.

        Returns:
            Total number of matching products.
        """
        collection = self.get_collection(collection_id)
        kwargs = filters.to_search_kwargs()

        def _do_count():
            results = collection.search(**kwargs)
            return results.total_results

        return _retry(_do_count)

    def search(self, collection_id: str, filters: SearchFilters, limit: int | None = None) -> SearchResult:
        """Search for products matching filters.

        Args:
            collection_id: The collection identifier.
            filters: Search filter parameters.
            limit: Maximum number of products to return. None for all.

        Returns:
            SearchResult with total count and product list.
        """
        collection = self.get_collection(collection_id)
        kwargs = filters.to_search_kwargs()

        def _do_search():
            results = collection.search(**kwargs)
            _total = results.total_results
            _prods = list(itertools.islice(results, limit)) if limit is not None else list(results)
            return _total, _prods

        total, products = _retry(_do_search)

        logger.info("Search returned %d/%d products for %s", len(products), total, collection_id)

        return SearchResult(
            total=total,
            products=products,
            filters_used=kwargs,
        )

    def get_product(self, collection_id: str, product_id: str):
        """Reconstruct a single Product object from stored IDs without searching.

        Uses ``DataStore.get_product`` which constructs the object with no API
        calls — all attributes remain lazy until first accessed.

        Args:
            collection_id: The collection identifier (e.g. ``"EO:EUM:DAT:0665"``).
            product_id: The product identifier as stored in the state DB.

        Returns:
            A fully functional ``eumdac.Product`` instance.
        """
        return self.datastore.get_product(collection_id, product_id)

    async def iter_products(
        self,
        collection_id: str,
        filters: SearchFilters,
        limit: int | None = None,
        max_parallel_queries: int | None = None,
    ) -> list:
        """Iterate matching products, handling >10k results via parallel date bisection.

        When total_results exceeds 10,000 (the eumdac API limit per query),
        the date range is recursively bisected into smaller windows.

        Args:
            collection_id: The collection identifier.
            filters: Search filter parameters.
            limit: Maximum number of products to return. None for all.
            max_parallel_queries: Maximum number of concurrent search/count API calls.
                Defaults to ENV.max_parallel_search.

        Returns:
            List of matching products.
        """
        import asyncio

        if max_parallel_queries is None:
            max_parallel_queries = ENV.max_parallel_search

        semaphore = asyncio.Semaphore(max_parallel_queries)

        async with semaphore:
            total = await asyncio.to_thread(self.count, collection_id, filters)

        if total <= 10000:
            async with semaphore:
                result = await asyncio.to_thread(self.search, collection_id, filters, limit=limit)
                return result.products

        logger.info("Total results (%d) exceeds 10k, using parallel date bisection", total)
        products = await self._bisect_search_async(collection_id, filters, semaphore)

        if limit is not None:
            return products[:limit]
        return products

    async def _bisect_search_async(
        self,
        collection_id: str,
        filters: SearchFilters,
        semaphore: asyncio.Semaphore,
    ) -> list:
        """Recursively bisect date range to handle >10k results in parallel."""
        import asyncio

        if filters.dtstart is None or filters.dtend is None:
            # noinspection SpellCheckingInspection
            raise ValueError("Date range (dtstart, dtend) is required for >10k result handling")

        midpoint = filters.dtstart + (filters.dtend - filters.dtstart) / 2

        # Define the two halves
        # noinspection SpellCheckingInspection
        first_filters = SearchFilters(**{**filters.__dict__, "dtend": midpoint})
        # noinspection SpellCheckingInspection
        second_filters = SearchFilters(**{**filters.__dict__, "dtstart": midpoint})

        # Process both halves in parallel
        async def _process_half(half_filters: SearchFilters) -> list:
            async with semaphore:
                count = await asyncio.to_thread(self.count, collection_id, half_filters)

            if count <= 10000:
                if count == 0:
                    return []
                async with semaphore:
                    result = await asyncio.to_thread(self.search, collection_id, half_filters)
                    return result.products
            else:
                # Recurse if still > 10k
                return await self._bisect_search_async(collection_id, half_filters, semaphore)

        # Launch both tasks
        results = await asyncio.gather(_process_half(first_filters), _process_half(second_filters))

        # Flatten results
        return results[0] + results[1]
