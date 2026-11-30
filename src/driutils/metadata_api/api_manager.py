"""Module to handle calls to the metadata API."""

import logging
from typing import Any

import requests
from httpx import HTTPError
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

PAGE_SIZE = 500

_RETRYABLE_EXCEPTIONS = (HTTPError, requests.exceptions.RequestException)


class MetadataAPIManager:
    """Manage requests to the metadata API."""

    def __init__(self, host: str, session: requests.Session | None = None) -> None:
        """
        Initialise the API Manager.

        Args:
            host: Host URL for the metadata API.
            session: Optional instance of a requests session object. If none, a default one will be created.
        """
        self.host = host
        self.session = session or requests.Session()

    @retry(
        retry=retry_if_exception_type(_RETRYABLE_EXCEPTIONS),
        wait=wait_exponential(multiplier=1, min=4, max=10),
        stop=stop_after_attempt(4),
        reraise=True,
    )
    def make_api_call(self, url: str, params: list[tuple[str, str]] | dict[str, str] | None = None) -> dict[str, Any]:
        """Make a call to the metadata API.

        Args:
            url: The request URL.
            params: The request parameters. Defaults to None.

        Returns:
            The JSON response from the API.

        Raises:
            HTTPError: If the API request fails or returns an error.
        """
        try:
            response = self.session.get(url=url, params=params, timeout=30)
            response.raise_for_status()
            logger.debug(f"Accessed: {response.url}")
            return response.json()
        except HTTPError as e:
            logger.error(f"Failed to fetch data: {e}")
            raise
        except ValueError:
            logger.error(f"Invalid JSON response from: {url}")
            raise

    def make_paginated_api_call(
        self,
        url: str,
        params: tuple[tuple[str, str], ...] | dict[str, str] | None = None,
        page_size: int = PAGE_SIZE,
    ) -> dict[str, Any]:
        """Make a paginated call to the metadata API.

        Every request is sent with `_limit=page_size` and a stable sort order (`_sort=@id`, unless the caller supplies
        their own `_sort`). Without an explicit sort the API applies a plain LIMIT/OFFSET to an unordered query, and the
        production API has been seen to return identical requests in different orders. Pages from different requests
        then overlap, duplicating some items and silently dropping others.

        Pagination continues while the response 'meta' contains a 'limit' and the page is full. The offset is advanced
        by the number of items actually returned.

        Args:
            url: URL to request data from
            params: Any supporting parameters to accompany the URL in the request. Defaults to None.
            page_size: The number of items to request at once when making a paginated API call. Defaults to PAGE_SIZE.

        Returns:
            The JSON response from the API. This will be the combined response if pagination is required.
        """
        params = params if isinstance(params, dict) else list(params or [])
        if not self._has_param(params, "_sort"):
            params = self._update_params(params, "_sort", "@id")
        params = self._update_params(params, "_limit", page_size)

        first_page = self.make_api_call(url=url, params=params)
        meta = first_page.get("meta", {})
        page_items = first_page.get("items", [])
        if not self._is_full_page(first_page):
            return first_page

        items = list(page_items)
        while True:
            params = self._update_params(params, "_offset", len(items))
            next_page = self.make_api_call(url=url, params=params)
            page_items = next_page.get("items", [])
            items.extend(page_items)
            if not page_items or not self._is_full_page(next_page):
                break

        return {"meta": meta, "items": items}

    @staticmethod
    def _is_full_page(response: dict[str, Any]) -> bool:
        """Whether a response is a full page of a paginated endpoint, so more items may follow."""
        limit = response.get("meta", {}).get("limit")
        return bool(limit) and len(response.get("items", [])) >= limit

    @staticmethod
    def _has_param(params: dict | list[tuple], param_key: str) -> bool:
        """Check whether a query parameter is present, handling both dict and list-of-tuples formats."""
        if isinstance(params, dict):
            return param_key in params
        return any(k == param_key for (k, _) in params)

    @staticmethod
    def _update_params(params: dict | list[tuple], param_key: str, param_value: str | int) -> dict | list[tuple]:
        """Return a copy of the query parameters with one key set, handling both dict and list-of-tuples formats."""
        if isinstance(params, dict):
            # rebuild dict with copies, so the caller's params are never mutated
            params = {**params, param_key: param_value}
        else:
            params = [(k, v) for (k, v) in params if k != param_key]
            params.append((param_key, param_value))
        return params
