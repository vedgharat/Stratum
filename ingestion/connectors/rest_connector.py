"""REST API ingestion connector with pagination, retry, and incremental watermark support."""

from __future__ import annotations

from typing import Any, Iterable

import requests

from ingestion.connectors.base import BaseConnector, IngestionMode, execute_with_retry


class RestApiConnector(BaseConnector):
    source_type = "rest"

    def extract_batches(
        self,
        checkpoint: str | None = None,
        run_id: str | None = None,
    ) -> Iterable[list[dict[str, Any]]]:
        url = self.config.options["url"]
        params = dict(self.config.options.get("params", {}))
        headers = dict(self.config.options.get("headers", {}))
        records_path = self.config.options.get("records_path")
        timeout = float(self.config.options.get("timeout_seconds", 30.0))
        pagination_param = self.config.options.get("pagination_param")
        max_pages = int(self.config.options.get("max_pages", 1))

        if self.config.mode == IngestionMode.INCREMENTAL and checkpoint and self.config.options.get("since_param"):
            params[self.config.options["since_param"]] = checkpoint

        with requests.Session() as session:
            for page in range(1, max_pages + 1):
                req_params = dict(params)
                if pagination_param:
                    req_params[pagination_param] = page

                def fetch_page() -> Any:
                    with session.get(url, params=req_params, headers=headers, timeout=timeout) as response:
                        if response.status_code >= 400:
                            raise requests.HTTPError(f"HTTP {response.status_code} for page {page}")
                        return response.json()

                payload = execute_with_retry(fetch_page, self.config.retry_policy, "rest_get", run_id)
                rows = self._extract_rows(payload, records_path)
                if not rows:
                    return

                yield from self.batch_records(self.filter_watermark(rows, checkpoint))

                if not pagination_param:
                    return

    @staticmethod
    def _extract_rows(payload: Any, records_path: str | None) -> list[dict[str, Any]]:
        data = payload
        if records_path:
            for key in records_path.split("."):
                if isinstance(data, dict):
                    data = data.get(key)
                else:
                    data = None
                    break
        if isinstance(data, list):
            return [r if isinstance(r, dict) else {"value": r} for r in data]
        if isinstance(data, dict):
            # Support Open-Meteo columnar hourly format: {"time": [...], "temperature_2m": [...]}
            list_keys = [k for k, v in data.items() if isinstance(v, list)]
            if list_keys and all(len(data[k]) == len(data[list_keys[0]]) for k in list_keys):
                n = len(data[list_keys[0]])
                return [{k: data[k][idx] for k in list_keys} for idx in range(n)]
            return [data]
        return []
