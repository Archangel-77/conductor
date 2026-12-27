"""
Payload template resolution for workflow nodes.

Workflow node payloads may embed ``$ref:<node>.<dotted.path>`` placeholder
strings.  At execution time the worker substitutes each placeholder with the
value found in the referenced upstream node's stored result, so a downstream
node can consume an upstream node's output without the submitter knowing it.

The resolver is payload-level: it walks dicts and lists recursively and
replaces every string that matches the placeholder pattern.  Values that are
not strings pass through untouched.
"""

from __future__ import annotations

import re
from typing import Any, Awaitable, Callable, Iterator, Optional

from conductor.exceptions import TaskError

_REF_PATTERN = re.compile(r"^\$ref:([A-Za-z0-9_\-]+)\.(.+)$")
"""Matches ``$ref:<node_name>.<dotted.path>`` placeholder strings."""


class PayloadResolver:
    """Resolves ``$ref:`` placeholders in a workflow node payload.

    Upstream node results are fetched lazily through ``result_fetcher`` and
    cached per node name for the lifetime of one resolver instance (one
    execution), so a payload referencing the same node twice triggers one
    database read.

    Args:
        result_fetcher: Async callable returning the stored result dict for
            ``(workflow_id, node_name)``, or ``None`` when the node has no
            task row.
        workflow_id: The workflow the executing task belongs to.
    """

    def __init__(
        self,
        result_fetcher: Callable[[str, str], Awaitable[Optional[dict[str, Any]]]],
        workflow_id: str,
    ) -> None:
        self._result_fetcher = result_fetcher
        self._workflow_id = workflow_id
        self._cache: dict[str, Optional[dict[str, Any]]] = {}

    async def resolve(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Return a copy of ``payload`` with every ``$ref:`` substituted.

        Args:
            payload: The raw node payload.

        Returns:
            A new payload with placeholders replaced by upstream values.

        Raises:
            TaskError: When a referenced node has no task row, its result is
                missing, or the dotted path does not exist in the result.
        """
        resolved = await self._resolve_value(payload)
        assert isinstance(resolved, dict)
        return resolved

    async def _resolve_value(self, value: Any) -> Any:
        if isinstance(value, str):
            match = _REF_PATTERN.match(value)
            if match is None:
                return value
            node_name, path = match.group(1), match.group(2)
            result = await self._fetch_result(node_name)
            return self._lookup(result, node_name, path)
        if isinstance(value, dict):
            return {k: await self._resolve_value(v) for k, v in value.items()}
        if isinstance(value, list):
            return [await self._resolve_value(v) for v in value]
        return value

    async def _fetch_result(self, node_name: str) -> Optional[dict[str, Any]]:
        if node_name not in self._cache:
            self._cache[node_name] = await self._result_fetcher(self._workflow_id, node_name)
        return self._cache[node_name]

    @staticmethod
    def _lookup(
        result: Optional[dict[str, Any]],
        node_name: str,
        path: str,
    ) -> Any:
        if result is None:
            raise TaskError(
                f"payload template references node '{node_name}' which has no "
                f"task row in workflow"
            )
        if "result" not in result or result["result"] is None:
            raise TaskError(
                f"payload template references node '{node_name}' whose result " f"is not available"
            )
        current: Any = result["result"]
        for part in path.split("."):
            if isinstance(current, dict) and part in current:
                current = current[part]
            elif isinstance(current, list) and part.isdigit() and int(part) < len(current):
                current = current[int(part)]
            else:
                raise TaskError(
                    f"payload template path '{path}' not found in result of " f"node '{node_name}'"
                )
        return current


def payload_has_refs(payload: dict[str, Any]) -> bool:
    """Return ``True`` when any string in ``payload`` is a ``$ref:`` placeholder.

    Args:
        payload: The raw node payload.
    """
    for value in _iter_strings(payload):
        if _REF_PATTERN.match(value) is not None:
            return True
    return False


def _iter_strings(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for v in value.values():
            yield from _iter_strings(v)
    elif isinstance(value, list):
        for v in value:
            yield from _iter_strings(v)
