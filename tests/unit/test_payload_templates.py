"""Unit tests for payload template ($ref:) resolution."""

from __future__ import annotations

from typing import Any, Optional

import pytest

from conductor.core.templates import PayloadResolver, payload_has_refs
from conductor.exceptions import TaskError


async def _fetcher(
    results: dict[str, Optional[dict[str, Any]]],
    workflow_id: str,
    node_name: str,
) -> Optional[dict[str, Any]]:
    return results.get(node_name)


def _make_resolver(
    results: dict[str, Optional[dict[str, Any]]],
) -> PayloadResolver:
    async def fetch(wf: str, node: str) -> Optional[dict[str, Any]]:
        return results.get(node)

    return PayloadResolver(fetch, "wf-1")


class TestPayloadHasRefs:
    def test_detects_ref(self) -> None:
        assert payload_has_refs({"a": "$ref:node1.field"}) is True

    def test_no_ref(self) -> None:
        assert payload_has_refs({"a": "plain", "b": 1}) is False

    def test_nested_ref(self) -> None:
        assert payload_has_refs({"x": [{"y": "$ref:n.p"}]}) is True

    def test_non_string_values_ignored(self) -> None:
        assert payload_has_refs({"a": 1, "b": None}) is False


class TestPayloadResolver:
    @pytest.mark.asyncio
    async def test_simple_ref(self) -> None:
        resolver = _make_resolver({"n1": {"result": {"value": 42}}})
        out = await resolver.resolve({"v": "$ref:n1.value"})
        assert out == {"v": 42}

    @pytest.mark.asyncio
    async def test_dotted_path(self) -> None:
        resolver = _make_resolver({"n1": {"result": {"a": {"b": "x"}}}})
        out = await resolver.resolve({"v": "$ref:n1.a.b"})
        assert out == {"v": "x"}

    @pytest.mark.asyncio
    async def test_list_index(self) -> None:
        resolver = _make_resolver({"n1": {"result": {"items": [10, 20]}}})
        out = await resolver.resolve({"v": "$ref:n1.items.1"})
        assert out == {"v": 20}

    @pytest.mark.asyncio
    async def test_nested_dict_and_list(self) -> None:
        resolver = _make_resolver({"n1": {"result": {"k": [1, 2]}}})
        out = await resolver.resolve({"a": [{"b": "$ref:n1.k.0"}], "c": "plain"})
        assert out == {"a": [{"b": 1}], "c": "plain"}

    @pytest.mark.asyncio
    async def test_missing_node(self) -> None:
        resolver = _make_resolver({})
        with pytest.raises(TaskError, match="no task row"):
            await resolver.resolve({"v": "$ref:ghost.x"})

    @pytest.mark.asyncio
    async def test_missing_result(self) -> None:
        resolver = _make_resolver({"n1": {"result": None}})
        with pytest.raises(TaskError, match="not available"):
            await resolver.resolve({"v": "$ref:n1.x"})

    @pytest.mark.asyncio
    async def test_missing_path(self) -> None:
        resolver = _make_resolver({"n1": {"result": {"a": 1}}})
        with pytest.raises(TaskError, match="not found"):
            await resolver.resolve({"v": "$ref:n1.b"})

    @pytest.mark.asyncio
    async def test_cache_single_fetch(self) -> None:
        calls: list[str] = []

        async def fetch(wf: str, node: str) -> Optional[dict[str, Any]]:
            calls.append(node)
            return {"result": {"v": 1}}

        resolver = PayloadResolver(fetch, "wf")
        await resolver.resolve({"a": "$ref:n.v", "b": "$ref:n.v"})
        assert calls == ["n"]

    @pytest.mark.asyncio
    async def test_non_string_passthrough(self) -> None:
        resolver = _make_resolver({})
        out = await resolver.resolve({"a": 1, "b": None, "c": True})
        assert out == {"a": 1, "b": None, "c": True}
