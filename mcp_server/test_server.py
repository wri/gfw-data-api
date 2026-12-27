"""Offline tests: the GFW Data API is replaced by a mock transport."""

import httpx2
import pytest
import server
from fastmcp.exceptions import ToolError
from fastmcp.utilities.tests import asgi_server

KEY = {"x-api-key": "test-key"}
QUERY = {"dataset": "abc", "version": "v1", "sql": "SELECT 1 FROM data"}


def make_spec():
    """A spec with every allowlisted route, plus write routes to be ignored."""
    paths = {}
    for method, path in server.ROUTES:
        operation = {
            "operationId": f"{method}_{path}",
            "responses": {"200": {"description": "ok"}},
            "parameters": [
                {"name": n, "in": "path", "required": True, "schema": {"type": "string"}}
                for n in ("dataset", "version", "job_id", "geostore_id")
                if "{" + n + "}" in path
            ],
        }
        if "/query/" in path:
            operation["security"] = [
                {"OAuth2PasswordBearer": []},
                {"APIKeyOriginHeader": []},
            ]
            operation["parameters"].append(
                {"name": "sql", "in": "query", "schema": {"type": "string"}}
            )
        if path.endswith("/assets"):
            operation["parameters"].append(
                {"name": "page[size]", "in": "query", "schema": {"type": "integer"}}
            )
        if "geostore" in path:
            operation["parameters"].append(
                {"name": "x-api-key", "in": "header", "schema": {"type": "string"}}
            )
        paths.setdefault(path, {})[method] = operation

    unlisted = {"operationId": "w", "responses": {"200": {"description": "ok"}}}
    paths["/dataset/{dataset}"]["delete"] = unlisted
    paths["/asset/{asset_id}/metadata"] = {"post": unlisted}

    # As in the live spec: a response schema that is not valid OpenAPI 3.1.
    ref = {"schema": {"$ref": "#/components/schemas/Bad"}}
    paths["/dataset/{dataset}"]["get"]["responses"]["200"]["content"] = {
        "application/json": ref
    }
    bad = {"type": "array", "items": [{"type": "string"}]}
    return {
        "openapi": "3.1.0",
        "info": {"title": "t", "version": "1"},
        "paths": paths,
        "components": {"schemas": {"Bad": bad}},
    }


async def call(handler, tool, args, headers=None):
    mcp = server.build_server(make_spec(), httpx2.MockTransport(handler))
    async with asgi_server(mcp) as running:
        async with running.client(headers=headers or {}) as client:
            return await client.call_tool(tool, args)


async def test_only_allowlisted_tools():
    tools = {t.name: t for t in await server.build_server(make_spec()).list_tools()}
    expected = {route.tool for route in server.ROUTES.values()} | {"search_datasets"}
    assert set(tools) == expected
    assert len(server.INSTRUCTIONS) <= 2048
    for tool in tools.values():
        # Claude Code cuts off tool descriptions and instructions at 2 KB.
        assert len(tool.description or "") <= 2048, tool.name
        names = tool.parameters.get("properties", {})
        assert "x-api-key" not in names
        assert all(server.LEGAL_PARAMETER.match(name) for name in names)


@pytest.mark.parametrize("change", ["bearer_only", "missing"])
def test_incompatible_spec_fails_at_startup(change):
    spec = make_spec()
    if change == "missing":
        del spec["paths"]["/job/{job_id}"]
    else:
        spec["paths"]["/job/{job_id}"]["get"]["security"] = [
            {"OAuth2PasswordBearer": []}
        ]
    with pytest.raises(RuntimeError, match="/job/"):
        server.build_server(spec)


async def test_key_and_referer_forwarded_across_redirect():
    seen = []

    def handler(request):
        seen.append(request)
        if "/latest/" in request.url.path:
            location = str(request.url.copy_with(scheme=None, host=None)).replace(
                "latest", "v1"
            )
            return httpx2.Response(307, headers={"location": location})
        return httpx2.Response(200, json={"data": [{"x": None}]})

    headers = {**KEY, "referer": "https://example.org", "x-other": "private"}
    result = await call(handler, "query_json", {**QUERY, "version": "latest"}, headers)

    assert len(seen) == 2
    for request in seen:
        assert request.headers["x-api-key"] == "test-key"
        assert request.headers["referer"] == "https://example.org"
        assert "x-other" not in request.headers
    # Nulls are data in query results.
    assert result.structured_content == {"data": [{"x": None}]}


async def test_redirect_to_another_host_is_refused():
    hosts = []

    def handler(request):
        hosts.append(request.url.host)
        return httpx2.Response(307, headers={"location": "https://evil.example/"})

    with pytest.raises(ToolError):
        await call(handler, "query_json", QUERY, KEY)
    assert "evil.example" not in hosts


@pytest.mark.parametrize("headers", [{}, {"x-api-key": ""}])
async def test_query_without_key_is_explained(headers):
    def handler(request):
        raise AssertionError("the API should not be called")

    with pytest.raises(ToolError, match="API_KEY environment variable"):
        await call(handler, "query_json", QUERY, headers)


async def test_metadata_without_key_drops_nulls():
    def handler(request):
        return httpx2.Response(200, json={"data": [{"name": "iso", "unit": None}]})

    result = await call(handler, "get_fields", {"dataset": "abc", "version": "v1"})
    assert result.structured_content == {"data": [{"name": "iso"}]}


async def test_oversized_result_is_refused(monkeypatch):
    monkeypatch.setattr(server, "MAX_RESULT_CHARS", 50)

    def handler(request):
        return httpx2.Response(200, json={"data": ["x" * 100]})

    with pytest.raises(ToolError, match="Narrow the request"):
        await call(handler, "query_json", QUERY, KEY)


async def test_search_datasets():
    def handler(request):
        meta = {"title": "Fires", "overview": "forest"}
        return httpx2.Response(
            200,
            json={
                "data": [
                    {"dataset": "a_fires", "metadata": meta, "versions": ["v1"]},
                    {"dataset": "forest_loss", "metadata": {}, "versions": []},
                ]
            },
        )

    result = await call(handler, "search_datasets", {"keywords": "forest", "limit": 1})
    data = result.structured_content
    assert data["total_matches"] == 2
    assert [d["dataset"] for d in data["datasets"]] == ["forest_loss"]


def test_versions_sort_by_date_or_number():
    dates = ["v202204.1", "v20260424", "v202204.2", "v202104", "v20221104"]
    assert sorted(dates, key=server.version_key, reverse=True) == [
        "v20260424",
        "v20221104",
        "v202204.2",
        "v202204.1",
        "v202104",
    ]
    assert max(["v1.9", "v1.13", "v1.9.1"], key=server.version_key) == "v1.13"
