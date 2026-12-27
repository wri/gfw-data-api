"""Read-only MCP server for the GFW Data API.

Tools are generated from the API's live OpenAPI spec, restricted to the
explicit allowlist in ROUTES. The caller's API key arrives as an `x-api-key`
header on the MCP request and is passed through to the API. It is never a tool
argument, so it does not appear in the model's context.
"""

import copy
import os
import re
from dataclasses import dataclass
from typing import Annotated, Any

import httpx2
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_http_headers
from fastmcp.server.middleware import Middleware
from fastmcp.tools.base import ToolResult
from mcp_types import ToolAnnotations
from pydantic import Field

API_URL = os.environ.get("GFW_DATA_API_URL", "https://data-api.globalforestwatch.org")
HOST = os.environ.get("MCP_HOST", "127.0.0.1")
PORT = int(os.environ.get("MCP_PORT", "8765"))
# Larger results are refused with advice on narrowing the request. A silently
# truncated query result could be mistaken for a complete one.
MAX_RESULT_CHARS = int(os.environ.get("MCP_MAX_RESULT_CHARS", "80000"))

KEY_HEADER = "x-api-key"
# Domain-restricted keys need a matching Origin or Referer. Only Referer is
# forwarded, because MCP servers use Origin for their own request checks.
FORWARDED_HEADERS = (KEY_HEADER, "referer")
# Claude rejects tools with other parameter names, such as `page[size]`.
LEGAL_PARAMETER = re.compile(r"^[a-zA-Z0-9_.-]{1,64}$")
API_KEY_SCHEMES = {"APIKeyOriginHeader", "APIKeyOriginQuery"}

INSTRUCTIONS = """\
Read-only access to the Global Forest Watch (GFW) Data API: forest change,
fires, land cover, biodiversity and related geospatial datasets.

Typical workflow:
1. search_datasets to find a dataset name.
2. get_fields to see which columns can be queried. Never guess field names.
3. query_json or query_csv to run SQL.

Metadata tools work without an API key. The query tools need one, which the MCP
client sends as an `x-api-key` header configured by the user. Never ask the user
to paste a key into the conversation, and never put one in a tool argument.

The version "latest" is whichever version is marked as latest, not necessarily
the newest one listed. Report the actual version you used when citing results.
"""

SQL_HELP = """\
Write a single SELECT and use `data` as the table name. Results are not
paginated, so aggregate (SUM, COUNT, GROUP BY) or add a LIMIT.

Raster datasets require a geometry, and SUM(area__ha) gives area in hectares,
for example: SELECT SUM(area__ha) FROM data WHERE umd_tree_cover_loss__year = 2020
Vector and table datasets can be queried without a geometry. A geometry selects
intersecting features but does not clip them.
"""


@dataclass(frozen=True)
class Route:
    tool: str
    description: str | None = None  # None keeps the API's own description
    read_only_hint: bool = True


DV = "/dataset/{dataset}/{version}"

# Everything the server exposes. Do not replace this with a rule based on HTTP
# method or on the spec's `security` field: some write routes (such as
# POST /asset/{asset_id}/metadata) are not marked as secured in the spec.
ROUTES: dict[tuple[str, str], Route] = {
    ("get", "/dataset/{dataset}"): Route(
        "get_dataset", "Get a dataset's full metadata and its list of versions."
    ),
    ("get", DV): Route("get_version"),
    ("get", f"{DV}/metadata"): Route(
        "get_version_metadata",
        "Get version-specific metadata. Many versions have none and return 404; "
        "use get_dataset for the dataset-level metadata.",
    ),
    ("get", f"{DV}/fields"): Route(
        "get_fields",
        "List the fields usable in SQL queries on a dataset version. Call this "
        "before writing a query. For raster datasets, `pixel_meaning` is the "
        "field name, and layers from other datasets on the same grid are listed "
        "too and can be used in the same query. Null attributes are omitted.",
    ),
    ("get", f"{DV}/stats"): Route("get_stats"),
    ("get", f"{DV}/extent"): Route("get_extent"),
    ("get", f"{DV}/assets"): Route("get_version_assets"),
    ("get", f"{DV}/features"): Route(
        "get_features_at_point",
        "Get the features of a vector dataset near a latitude/longitude. The "
        "search radius shrinks as the zoom level `z` increases.",
    ),
    ("get", f"{DV}/query/json"): Route(
        "query_json",
        "Run a read-only SQL query and return JSON rows. Requires an API key.\n\n"
        f"{SQL_HELP}\nTo supply a geometry, pass a geostore_id. For inline "
        "GeoJSON use query_json_with_geometry.",
    ),
    ("post", f"{DV}/query/json"): Route(
        "query_json_with_geometry",
        "Run a read-only SQL query within an inline GeoJSON Polygon or "
        "MultiPolygon and return JSON rows. Requires an API key. `geometry` is a "
        "bare geometry (type and coordinates), not a Feature.\n\n" + SQL_HELP,
    ),
    ("get", f"{DV}/query/csv"): Route(
        "query_csv",
        "Run a read-only SQL query and return CSV, which is more compact than "
        f"JSON for many rows. Requires an API key.\n\n{SQL_HELP}\n"
        "To supply a geometry, pass a geostore_id.",
    ),
    # Changes no datasets, but does start a job and store its results.
    ("post", f"{DV}/query/batch"): Route("query_batch", read_only_hint=False),
    ("get", "/job/{job_id}"): Route(
        "get_job",
        "Check a query_batch job. When data.status is success or "
        "partial_success, results are at data.download_link. The API can return "
        "a temporary 500 error while a job is running, so wait and retry.",
    ),
    ("get", "/geostore/{geostore_id}"): Route(
        "get_geostore",
        "Get the GeoJSON geometry for a geostore ID. Geometries can be very "
        "large. To query within one, pass its ID to query_json instead.",
    ),
}

# Null-heavy responses, where dropping nulls saves a lot of context and loses
# nothing. Never applied to queries, where a null is data.
PRUNED_TOOLS = {"get_fields"}


def filter_spec(spec: dict[str, Any]) -> tuple[dict[str, Any], set[str]]:
    """Reduce the spec to ROUTES and return it with the tools that need a key.

    Raises if a route is missing or can only be used with a bearer token, so an
    API change is noticed at startup rather than in the middle of a session.
    """
    paths: dict[str, Any] = {}
    needs_key: set[str] = set()

    for (method, path), route in ROUTES.items():
        try:
            operation = copy.deepcopy(spec["paths"][path][method])
        except KeyError:
            raise RuntimeError(f"{method.upper()} {path} is not in the API spec")

        # Each entry is an alternative; an empty one means anonymous is fine.
        security = operation.get("security") or []
        if security and {} not in security:
            if not any(set(option) <= API_KEY_SCHEMES for option in security):
                raise RuntimeError(f"{method.upper()} {path} needs a bearer token")
            needs_key.add(route.tool)

        # Some routes declare the key as a parameter. Remove it so the key can
        # only come from the MCP request header.
        operation["parameters"] = [
            p
            for p in operation.get("parameters", [])
            if p["name"].lower() != KEY_HEADER and LEGAL_PARAMETER.match(p["name"])
        ]
        if route.description:
            operation["description"] = route.description
        # Response schemas are unused (see validate_output below), and some of
        # them are not valid OpenAPI 3.1, which would stop the spec from parsing.
        operation["responses"] = {"200": {"description": "Success"}}
        paths.setdefault(path, {})[method] = operation

    all_schemas = spec.get("components", {}).get("schemas", {})
    components = {"schemas": referenced_schemas(paths, all_schemas)}
    return {
        "openapi": spec["openapi"],
        "info": spec["info"],
        "paths": paths,
        "components": components,
    }, needs_key


def referenced_schemas(node: Any, schemas: dict[str, Any]) -> dict[str, Any]:
    """Collect the component schemas that node refers to, directly or not."""
    found: dict[str, Any] = {}
    stack = [node]
    while stack:
        value = stack.pop()
        if isinstance(value, dict):
            name = str(value.get("$ref", "")).rpartition("/")[2]
            if name in schemas and name not in found:
                found[name] = schemas[name]
                stack.append(schemas[name])
            stack.extend(value.values())
        elif isinstance(value, list):
            stack.extend(value)
    return found


def prune_nulls(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: prune_nulls(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [prune_nulls(v) for v in value]
    return value


class ToolGuard(Middleware):
    """Explain missing keys and refuse oversized results."""

    def __init__(self, needs_key: set[str]):
        self.needs_key = needs_key

    async def on_call_tool(self, context, call_next):
        name = context.message.name
        if name in self.needs_key and not get_http_headers().get(KEY_HEADER):
            raise ToolError(
                f"{name} needs a GFW Data API key, and this MCP connection did not "
                f"send one. The user should set the API_KEY environment variable, "
                f"check that the MCP server entry has the header "
                f"'{KEY_HEADER}: ${{API_KEY}}', and restart the MCP client. Keys are "
                f"created as described at {API_URL}/#tag/Authentication. Do not ask "
                f"for the key in the conversation."
            )

        result = await call_next(context)

        if name in PRUNED_TOOLS and result.structured_content:
            result = ToolResult(
                structured_content=prune_nulls(result.structured_content)
            )

        size = sum(len(getattr(block, "text", "")) for block in result.content)
        if size > MAX_RESULT_CHARS:
            raise ToolError(
                f"The result is {size:,} characters, over the {MAX_RESULT_CHARS:,} "
                f"limit, so none of it was returned. Narrow the request: aggregate, "
                f"select fewer columns or add a LIMIT to queries, and pass geostore "
                f"IDs to query tools instead of fetching their geometry."
            )
        return result


async def _check_host(request: httpx2.Request) -> None:
    """Runs for every redirect hop too, so a key can never leave the API host."""
    if request.url.host != httpx2.URL(API_URL).host:
        raise httpx2.RequestError("Refusing to redirect away from the API host")


def build_server(
    spec: dict[str, Any], transport: httpx2.AsyncBaseTransport | None = None
) -> FastMCP:
    spec, needs_key = filter_spec(spec)
    client = httpx2.AsyncClient(
        base_url=API_URL,
        timeout=90,
        follow_redirects=True,  # the API redirects "latest" to a real version
        event_hooks={"request": [_check_host]},
        headers={"user-agent": "gfw-data-api-mcp"},
        transport=transport,
    )

    names = {
        spec["paths"][path][method]["operationId"]: route.tool
        for (method, path), route in ROUTES.items()
    }
    read_only = {route.tool: route.read_only_hint for route in ROUTES.values()}

    def customize(_route, component) -> None:
        component.annotations = ToolAnnotations(
            read_only_hint=read_only[component.name],
            destructive_hint=False,
            open_world_hint=True,
        )

    mcp = FastMCP.from_openapi(
        openapi_spec=spec,
        client=client,
        name="GFW Data API",
        instructions=INSTRUCTIONS,
        mcp_names=names,
        mcp_component_fn=customize,
        forward_client_headers=FORWARDED_HEADERS,
        validate_output=False,  # real responses do not always match the spec
        middleware=[ToolGuard(needs_key)],
    )

    # Written by hand because GET /datasets returns about 600 KB unpaginated, and
    # its `page[size]` parameter is not a legal tool parameter name for Claude.
    @mcp.tool(annotations=ToolAnnotations(read_only_hint=True, open_world_hint=True))
    async def search_datasets(
        keywords: Annotated[
            str,
            Field(
                description="Space-separated words that must all appear in the "
                "dataset's name, title, description or tags. Empty matches all."
            ),
        ] = "",
        limit: Annotated[int, Field(ge=1, le=400)] = 25,
    ) -> dict[str, Any]:
        """Search the GFW dataset catalog and return names, titles and versions.

        Many datasets have no title or description, so also try words likely to
        be in the dataset name, such as "tree_cover_loss" or "gadm".
        """
        response = await client.get("/datasets")
        response.raise_for_status()

        words = keywords.lower().split()
        matches = []
        for dataset in response.json()["data"]:
            meta = dataset.get("metadata") or {}
            name_text = f"{dataset['dataset']} {meta.get('title') or ''}".lower()
            all_text = " ".join(
                [name_text]
                + [
                    str(meta.get(k) or "").lower()
                    for k in ("subtitle", "function", "overview", "tags")
                ]
            )
            if all(word in all_text for word in words):
                summary = {
                    "dataset": dataset["dataset"],
                    "title": meta.get("title"),
                    "subtitle": meta.get("subtitle"),
                    "function": meta.get("function"),
                    "versions": dataset.get("versions"),
                }
                in_name = sum(word in name_text for word in words)
                matches.append((-in_name, len(dataset["dataset"]), summary))

        # Name and title matches first, then shorter (usually more basic) names.
        matches.sort(key=lambda match: match[:2])
        return {
            "total_matches": len(matches),
            "datasets": [prune_nulls(summary) for _, _, summary in matches[:limit]],
        }

    return mcp


def main() -> None:
    response = httpx2.get(f"{API_URL}/openapi.json", timeout=60)
    response.raise_for_status()
    build_server(response.json()).run(transport="http", host=HOST, port=PORT)


if __name__ == "__main__":
    main()
