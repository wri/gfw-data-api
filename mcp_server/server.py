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
Read-only access to the Global Forest Watch (GFW) Data API: datasets on forest
change, fires, land cover and biodiversity.

Typical workflow:
1. search_datasets to find a dataset name.
2. get_fields to see which columns can be queried. Never guess field names.
3. query_json or query_csv to run SQL.

Choosing what to query:
- Statistics for a country, region or protected area: use the pre-calculated
  tables, which need no geometry. Names follow
  <area>__<topic>__<table>, where area is gadm, wdpa_protected_areas or
  geostore, and topic is tcl (tree cover loss), viirs or modis (fires),
  burned_areas, glad or integrated_alerts (deforestation alerts). For gadm, the
  table part starts with iso (country), adm1 or adm2. For example,
  gadm__tcl__iso_change has yearly loss and gadm__tcl__iso_summary has totals.
  For these tables do not use version "latest", which is often years behind.
  Unless the user names a version, use the one with the newest date in its name,
  which search_datasets lists first, for both get_fields and queries.
  Look up area codes by name: in gadm_administrative_boundaries, gid_2
  'MDG.3.4_1' means iso 'MDG', adm1 3, adm2 4. In wdpa_protected_areas, site_id
  is the tables' wdpa_protected_area__id (a string there).
- Any other area, or layers those tables lack: query a raster dataset with a
  geometry. For a known boundary, get gfw_geostore_id from a vector dataset
  such as gadm_administrative_boundaries and pass it as geostore_id.

Alert datasets: gfw_integrated_alerts (deforestation; combines GLAD-L, GLAD-S2
and RADD), umd_glad_dist_alerts (DIST-ALERT, all vegetation disturbance),
umd_glad_landsat_alerts (GLAD-L), umd_glad_sentinel2_alerts (GLAD-S2) and
wur_radd_alerts (RADD) are rasters. nasa_viirs_fire_alerts (fires) is a vector
table with alert__date and confidence__cat ('h', 'n' or 'l').

Query tools need an API key, which the MCP client sends as a header. Never ask
the user to paste one here.

For other datasets, use version "latest". Always report the actual version used.
"""

# These rules were checked against the live API, which is stricter for rasters
# than ordinary SQL and often answers an unsupported query with an unclear 500.
SQL_HELP = """\
Write one SELECT from `data`, without subqueries, WITH or JOIN. Results are not
paginated, so aggregate or add a LIMIT, and name columns, not SELECT *.

Tables and vector data: PostgreSQL/PostGIS syntax. A geometry is optional; it
selects intersecting features without clipping them.
Pre-calculated tables have a row for each combination of other layers (such as
primary forest or protected area type), so always SUM.
The umd_tree_cover_density_2000__threshold column differs by topic. In tcl
tables, areas repeat for each threshold: filter on one value (default 30). In
viirs, modis and burned_areas tables, each row is in one class only: do not
filter for a total, or use >= 30 for fires in forest.

Raster data: a Polygon or MultiPolygon is required, and the SQL is limited.
- Only pixels where the queried dataset has data are counted. SUM(area__ha) on
  umd_tree_cover_loss is the area of loss, not the area of the polygon.
- Aggregates are SUM, AVG and COUNT only, with no arithmetic or functions around
  them. ISOWEEK(date_field) works in SELECT and GROUP BY.
- WHERE takes =, != and comparisons, not IN or BETWEEN. Put parentheses around
  OR conditions when combining them with AND.
- ORDER BY takes a plain field, not an aggregate or alias. To rank by area, use
  SUM(area__ha) without an alias and ORDER BY area__ha.
- If get_fields shows a values_table for a field, use its meanings as strings.
- Alert rasters pack date and confidence into a __date_conf field. Ignore it and
  use the decoded fields <dataset>__date, with quoted dates, and
  <dataset>__confidence, which is 'nominal' (low), 'high' or, in integrated
  alerts only, 'highest'. For example: WHERE x__date >= '2025-01-01' AND
  (x__confidence = 'high' OR x__confidence = 'highest')
- On alerts, COUNT(*) counts pixels, whose size varies by dataset. Use
  SUM(area__ha) for area.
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
    ("get", DV): Route(
        "get_version",
        "Get details of one dataset version, including whether it is the latest "
        "and its status. Pass `latest` to find out which version that currently "
        "is, so you can cite it.",
    ),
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
    ("get", f"{DV}/stats"): Route(
        "get_stats",
        "Get precomputed statistics for a whole dataset version, such as the "
        "minimum, maximum and mean of each raster band. For statistics on a "
        "particular area, use a query tool.",
    ),
    ("get", f"{DV}/extent"): Route(
        "get_extent",
        "Get the geographic area a dataset version covers, as GeoJSON. Useful for "
        "checking whether a dataset includes a place before querying it.",
    ),
    ("get", f"{DV}/assets"): Route(
        "get_version_assets",
        "List the files and tables stored for a dataset version, such as raster "
        "tile sets, tile caches and database tables, with their URIs. Only needed "
        "when the user asks about the underlying files or map tiles, not for "
        "running queries.",
    ),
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
    ("post", f"{DV}/query/batch"): Route(
        "query_batch",
        "Run one read-only SQL query separately on each of many areas, as a "
        "background job. Raster datasets only; the raster SQL rules in query_json "
        "apply. Requires an API key.\n\n"
        "Give exactly one of: feature_collection (inline GeoJSON of Polygons or "
        "MultiPolygons, under 256 KB), geostore_ids, or uri (a vector file). "
        "id_field names the feature property that uniquely identifies each "
        "feature; it is not needed with geostore_ids.\n\n"
        "Returns a job_id to check with get_job. The whole job has a five-minute "
        "limit, enough for several thousand features.",
        read_only_hint=False,
    ),
    ("get", "/job/{job_id}"): Route(
        "get_job",
        "Check a query_batch job. When data.status is success or "
        "partial_success, results are at data.download_link. Features that failed, "
        "often because of a bad geometry, are at data.failed_geometries_link. The API can return "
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


def version_key(version: str) -> tuple[str, list[int]]:
    """Sort key for names such as v20260424, v202204.1 (a year and month) and v1.13."""
    first, *rest = version.removeprefix("v").split(".")
    return first.ljust(8, "0"), [int(part) for part in rest]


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

        Versions are listed newest first.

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
                    "versions": sorted(
                        dataset.get("versions") or [], key=version_key, reverse=True
                    ),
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
