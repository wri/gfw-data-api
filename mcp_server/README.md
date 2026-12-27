# GFW Data API MCP server

A read-only [MCP](https://modelcontextprotocol.io) server that lets Claude and other AI
tools explore and query the [GFW Data API](https://data-api.globalforestwatch.org/). Tools
are generated from the API's live OpenAPI spec with FastMCP's `from_openapi`, limited to an
explicit allowlist (`ROUTES` in `server.py`).

This is a separate project from the main app because FastMCP needs Python 3.11 or later.

## Run it

```bash
cd mcp_server
uv run python server.py      # serves http://127.0.0.1:8765/mcp
```

The server itself doesn't need an API key.

## Connect Claude Code

With `API_KEY` set in the environment that Claude Code starts from, run this once. Keep the
single quotes, so that the variable name is saved rather than the key:

```bash
claude mcp add --transport http gfw-data-api http://127.0.0.1:8765/mcp \
  --header 'x-api-key: ${API_KEY:-}'
```

Or put the equivalent in a project's `.mcp.json`:

```json
{
  "mcpServers": {
    "gfw-data-api": {
      "type": "http",
      "url": "http://127.0.0.1:8765/mcp",
      "headers": { "x-api-key": "${API_KEY:-}" }
    }
  }
}
```

Then start `claude` and try: *"Using the GFW data API, which five countries lost the most
tree cover in 2023?"*

### How the key is passed

Claude Code replaces `${API_KEY:-}` with the variable's value and sends it as a header on
every MCP request. The server passes it on to the Data API, so existing per-key usage
tracking still applies. The model never sees the key, and no tool accepts one as an argument.

If `API_KEY` isn't set, the metadata tools still work, and the query tools return an error
explaining how to set it.

If the key is restricted to certain domains, also add a `Referer` header with an allowed
one: `--header 'Referer: https://www.example.org'`.

## Tools

| Tool | API key |
|---|---|
| `search_datasets`, `get_dataset` | no |
| `get_version`, `get_version_metadata`, `get_fields`, `get_stats`, `get_extent`, `get_version_assets` | no |
| `get_features_at_point`, `get_geostore`, `get_job` | no |
| `query_json`, `query_json_with_geometry`, `query_csv`, `query_batch` | **yes** |

- `query_batch` changes no datasets, but it does start a job that stores result files.
- Some datasets also need an admin bearer token to query. Those queries return a 401.
- To expose another route, add it to `ROUTES`. Check in the route's code that it is
  read-only: the spec's `security` field is not reliable for this.
- The server refuses to start if an allowlisted route disappears from the spec or starts to
  require a bearer token.

## Settings

| Variable | Default |
|---|---|
| `GFW_DATA_API_URL` | `https://data-api.globalforestwatch.org` |
| `MCP_HOST` / `MCP_PORT` | `127.0.0.1` / `8765` |
| `MCP_MAX_RESULT_CHARS` | `80000` (larger results are refused, not truncated) |

## Test

```bash
uv run pytest
```
