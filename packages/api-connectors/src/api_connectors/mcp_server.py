"""Local stdio MCP server exposing read-only GET connector streams."""

from __future__ import annotations

from mcp.server.fastmcp import FastMCP

from api_connectors.tools import make_tools

mcp = FastMCP("api-connectors")


def register_acme_demo_tools() -> list[str]:
    tools = make_tools(
        "acme",
        secret={"client_id": "acme-demo-id", "client_secret": "acme-demo-secret"},
    )
    for fn in tools.values():
        mcp.add_tool(fn)
    return sorted(tools.keys())


def main() -> None:
    register_acme_demo_tools()
    mcp.run()


if __name__ == "__main__":
    main()
