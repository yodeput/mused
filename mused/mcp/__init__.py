"""Harness-agnostic FastMCP server exposing Muse tools over stdio, HTTP, or SSE."""

from mused.mcp.server import (
    BearerTokenMiddleware,
    build_http_app,
    create_mcp_server,
    serve_mcp,
    validate_http_binding,
)

__all__ = [
    "BearerTokenMiddleware",
    "build_http_app",
    "create_mcp_server",
    "serve_mcp",
    "validate_http_binding",
]
