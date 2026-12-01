"""Which tool face the merged fd-daas-mcp server registers.

``full`` (default) keeps today's behaviour. ``consumer`` registers only the
manifest's explicit ``commercial`` set — the management actions
(create/update/delete/run/extract/sync/...) disappear from the MCP surface and
stay reachable through the CLI.

Selection happens at registration time, not at call time: a tool that is not
registered is not listed, so it never enters a model's context and no call-time
refusal can leak its name.
"""

from __future__ import annotations

import os

FACE_ENV = "FD_DAAS_FACE"
FACES = ("full", "consumer")


def active_face() -> str:
    """Unknown values fail fast: a mis-set face silently changes the tool surface."""
    value = (os.environ.get(FACE_ENV) or "full").strip().lower()
    if value not in FACES:
        raise ValueError(f"未知 {FACE_ENV}={value!r}；合法值: {', '.join(FACES)}")
    return value


def consumer_tool_names() -> set[str] | None:
    """Namespaced tool names to keep on the consumer face, or None for ``full``."""
    if active_face() == "full":
        return None
    from daas.fd_daas_mcp.selfcheck import commercial_tool_set

    return commercial_tool_set()
