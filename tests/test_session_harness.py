import pytest

from mosaic import mcp_bridge
from mosaic.adapters.base import AdapterError
from mosaic.adapters.opencode import OpenCodeAdapter


def test_workspace_scope_and_gate(tmp_path):
    events = []

    def decide(event):
        events.append(event)
        return {
            "approved": event["tool"] == "workspace_read"
            or event["args"].get("content") != "denied"
        }

    driver = OpenCodeAdapter(tmp_path, decide)
    driver.cwd = tmp_path / "files"
    driver.cwd.mkdir()
    driver.meta = {"direct": True}
    for name in ("../other", "/tmp/other"):
        with pytest.raises(ValueError):
            driver.invoke("workspace_write", {"name": name, "content": "outside"})
    with pytest.raises(AdapterError):
        driver.invoke("workspace_write", {"name": "report.txt", "content": "denied"})
    assert not (driver.cwd / "report.txt").exists()
    driver.invoke("workspace_write", {"name": "report.txt", "content": "281"})
    assert driver.invoke("workspace_read", {"name": "report.txt"})[1]["text"] == "281"
    outside = tmp_path / "other"
    outside.write_text("unchanged")
    (driver.cwd / "link").symlink_to(outside)
    with pytest.raises(OSError):
        driver.invoke("workspace_write", {"name": "link", "content": "outside"})
    assert outside.read_text() == "unchanged"


def test_bridge_exposes_only_tools_for_harness_turn(monkeypatch):
    monkeypatch.setenv("MOSAIC_BRIDGE_TOOLS", "workspace_read,complete_step")
    tools = mcp_bridge.respond({"id": 1, "method": "tools/list"})["result"]["tools"]
    assert {tool["name"] for tool in tools} == {"workspace_read", "complete_step"}
    complete = next(tool for tool in tools if tool["name"] == "complete_step")
    assert "run_id" not in complete["inputSchema"]["properties"]
