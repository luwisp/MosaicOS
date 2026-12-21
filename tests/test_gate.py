import asyncio

import pytest

from mosaic.gate import Gate, GateError

SOURCE = "mosaic://b/coder#1"
TARGET = "mosaic://c/cli#2"


async def test_read_only_and_audited_commands():
    events = []
    gate = Gate(1, events.append)
    assert await gate.authorize("a", SOURCE, TARGET, {"text": "rm demo"}) == "L0"
    assert await gate.authorize("b", SOURCE, TARGET, {"argv": ["pwd"]}) == "L0"
    assert not events
    args = ["python3", "--version"]
    assert await gate.authorize("c", SOURCE, TARGET, {"argv": args}) == "L1"
    assert not gate.pending()
    assert events == [
        {
            "type": "policy_allow",
            "task_id": "c",
            "source": SOURCE,
            "target": TARGET,
            "level": "L1",
            "argv": args,
            "decision": "allowed",
        }
    ]


@pytest.mark.parametrize("argv", [None, "", [], [""], [1], ["bad\x00name"], ["pwd", 1]])
async def test_invalid_commands_cannot_fall_through_to_text(argv):
    with pytest.raises(GateError) as exc:
        await Gate(1, lambda _: None).authorize("t", SOURCE, TARGET, {"text": "", "argv": argv})
    assert exc.value.code == "INVALID_PAYLOAD"


@pytest.mark.parametrize(
    "argv",
    [
        ["rm", "demo"],
        ["sh", "-c", "pwd"],
        ["./pwd"],
        ["pwd", "--help"],
        ["python3", "--version", "extra"],
        ["curl", "https://example.org"],
    ],
)
async def test_approve_once_only_for_exact_command(argv):
    events = []
    gate = Gate(3, events.append)
    job = asyncio.create_task(gate.authorize("t", SOURCE, TARGET, {"argv": argv}))
    await asyncio.sleep(0)
    assert not job.done()
    (req,) = gate.pending()
    assert req["argv"] == argv and req["level"] == "L2"
    assert req["source"] == SOURCE and req["target"] == TARGET
    req["argv"].append("tamper")
    assert gate.pending()[0]["argv"] == argv
    with pytest.raises(GateError) as exc:
        await gate.authorize("t", SOURCE, TARGET, {"argv": ["pwd"]})
    assert exc.value.code == "APPROVAL_PENDING"
    with pytest.raises(GateError) as exc:
        gate.decide("t", "false", "operator")
    assert exc.value.code == "INVALID_DECISION"
    assert gate.decide("t", True, "operator")["decision"] == "approved"
    assert not gate.pending()
    with pytest.raises(GateError) as exc:
        gate.decide("t", True, "operator")
    assert exc.value.code == "APPROVAL_NOT_FOUND"
    assert await job == "L2"
    assert [event["type"] for event in events] == ["approval_needed", "approval_decided"]
    assert events[-1]["actor"] == "operator"
    assert events[-1]["argv"] == argv


async def test_changed_arguments_fail_closed():
    events = []
    gate = Gate(1, events.append)
    payload = {"argv": ["touch", "expected"]}
    job = asyncio.create_task(gate.authorize("t", SOURCE, TARGET, payload))
    await asyncio.sleep(0)
    payload["argv"][1] = "changed"
    gate.decide("t", True, "operator")
    with pytest.raises(GateError) as exc:
        await job
    assert exc.value.code == "PAYLOAD_CHANGED"
    assert all(e["argv"] == ["touch", "expected"] for e in events)
    assert events[-1]["type"] == "approval_revoked"
    assert not gate.pending()


async def test_reject_or_cancel_independently():
    events = []
    gate = Gate(1, events.append)
    deny, cancel = [
        asyncio.create_task(gate.authorize(t, SOURCE, TARGET, {"argv": ["touch", t]}))
        for t in ("deny", "cancel")
    ]
    await asyncio.sleep(0)
    assert len(gate.pending()) == 2
    gate.decide("deny", False, "operator")
    cancel.cancel()
    with pytest.raises(GateError) as exc:
        await deny
    assert exc.value.code == "DENIED"
    with pytest.raises(asyncio.CancelledError):
        await cancel
    assert not gate.pending()
    assert [event["decision"] for event in events[-2:]] == ["denied", "cancelled"]


async def test_timeout_never_accepts_late_answer():
    events = []
    gate = Gate(0.01, events.append)
    with pytest.raises(GateError) as exc:
        await gate.authorize("t", SOURCE, TARGET, {"argv": ["touch", "demo"]})
    assert exc.value.code == "APPROVAL_TIMEOUT"
    assert events[-1]["decision"] == "timeout"
    assert not gate.pending()
    with pytest.raises(GateError) as exc:
        gate.decide("t", True, "operator")
    assert exc.value.code == "APPROVAL_NOT_FOUND"


async def test_cancel_after_approval_before_task_resumes():
    events = []
    gate = Gate(1, events.append)
    job = asyncio.create_task(gate.authorize("t", SOURCE, TARGET, {"argv": ["touch", "demo"]}))
    await asyncio.sleep(0)
    gate.decide("t", True, "operator")
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job
    assert events[-1]["type"] == "approval_revoked"
    assert not gate.pending()


async def test_audit_write_failure_prevents_release():
    def audit(event):
        if event["decision"] == "approved":
            raise OSError("audit unavailable")

    gate = Gate(1, audit)
    job = asyncio.create_task(gate.authorize("t", SOURCE, TARGET, {"argv": ["touch", "demo"]}))
    await asyncio.sleep(0)
    with pytest.raises(OSError):
        gate.decide("t", True, "operator")
    assert gate.pending() and not job.done()
    gate.decide("t", False, "operator")
    with pytest.raises(GateError) as exc:
        await job
    assert exc.value.code == "DENIED"
