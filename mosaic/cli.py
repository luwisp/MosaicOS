"""MosaicOS service entrypoints and IPC client."""

import argparse
import json
import os
import sys
from pathlib import Path

import httpx


def parser():
    p = argparse.ArgumentParser(prog="mosaic", description="MosaicOS Linux agent control plane")
    p.add_argument("--url", default=os.getenv("MOSAIC_URL", "http://127.0.0.1:8101"))
    sub = p.add_subparsers(dest="cmd", required=True)
    for role in ("core", "daemon"):
        s = sub.add_parser(role)
        s.add_argument("--port", type=int, default=8100 if role == "core" else 8101)
        s.add_argument("--bind", default="127.0.0.1")
        s.add_argument("--data", type=Path)
        s.add_argument("--max-hops", type=int, default=5)
        s.add_argument("--rate", type=int, default=30)
        if role == "core":
            s.add_argument("--release-on-approval", action="store_true")
            s.add_argument("--lease", type=float, default=9)
            s.add_argument(
                "--policy", choices=["mlfq", "fifo", "static", "static_aging"], default="mlfq"
            )
            s.add_argument("--max-inflight", type=int, default=4)
            s.add_argument("--aging-s", type=float, default=2.0)
            s.add_argument("--threshold-s", type=float, default=0.5)
        else:
            s.add_argument("--agents-file", type=Path, help="JSON array of agent specifications")
            s.add_argument("--policy-file", type=Path, help="JSON gate policy")
            s.add_argument("--node", required=True)
            s.add_argument(
                "--agent",
                dest="agents",
                action="append",
                metavar="NAME[:mock|cli|codex|dsh[:TAG,TAG]]",
            )
            s.add_argument("--core", help="Core base URL; omit for offline local IPC")
            s.add_argument("--heartbeat", type=float, default=3)
            s.add_argument("--approval-timeout", type=float, default=60)
    for verb in ("status", "audit", "summaries", "approvals"):
        sub.add_parser(verb)
    sub.add_parser("discover", aliases=["ipc_discover"]).add_argument("capability", nargs="?")
    s = sub.add_parser("session", aliases=["ipc_create_session"])
    s.add_argument("source", help="local agent name or exact Mosaic URI")
    s.add_argument("target")
    s.add_argument("--ttl", type=float, default=300)
    s.add_argument("--max-turns", type=int, default=32)
    for verb in ("send-sync", "send-async"):
        s = sub.add_parser(verb, aliases=["ipc_" + verb.replace("-", "_")])
        s.add_argument("session_id")
        kind = s.add_mutually_exclusive_group(required=True)
        kind.add_argument("--text")
        kind.add_argument(
            "--payload", type=json.loads, help='JSON object, e.g. \'{"argv":["pwd"]}\''
        )
        s.add_argument("--timeout-ms", type=int, default=30000)
        s.add_argument("--message-id")
        s.add_argument("--priority", type=int, choices=[0, 1, 2], default=1)
    for action in ("get", "list", "put"):
        s = sub.add_parser("state-" + action)
        s.add_argument("ns")
        if action != "list":
            s.add_argument("key")
        if action == "put":
            s.add_argument("value", type=json.loads, help="JSON value")
            s.add_argument("--actor", required=True)
            s.add_argument("--expected-version", type=int)
    for action in ("put", "query"):
        s = sub.add_parser("memory-" + action)
        s.add_argument("scope", choices=["session", "persistent"])
        s.add_argument("owner")
        if action == "put":
            s.add_argument("key")
            s.add_argument("content")
            s.add_argument("--tag", action="append", default=[])
        else:
            s.add_argument("--tag")
            s.add_argument("--q")
    s = sub.add_parser("checkpoint")
    s.add_argument("tid")
    s.add_argument("step", type=int)
    s.add_argument("state", type=json.loads)
    sub.add_parser("resume").add_argument("tid")
    sub.add_parser("trigger-add").add_argument("spec", type=json.loads)
    sub.add_parser("trigger-delete").add_argument("uid")
    sub.add_parser("triggers")
    for verb in ("poll", "cancel", "approve", "deny"):
        s = sub.add_parser(verb, aliases=["ipc_" + verb] if verb in ("poll", "cancel") else [])
        s.add_argument("tid")
    s = sub.add_parser("control")
    s.add_argument("name")
    s.add_argument("action", choices=["suspend", "resume", "terminate", "restart"])
    return p


def serve(args):
    import fcntl
    import math

    import uvicorn
    from pydantic import TypeAdapter

    from .api import build
    from .core import Core
    from .daemon import Daemon
    from .protocol import AgentSpec, Name

    os.umask(0o077)
    token = os.getenv("MOSAIC_TOKEN", "")
    admin = os.getenv("MOSAIC_ADMIN_TOKEN", "")
    if len(token) < 16 or len(admin) < 16 or admin == token:
        raise ValueError(
            "Set distinct MOSAIC_TOKEN and MOSAIC_ADMIN_TOKEN (at least 16 characters)"
        )
    for key in ("heartbeat", "lease", "approval_timeout"):
        value = getattr(args, key, 1)
        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"Invalid {key}")
    node = TypeAdapter(Name).validate_python(getattr(args, "node", "core"))
    if node in {"local", "any"}:
        raise ValueError("Reserved node ID")
    data = args.data or Path.home() / ".local" / "state" / "mosaicos" / node
    data.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock = (data / ".lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    limits = {"max_hops": args.max_hops, "rate": args.rate}
    if args.cmd == "core":
        service = Core(
            data / "core.db",
            lease=args.lease,
            release_on_approval=args.release_on_approval,
            policy=args.policy,
            max_inflight=args.max_inflight,
            aging_s=args.aging_s,
            threshold_s=args.threshold_s,
            **limits,
        )
    else:
        specs = []
        if args.agents_file:
            specs = TypeAdapter(list[AgentSpec]).validate_json(args.agents_file.read_bytes())
            for spec in specs:
                spec.tags = sorted({spec.kind, *spec.tags})
        for raw in args.agents or ([] if specs else ["alice", "bob"]):
            name, kind, tags = (raw.split(":", 2) + ["", ""])[:3]
            kind = kind or "mock"
            specs.append(
                AgentSpec(name=name, kind=kind, tags=sorted({kind, *filter(None, tags.split(","))}))
            )
        if len({s.name for s in specs}) != len(specs):
            raise ValueError("Duplicate agent name")
        service = Daemon(
            node,
            specs,
            data,
            f"http://{args.bind}:{args.port}",
            token,
            args.core,
            args.heartbeat,
            args.approval_timeout,
            policy_file=args.policy_file,
            **limits,
        )
    uvicorn.run(
        build(service, token, admin),
        host=args.bind,
        port=args.port,
        access_log=False,
        timeout_graceful_shutdown=3,
        ws="none",
    )


def client(args):
    verb = args.cmd.removeprefix("ipc_").replace("_", "-")
    admin = verb in {"audit", "control", "approvals", "approve", "deny"}
    key = "MOSAIC_ADMIN_TOKEN" if admin else "MOSAIC_TOKEN"
    if not os.getenv(key):
        raise ValueError(f"Missing {key}")
    path, body, params = verb, None, {}
    method = None
    if verb.startswith("state-"):
        path = "state/" + args.ns
        if verb != "state-list":
            path += "/" + args.key
        if verb == "state-put":
            method = "PUT"
            body = {
                "value": args.value,
                "actor": args.actor,
                "expected_version": args.expected_version,
            }
    elif verb == "memory-put":
        method = "PUT"
        path = f"memory/{args.scope}/{args.owner}/{args.key}"
        body = {"content": args.content, "tags": args.tag}
    elif verb == "memory-query":
        path = "memory/query"
        params = {
            k: v
            for k, v in vars(args).items()
            if k in {"scope", "owner", "tag", "q"} and v is not None
        }
    elif verb == "resume":
        path, body = f"tasks/{args.tid}/resume", {}
    elif verb == "checkpoint":
        path, body = f"tasks/{args.tid}/checkpoint", {"step": args.step, "state": args.state}
    elif verb == "trigger-add":
        path, body = "triggers", args.spec
    elif verb == "trigger-delete":
        path, method = f"triggers/{args.uid}", "DELETE"
    if verb == "discover" and args.capability:
        params["capability"] = args.capability
    if verb in ("session", "create-session"):
        path = "sessions"
        source = args.source if "://" in args.source else "mosaic://local/" + args.source
        body = {
            "source": source,
            "target": args.target,
            "ttl": args.ttl,
            "max_turns": args.max_turns,
        }
    elif verb.startswith("send-"):
        path = "send"
        body = {
            "session_id": args.session_id,
            "blocking": verb == "send-sync",
            "priority": args.priority,
            "timeout_ms": args.timeout_ms,
            "payload": {"text": args.text} if args.text is not None else args.payload,
        }
        if args.message_id:
            body["message_id"] = args.message_id
    elif verb in ("poll", "cancel"):
        path = f"tasks/{args.tid}"
        if verb == "cancel":
            path += "/cancel"
            body = {}
    elif verb in ("approve", "deny"):
        path, body = f"approvals/{args.tid}", {"approve": verb == "approve"}
    elif verb == "control":
        path, body = f"agents/{args.name}/{args.action}", {}
    with httpx.Client(
        base_url=args.url,
        trust_env=False,
        headers={"Authorization": f"Bearer {os.environ[key]}"},
        timeout=getattr(args, "timeout_ms", 3000) / 1000 + 5,
    ) as c:
        response = c.request(
            method or ("POST" if body is not None else "GET"),
            "/v1/" + path,
            json=body,
            params=params,
        )
    data = response.json()
    print(json.dumps(data, ensure_ascii=False, indent=2))
    if response.is_error or (
        isinstance(data, dict) and data.get("state") in {"failed", "rejected"}
    ):
        sys.exit(1)


def main():
    args = parser().parse_args()
    try:
        if args.cmd in ("core", "daemon"):
            serve(args)
        else:
            client(args)
    except (ValueError, OSError, httpx.HTTPError) as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    main()
