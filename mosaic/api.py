"""Loopback control APIs and the A2A JSON-RPC boundary."""

import os
import re
import secrets
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal
from urllib.parse import quote

import httpx
from a2a import types as a2a
from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import ValidationError
from starlette.background import BackgroundTask

from . import acp_bridge
from .core import ControlReply, Core, NodeKey, Receipt, Snapshot, StreamEvent
from .daemon import Daemon
from .gate import GateError
from .pool import PoolError
from .protocol import (
    AgentSpec,
    AgentUpdate,
    Checkpoint,
    Decision,
    MemoryPut,
    Name,
    Problem,
    Scope,
    Send,
    Session,
    StateName,
    StatePut,
    Trigger,
    decode_send,
    name_of,
    node_of,
    task_wire,
)
from .scheduler import ScheduleError

ERRORS = (Problem, ScheduleError, GateError, PoolError)


def build(service: Core | Daemon, token: str, admin: str):
    if len(token) < 16 or len(admin) < 16 or token == admin:
        raise ValueError(
            "Set distinct MOSAIC_TOKEN and MOSAIC_ADMIN_TOKEN (at least 16 characters)"
        )

    @asynccontextmanager
    async def lifespan(app):
        try:
            await service.start()
            yield
        finally:
            await service.close()

    app = FastAPI(title="MosaicOS", version="0.3.0", lifespan=lifespan)
    central = isinstance(service, Core)

    service.events.secrets = tuple(
        filter(
            None,
            (
                token,
                admin,
                os.getenv("DEEPSEEK_API_KEY"),
                os.getenv("CODEX_API_KEY"),
                os.getenv("OPENAI_API_KEY"),
            ),
        )
    )

    @app.middleware("http")
    async def authenticate(request: Request, call_next):
        path = request.url.path
        public = not central and (
            path in {"/", "/index.html", "/favicon.svg", "/favicon.ico"}
            or path.startswith("/assets/")
        )
        if path != "/health" and not public:
            given = request.headers.get("authorization", "").encode()
            privileged = secrets.compare_digest(given, f"Bearer {admin}".encode())
            if not privileged and not secrets.compare_digest(given, f"Bearer {token}".encode()):
                return JSONResponse({"code": "UNAUTHORIZED"}, 401)
            request.state.privileged = privileged
            if not privileged and path.removeprefix("/hub").startswith(
                ("/v1/approvals", "/v1/agents", "/v1/audit", "/v1/nodes/")
            ):
                return JSONResponse({"code": "ADMIN_REQUIRED"}, 403)
        return await call_next(request)

    async def error_response(request, exc):
        return JSONResponse(
            {"code": exc.code, "detail": str(exc)},
            {
                "RUN_NOT_FOUND": 404,
                "STEP_NOT_FOUND": 404,
                "OFFLINE": 503,
                "STATE_NOT_FOUND": 404,
                "TRIGGER_NOT_FOUND": 404,
            }.get(exc.code, 409),
        )

    for exc_type in ERRORS:
        app.add_exception_handler(exc_type, error_response)

    if central:
        from .coordinator_api import install as install_coordinator
        from .run_api import install

        install(app, service)
        install_coordinator(app, service)

    @app.get("/health")
    async def health():
        return {"role": "core" if central else "daemon"}

    @app.get("/v1/status")
    async def status():
        if central:
            return {
                "nodes": service.scheduler.topology(),
                "active": service.scheduler.active(),
                "queue": service.queue_config,
                "release_on_approval": service.release_on_approval,
            }
        return service.status()

    @app.get("/v1/discover")
    async def discover(capability: str | None = None):
        if central:
            return service.scheduler.discover(capability)
        return await service.discover(capability)

    @app.post("/v1/sessions")
    async def session(spec: Session):
        if central:
            return service.router.session(spec)
        return await service.session(spec)

    @app.post("/v1/send")
    async def send(call: Send):
        if central:
            return await service.router.send(call)
        return await service.send(call)

    @app.get("/v1/events/stream")
    async def events(
        request: Request,
        node: Name | None = None,
        task_id: Name | None = None,
        types: str | None = None,
    ):
        return StreamingResponse(
            service.events.stream(node, task_id, types, request.headers.get("last-event-id")),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.get("/v1/tasks")
    async def tasks(limit: int = Query(100, ge=1, le=500)):
        return service.store.recent(limit, local_only=not central)

    @app.get("/v1/state")
    async def namespaces():
        if central:
            return service.store.namespaces()
        if service.connected.is_set():
            return await service.request("/v1/state")
        return [ns for ns in service.store.namespaces() if ns.startswith("local:")]

    @app.get("/v1/tasks/{tid}")
    async def poll(tid: Name):
        if central:
            return service.poll(tid)
        return await service.query(tid)

    @app.post("/v1/tasks/{tid}/cancel")
    async def cancel(tid: Name):
        if central:
            return service.router.abort(tid)
        return await service.query(tid, True)

    @app.get("/v1/state/{ns}")
    async def state_list(ns: StateName):
        if central:
            return service.store.state_list(ns)
        return await service.shared(ns)

    @app.get("/v1/state/{ns}/{key}")
    async def state_get(ns: StateName, key: StateName):
        if central:
            return service.store.state_get(ns, key)
        return await service.shared(ns, key)

    @app.put("/v1/state/{ns}/{key}")
    async def state_put(ns: StateName, key: StateName, write: StatePut):
        if central:
            return service.store.state_put(ns, key, **write.model_dump())
        return await service.shared(ns, key, write)

    @app.post("/v1/tasks/{tid}/checkpoint")
    async def checkpoint(tid: Name, cp: Checkpoint):
        if central:
            return service.store.checkpoint(tid, **cp.model_dump())
        return await service.checkpoint(tid, cp)

    @app.post("/v1/tasks/{tid}/resume")
    async def resume(tid: Name):
        if central:
            return service.router.resume(tid)
        return await service.resume(tid)

    @app.put("/v1/memory/{scope}/{owner}/{key}")
    async def memory_put(scope: Scope, owner: StateName, key: StateName, entry: MemoryPut):
        if central or service.local_memory(scope, owner):
            return service.store.memory_put(scope, owner, key, **entry.model_dump())
        service.online()
        return await service.request(
            f"/v1/memory/{scope}/{quote(owner)}/{quote(key)}", entry.model_dump(), method="PUT"
        )

    @app.get("/v1/memory/query")
    async def memory_query(
        scope: Scope, owner: StateName, q: str | None = None, tag: str | None = None
    ):
        if central or service.local_memory(scope, owner):
            return service.store.memory_query(scope, owner, q, tag)
        service.online()
        params = {"scope": scope, "owner": owner, "q": q, "tag": tag}
        return await service.request(
            "/v1/memory/query", params={k: v for k, v in params.items() if v is not None}
        )

    @app.post("/v1/triggers")
    async def create_trigger(spec: Trigger):
        if central:
            return service.add_trigger(spec)
        service.online()
        return await service.request("/v1/triggers", spec.model_dump())

    @app.get("/v1/triggers")
    async def list_triggers():
        if central:
            return list(service.store.triggers())
        service.online()
        return await service.request("/v1/triggers")

    @app.delete("/v1/triggers/{uid}")
    async def delete_trigger(uid: Name):
        if central:
            return service.store.trigger_delete(uid)
        service.online()
        return await service.request(f"/v1/triggers/{uid}", method="DELETE")

    @app.get("/v1/approvals")
    async def approvals():
        return service.pending()

    @app.post("/v1/approvals/{tid}")
    async def decide(tid: Name, decision: Decision):
        return service.decide(tid, decision)

    @app.get("/v1/audit")
    async def audit(limit: int = Query(100, ge=1, le=2000)):
        return service.store.events(limit)

    async def rpc(body: dict, target=None):
        rid = body.get("id")
        try:
            method = body.get("method")
            if body.get("jsonrpc") != "2.0" or not isinstance(rid, (str, int)):
                return rpc_error(None, -32600, "Invalid request")
            if method == "message/send":
                params = a2a.SendMessageRequest.model_validate(body).params
                sid = params.message.context_id
                if not sid and not central:
                    source = (params.metadata or {}).get("source")
                    if source is None:
                        source = next(
                            (
                                a["uri"]
                                for a in service.refresh()
                                if a["state"] == "RUNNING" and a["uri"].split("#")[0] != target
                            ),
                            None,
                        )
                    if not source:
                        raise Problem(
                            "INVALID_SOURCE", "Specify another local agent as metadata.source"
                        )
                    created = await session(Session(source=source, target=target))
                    sid = created["session_id"]
                if not sid:
                    raise Problem("SESSION_NOT_FOUND", "Missing contextId")
                call = decode_send(params, sid)
                row = await send(call)
            elif method == "tasks/get":
                row = await poll(a2a.GetTaskRequest.model_validate(body).params.id)
            elif method == "tasks/cancel":
                row = await cancel(a2a.CancelTaskRequest.model_validate(body).params.id)
            else:
                return rpc_error(rid, -32601, "Method not found")
            return {"jsonrpc": "2.0", "id": rid, "result": task_wire(row)}
        except (ValidationError, ValueError):
            return rpc_error(rid, -32602, "Invalid params")
        except ERRORS as exc:
            return rpc_error(
                rid, -32001 if exc.code == "TASK_NOT_FOUND" else -32000, str(exc), exc.code
            )

    if central:

        @app.post("/rpc")
        async def core_rpc(body: dict):
            return await rpc(body)

        @app.get("/v1/summaries")
        async def summaries(limit: int = Query(100, ge=1, le=2000)):
            return service.store.summaries(limit)

        @app.post("/v1/nodes/{node}/agents")
        async def remote_add_agent(node: Name, spec: AgentSpec):
            return await service.manage_agent(node, "add", payload=spec.model_dump(mode="json", exclude_none=True))

        @app.patch("/v1/nodes/{node}/agents/{name}")
        async def remote_update_agent(node: Name, name: Name, patch_obj: AgentUpdate):
            return await service.manage_agent(
                node, "update", name=name, payload=patch_obj.model_dump(mode="json", exclude_unset=True)
            )

        @app.delete("/v1/nodes/{node}/agents/{name}")
        async def remote_delete_agent(node: Name, name: Name):
            return await service.manage_agent(node, "remove", name=name)

        @app.post("/v1/nodes/{node}/agents/{name}/{action}")
        async def remote_control(
            node: Name, name: Name, action: Literal["suspend", "resume", "restart", "terminate"]
        ):
            return await service.control(node, name, action)

        @app.post("/internal/controlled")
        async def controlled(reply: ControlReply):
            return service.controlled(reply)

        @app.post("/internal/event")
        async def remote_event(event: StreamEvent):
            return service.stream_event(event)

        @app.post("/internal/register")
        async def register(snapshot: Snapshot):
            return service.register(snapshot)

        @app.post("/internal/pull")
        async def pull(key: NodeKey):
            return await service.pull(key)

        @app.post("/internal/receipt")
        async def receipt(report: Receipt):
            return service.receipt(report)
    else:

        @app.post("/v1/acp")
        async def acp(body: dict, request: Request):
            if "result" in body:
                if not request.state.privileged:
                    return JSONResponse({"code": "ADMIN_REQUIRED"}, 403)
                return await acp_bridge.permission(service, body, request.headers["authorization"])
            return await acp_bridge.handle(service, body)

        @app.api_route("/hub/v1/{resource:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
        async def core_proxy(request: Request, resource: str):
            # Construct only relative, allowlisted v1 paths. Never relay to /internal.
            if not re.fullmatch(
                r"(?:coordinator|runs|workspaces|goals|assets|capabilities|decisions|scheduler|status|discover|nodes|sessions|tasks|events|approvals|state|memory|audit|triggers|summaries)(?:/[\w:.-]+)*",
                resource,
            ) or any(p in {".", ".."} for p in resource.split("/")):
                return JSONResponse({"code": "NOT_FOUND"}, 404)
            service.online()
            stream = resource == "events/stream" or resource.endswith("/events")
            headers = {
                k: request.headers[k]
                for k in ("authorization", "last-event-id", "content-type")
                if k in request.headers
            }
            req = service.client.build_request(
                request.method,
                "/v1/" + resource,
                headers=headers,
                params=request.query_params,
                content=await request.body(),
                timeout=httpx.Timeout(12, read=100 if resource.startswith("coordinator/") else 30),
            )
            try:
                response = await service.client.send(req, stream=stream)
            except httpx.HTTPError as exc:
                raise Problem("OFFLINE", "Core connection failed") from exc
            if stream and response.is_success:

                async def body():
                    try:
                        async for chunk in response.aiter_bytes():
                            yield chunk
                    except httpx.HTTPError:
                        return
                    finally:
                        await response.aclose()

                return StreamingResponse(
                    body(),
                    media_type="text/event-stream",
                    headers={"Cache-Control": "no-cache"},
                    background=BackgroundTask(response.aclose),
                )
            return Response(
                await response.aread(),
                status_code=response.status_code,
                media_type=response.headers.get("content-type", "application/json"),
                headers={k: v for k, v in response.headers.items() if k == "content-disposition"},
            )

        @app.post("/v1/agents")
        async def add_agent(spec: AgentSpec):
            return await service.add_agent(spec)

        @app.patch("/v1/agents/{name}")
        async def update_agent(name: Name, patch_obj: AgentUpdate):
            return await service.update_agent(name, patch_obj)

        @app.delete("/v1/agents/{name}")
        async def delete_agent(name: Name):
            return await service.remove_agent(name)

        @app.post("/v1/agents/{name}/{action}")
        async def control(name: Name, action: Name):
            return await service.control(name, action)

        @app.get("/a2a/{node}/{name}/.well-known/agent-card.json")
        async def agent_card(node: Name, name: Name):
            for agent in await service.discover():
                if node_of(agent["uri"]) == node and name_of(agent["uri"]) == name:
                    return agent["card"]
            raise Problem("AGENT_NOT_FOUND", name)

        @app.post("/a2a/{node}/{name}")
        async def agent_rpc(node: Name, name: Name, body: dict):
            return await rpc(body, f"mosaic://{node}/{name}")

        app.add_api_route("/v1/{resource:path}", core_proxy, methods=["GET", "POST"])
        dist = Path(__file__).parent / "static"
        if not dist.is_dir():
            app.add_api_route("/v1/{resource:path}", core_proxy, methods=["GET", "POST"])
        dist = Path(__file__).resolve().parents[1] / "mosaic-gui" / "dist"
        if (dist / "index.html").is_file():
            app.mount("/", StaticFiles(directory=dist, html=True), name="console")

    return app


def rpc_error(rid, status, message, code="RPC_ERROR"):
    return {
        "id": rid,
        "jsonrpc": "2.0",
        "error": {"code": status, "message": message, "data": {"code": code}},
    }
