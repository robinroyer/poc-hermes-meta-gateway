"""Admin view: every agent with its lifecycle state, machine status, buffer and crons."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path

from aiohttp import web

from mhg.chronos import ArmedJob, cron_view
from mhg.http_guards import require_json_content_type
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineDriver
from mhg.registry import AgentRuntime, Registry
from mhg.relay import RelayHub

PAGE = Path(__file__).parent / "web" / "admin.html"


def add_admin_routes(
    app: web.Application,
    registry: Registry,
    lifecycle: Lifecycle,
    relay: RelayHub,
    driver: MachineDriver,
    all_jobs: Callable[[], Sequence[ArmedJob]],
) -> None:
    async def agent_row(agent: AgentRuntime) -> dict:
        return {
            "id": agent.id,
            "bot_id": agent.config.bot_id,
            "owner": agent.config.owner,
            "state": str(agent.state),
            "machine": str(await driver.status(agent.id)),
            "connected": relay.is_connected(agent.id),
            "buffered": len(agent.buffer),
            "last_activity": agent.last_activity,
        }

    def cron_row(job: ArmedJob) -> dict:
        agent = registry.get(job.agent_id)
        return {"agent_id": agent.id, "owner": agent.config.owner, "bot_id": agent.config.bot_id,
                **cron_view(job)}

    async def state(_: web.Request) -> web.Response:
        agents = [await agent_row(agent) for agent in registry.all()]
        events = [vars(e) for e in reversed(registry.events)]
        crons = [cron_row(job) for job in all_jobs()]
        return web.json_response({"agents": agents, "crons": crons, "events": events})

    async def wake(request: web.Request) -> web.Response:
        require_json_content_type(request)
        agent = registry.find(request.match_info["agent_id"])
        if agent is None:
            raise web.HTTPNotFound()
        lifecycle.ensure_awake(agent, "admin")
        return web.json_response({"state": str(agent.state)}, status=202)

    async def admin_page(_: web.Request) -> web.Response:
        return web.FileResponse(PAGE)

    async def redirect_to_admin(_: web.Request) -> web.Response:
        raise web.HTTPFound("/admin")

    app.router.add_get("/api/admin/state", state)
    app.router.add_post("/api/admin/agents/{agent_id}/wake", wake)
    app.router.add_get("/admin", admin_page)
    app.router.add_get("/", redirect_to_admin)
