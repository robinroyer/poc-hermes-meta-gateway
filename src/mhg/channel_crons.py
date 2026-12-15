"""Owner-only cron management from the channel UI, for the signed-in user.

Listing reads the gateway's catalogue and never wakes the agent; adding or deleting goes
through the agent's own Hermes jobs API, so the agent is woken first."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from dataclasses import asdict
from typing import TypeVar

import aiohttp
from aiohttp import web

from mhg.auth import USER
from mhg.channel import authorize_owner
from mhg.chronos import ChronosNas, cron_view
from mhg.hermes_jobs import HermesJobsClient, HermesJobsError
from mhg.http_guards import json_error, read_json_object, require_json_content_type, string_fields
from mhg.lifecycle import Lifecycle
from mhg.registry import AgentRuntime, Registry, State

JOB_ID = re.compile(r"[a-f0-9]{12}")
T = TypeVar("T")
# Hermes refusing our API key is the gateway's misconfiguration, not the user's mistake.
HERMES_AUTH_REFUSALS = {401, 403}


class ChannelCrons:
    def __init__(
        self, registry: Registry, lifecycle: Lifecycle, chronos: ChronosNas,
        jobs: HermesJobsClient | None,
    ) -> None:
        self._registry = registry
        self._lifecycle = lifecycle
        self._chronos = chronos
        self._jobs = jobs

    def add_routes(self, app: web.Application) -> None:
        app.router.add_get("/api/channel/crons", self._list)
        app.router.add_post("/api/channel/crons", self._add)
        app.router.add_delete("/api/channel/crons/{job_id}", self._delete)

    async def _list(self, request: web.Request) -> web.Response:
        agent = self._owned_agent(request, "cron.list")
        return web.json_response({"crons": [cron_view(job) for job in self._chronos.armed_for(agent.id)]})

    async def _add(self, request: web.Request) -> web.Response:
        body = await read_json_object(request)
        fields = string_fields(body, "bot_id", "name", "schedule", "prompt")
        if not all(fields):
            raise json_error(web.HTTPBadRequest, "fields must not be empty")
        bot_id, name, schedule, prompt = fields
        user_id = request[USER]
        agent = authorize_owner(self._registry, bot_id, user_id, "cron.add")
        jobs = self._require_jobs()
        meta = await self._with_running_agent(agent, "cron add", lambda: jobs.create(
            agent, name=name, schedule=schedule, prompt=prompt, deliver=f"telegram:{user_id}"))
        self._chronos.remember_meta(agent.id, meta)
        self._registry.log(agent.id, "channel.cron.add",
                           f"{user_id} added {meta.name} ({meta.schedule}) → {meta.job_id}")
        return web.json_response({"cron": self._view_of(agent, meta)}, status=201)

    async def _delete(self, request: web.Request) -> web.Response:
        agent = self._owned_agent(request, "cron.delete")
        require_json_content_type(request)
        job_id = request.match_info["job_id"]
        if not JOB_ID.fullmatch(job_id):
            raise json_error(web.HTTPBadRequest, "invalid job id")
        jobs = self._require_jobs()
        if job_id not in {job.job_id for job in self._chronos.armed_for(agent.id)}:
            raise json_error(web.HTTPNotFound, f"unknown cron {job_id}")
        await self._with_running_agent(agent, "cron delete", lambda: jobs.delete(agent, job_id))
        self._chronos.forget(agent.id, job_id)
        self._registry.log(agent.id, "channel.cron.delete", f"{request[USER]} deleted {job_id}")
        return web.json_response({"deleted": job_id})

    def _owned_agent(self, request: web.Request, action: str) -> AgentRuntime:
        if "bot_id" not in request.query:
            raise json_error(web.HTTPBadRequest, "missing bot_id")
        return authorize_owner(self._registry, request.query["bot_id"], request[USER], action)

    def _require_jobs(self) -> HermesJobsClient:
        if self._jobs is None:
            raise json_error(web.HTTPServiceUnavailable, "API cron de Hermes indisponible")
        return self._jobs

    def _view_of(self, agent: AgentRuntime, meta) -> dict:
        armed = next((job for job in self._chronos.armed_for(agent.id) if job.job_id == meta.job_id), None)
        if armed:
            return cron_view(armed)
        return {**asdict(meta), "fire_at": None, "last_fire_at": None, "last_status": None}

    async def _with_running_agent(
        self, agent: AgentRuntime, reason: str, call: Callable[[], Awaitable[T]]
    ) -> T:
        self._lifecycle.ensure_awake(agent, reason)
        if not await self._registry.wait_for_state(agent, State.RUNNING, self._lifecycle.wake_timeout_s):
            self._registry.log(agent.id, "error", f"{reason}: agent not running in time")
            raise json_error(web.HTTPGatewayTimeout, "l'agent ne s'est pas réveillé à temps")
        try:
            return await call()
        except HermesJobsError as exc:
            self._registry.log(agent.id, "error", f"{reason}: Hermes answered {exc.status}: {exc}")
            rejected = 400 <= exc.status < 500 and exc.status not in HERMES_AUTH_REFUSALS
            raise json_error(web.HTTPBadRequest if rejected else web.HTTPBadGateway, str(exc)) from exc
        except (aiohttp.ClientError, TimeoutError) as exc:
            self._registry.log(agent.id, "error", f"{reason}: Hermes unreachable: {exc!r}")
            raise json_error(web.HTTPBadGateway, "Hermes injoignable") from exc
