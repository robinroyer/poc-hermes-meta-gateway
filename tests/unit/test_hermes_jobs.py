from collections.abc import Callable

import aiohttp
import pytest
from aiohttp import web

from mhg.config import AgentConfig
from mhg.hermes_jobs import CronMeta, HermesJobsClient, HermesJobsError
from mhg.registry import AgentRuntime

API_KEY = "api-key-a"
JOB = {"id": "abc123def456", "name": "Daily", "prompt": "say hi", "deliver": "origin",
       "schedule": {"kind": "cron", "expr": "0 9 * * *"}, "schedule_display": "0 9 * * *",
       "next_run_at": "2026-01-01T09:00:00+00:00"}


class FakeHermesApi:
    def __init__(self):
        self.created: list[dict] = []
        self.create_response = web.json_response({"job": JOB})
        self.known_ids = {JOB["id"]}
        self.raw_paths: list[str] = []
        self.raw_response: Callable[[], web.Response] | None = None

    def authorised(self, request: web.Request) -> bool:
        return request.headers.get("Authorization") == f"Bearer {API_KEY}"

    async def create(self, request):
        if not self.authorised(request):
            return web.json_response({"error": {"message": "bad key"}}, status=401)
        self.created.append(await request.json())
        return self.create_response

    async def get(self, request):
        self.raw_paths.append(request.raw_path)
        if self.raw_response:
            return self.raw_response()
        if not self.authorised(request):
            return web.json_response({"error": {"message": "bad key"}}, status=401)
        if request.match_info["job_id"] not in self.known_ids:
            return web.json_response({"error": "Job not found"}, status=404)
        return web.json_response({"job": JOB})

    async def delete(self, request):
        if self.raw_response:
            return self.raw_response()
        if request.match_info["job_id"] not in self.known_ids:
            return web.json_response({"error": "Job not found"}, status=404)
        self.known_ids.discard(request.match_info["job_id"])
        return web.json_response({"ok": True})


@pytest.fixture
async def hermes(aiohttp_server):
    api = FakeHermesApi()
    app = web.Application()
    app.router.add_post("/api/jobs", api.create)
    app.router.add_get("/api/jobs/{job_id}", api.get)
    app.router.add_delete("/api/jobs/{job_id}", api.delete)
    server = await aiohttp_server(app)
    return api, AgentRuntime(AgentConfig("agent-a", "bot-a", "alice", server.port))


@pytest.fixture
async def client(hermes):
    async with aiohttp.ClientSession() as session:
        yield HermesJobsClient(lambda: session, lambda agent_id: API_KEY, timeout_s=2)


EXPECTED_META = CronMeta("abc123def456", "Daily", "0 9 * * *", "say hi", "origin")


async def test_create_posts_the_job_and_returns_its_meta(hermes, client):
    api, agent = hermes
    meta = await client.create(agent, name="Daily", schedule="every day at 9", prompt="say hi",
                               deliver="origin")
    assert meta == EXPECTED_META
    assert api.created == [{"name": "Daily", "schedule": "every day at 9", "prompt": "say hi",
                            "deliver": "origin"}]


async def test_get_returns_meta_and_none_for_an_unknown_job(hermes, client):
    _, agent = hermes
    assert await client.get(agent, JOB["id"]) == EXPECTED_META
    assert await client.get(agent, "000000000000") is None


async def test_delete_reports_whether_the_job_existed(hermes, client):
    _, agent = hermes
    assert await client.delete(agent, JOB["id"]) is True
    assert await client.delete(agent, JOB["id"]) is False


async def test_a_wrong_api_key_raises_with_the_nested_hermes_message(hermes):
    _, agent = hermes
    async with aiohttp.ClientSession() as session:
        wrong = HermesJobsClient(lambda: session, lambda agent_id: "nope")
        with pytest.raises(HermesJobsError) as caught:
            await wrong.get(agent, JOB["id"])
    assert caught.value.status == 401 and "bad key" in str(caught.value)


async def test_a_rejected_create_carries_the_status_and_error_text(hermes, client):
    api, agent = hermes
    api.create_response = web.json_response({"error": "Name is required"}, status=400)
    with pytest.raises(HermesJobsError) as caught:
        await client.create(agent, name="", schedule="x", prompt="", deliver="local")
    assert (caught.value.status, str(caught.value)) == (400, "Name is required")


async def test_a_schedule_without_display_falls_back_to_the_raw_value(hermes, client):
    api, agent = hermes
    bare = {key: value for key, value in JOB.items() if key != "schedule_display"}
    api.create_response = web.json_response({"job": {**bare, "schedule": "0 9 * * *"}})
    meta = await client.create(agent, name="Daily", schedule="x", prompt="p", deliver="local")
    assert meta.schedule == "0 9 * * *"


async def test_job_ids_are_quoted_into_the_url_path(hermes, client):
    api, agent = hermes
    assert await client.get(agent, "../x?y") is None
    assert api.raw_paths == ["/api/jobs/..%2Fx%3Fy"]


async def test_a_non_json_404_means_unknown_job(hermes, client):
    api, agent = hermes
    api.raw_response = lambda: web.Response(text="<html>not found</html>", status=404)
    assert await client.get(agent, JOB["id"]) is None
    assert await client.delete(agent, JOB["id"]) is False


async def test_a_non_json_error_body_becomes_the_error_text(hermes, client):
    api, agent = hermes
    api.raw_response = lambda: web.Response(text="upstream exploded", status=502)
    with pytest.raises(HermesJobsError) as caught:
        await client.get(agent, JOB["id"])
    assert (caught.value.status, str(caught.value)) == (502, "upstream exploded")


@pytest.mark.parametrize("response", [
    web.Response(text="<html>hello</html>"),
    web.json_response({"unexpected": True}),
    web.json_response({"job": {"name": "no id"}}),
])
async def test_an_unexpected_success_body_is_an_error_not_a_crash(hermes, client, response):
    api, agent = hermes
    api.create_response = response
    with pytest.raises(HermesJobsError) as caught:
        await client.create(agent, name="n", schedule="s", prompt="p", deliver="local")
    assert caught.value.status == 502 and "unexpected" in str(caught.value)


async def test_a_non_json_success_on_delete_still_counts_as_deleted(hermes, client):
    api, agent = hermes
    api.raw_response = lambda: web.Response(text="deleted")
    assert await client.delete(agent, JOB["id"]) is True
