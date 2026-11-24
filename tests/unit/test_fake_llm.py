import json

from fake_llm.server import build_app, reply_for


async def test_streams_a_reply_naming_the_model(aiohttp_client):
    client = await aiohttp_client(build_app())
    body = {"model": "agent-b", "stream": True,
            "messages": [{"role": "system", "content": "x"},
                         {"role": "user", "content": [{"type": "text", "text": "bonjour"}]}]}
    resp = await client.post("/v1/chat/completions", json=body)
    chunks = [json.loads(line[6:]) for line in (await resp.text()).splitlines()
              if line.startswith("data: ") and line != "data: [DONE]"]
    text = "".join(c["choices"][0]["delta"].get("content") or "" for c in chunks)
    assert text == "[agent-b] reçu : bonjour"
    assert chunks[-1]["choices"][0]["finish_reason"] == "stop"


async def test_non_streaming_and_models(aiohttp_client):
    client = await aiohttp_client(build_app())
    resp = await client.post("/v1/chat/completions",
                             json={"model": "agent-a", "messages": [{"role": "user", "content": "yo"}]})
    assert (await resp.json())["choices"][0]["message"]["content"] == "[agent-a] reçu : yo"
    assert (await client.get("/v1/models")).status == 200


def test_echo_ignores_notes_hermes_injects_into_the_user_turn():
    text = ("[System note: The previous turn was interrupted.]\n\nbonjour\n\n"
            "[System note: This is the user's very first message ever.\nMore.]")
    body = {"model": "agent-a", "messages": [{"role": "user", "content": text}]}
    assert reply_for(body) == "[agent-a] reçu : bonjour"


def test_echo_of_a_cron_run_is_the_job_prompt():
    text = ("[IMPORTANT: You are running as a scheduled cron job. DELIVERY: ...]\n\n"
            "[CURRENT RUN TIME: Tuesday, 2026-11-24 18:44 UTC]\n\nDis bonjour")
    body = {"model": "agent-a", "messages": [{"role": "user", "content": text}]}
    assert reply_for(body) == "[agent-a] reçu : Dis bonjour"
