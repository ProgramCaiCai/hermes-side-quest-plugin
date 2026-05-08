import asyncio
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from gateway.config import Platform
from gateway.session import SessionSource, build_session_key


PLUGIN_ROOT = Path(__file__).resolve().parents[1]


def load_plugin_module():
    spec = importlib.util.spec_from_file_location(
        "side_quest_plugin_under_test",
        PLUGIN_ROOT / "__init__.py",
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class FakeContext:
    def __init__(self):
        self.commands = {}
        self.hooks = {}

    def register_command(self, name, handler, description="", args_hint=""):
        self.commands[name] = {
            "handler": handler,
            "description": description,
            "args_hint": args_hint,
        }

    def register_hook(self, name, handler):
        self.hooks[name] = handler


def make_event(text="/side Continue"):
    event_source = SessionSource(
        platform=Platform.TELEGRAM,
        user_id="12345",
        chat_id="67890",
        user_name="tester",
    )

    class Event:
        source = event_source
        message_id = "m1"
        text = ""

        def get_command(self):
            return self.text.split()[0].lstrip("/")

        def get_command_args(self):
            parts = self.text.split(maxsplit=1)
            return parts[1] if len(parts) > 1 else ""

    event = Event()
    event.text = text
    return event


@pytest.fixture
def session_db(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / ".hermes"))
    os.makedirs(tmp_path / ".hermes", exist_ok=True)
    from hermes_state import SessionDB

    db = SessionDB(db_path=tmp_path / ".hermes" / "sessions.db")
    yield db
    db.close()


def make_runner(session_db):
    from gateway.run import GatewayRunner

    runner = object.__new__(GatewayRunner)
    runner.adapters = {}
    runner._session_db = session_db
    runner._running_agents = {}
    runner._background_tasks = set()
    runner.config = {"model": {"default": "anthropic/claude-sonnet-4.6"}}
    runner._session_key_for_source = MagicMock(side_effect=build_session_key)

    parent_id = "20260501_100000_parent"
    session_db.create_session(
        session_id=parent_id,
        source="telegram",
        model="anthropic/claude-sonnet-4.6",
    )
    session_db.set_session_title(parent_id, "Parent")

    history = [
        {"role": "user", "content": "hello"},
        {"role": "assistant", "content": "hi"},
    ]

    store = MagicMock()
    store.get_or_create_session.return_value = SimpleNamespace(
        session_id=parent_id,
        session_key=build_session_key(make_event().source),
    )
    store.load_transcript.return_value = history
    store.append_to_transcript.side_effect = lambda session_id, message: session_db.append_message(
        session_id=session_id,
        role=message["role"],
        content=message.get("content"),
    )
    runner.session_store = store
    return runner, parent_id, history


def child_sessions(session_db, parent_id):
    cursor = session_db._conn.execute(
        "SELECT id FROM sessions WHERE parent_session_id = ?",
        (parent_id,),
    )
    return [row["id"] for row in cursor.fetchall()]


def test_register_exposes_side_command():
    plugin = load_plugin_module()
    ctx = FakeContext()

    plugin.register(ctx)

    assert "side" in ctx.commands
    assert ctx.commands["side"]["args_hint"] == "<prompt>"


@pytest.mark.asyncio
async def test_registered_command_bridges_to_gateway_event(session_db):
    plugin = load_plugin_module()
    ctx = FakeContext()
    plugin.register(ctx)
    runner, _parent_id, _history = make_runner(session_db)
    event = make_event("/side Continue")

    plugin._remember_gateway_event(event=event, gateway=runner, session_store=runner.session_store)
    with patch("asyncio.create_task", side_effect=lambda coro: coro.close() or MagicMock()):
        result = ctx.commands["side"]["handler"]("Continue")
        if asyncio.iscoroutine(result):
            result = await result

    assert "Side task started" in result


@pytest.mark.asyncio
async def test_spawn_clones_session_without_switching(session_db):
    plugin = load_plugin_module()
    plugin._install_gateway_patch()
    runner, parent_id, history = make_runner(session_db)

    created = []

    def capture_task(coro):
        coro.close()
        task = MagicMock()
        created.append(task)
        return task

    with patch("asyncio.create_task", side_effect=capture_task):
        result = await runner._handle_spawn_command(make_event("/side Continue"))

    children = child_sessions(session_db, parent_id)
    assert len(children) == 1
    assert session_db.get_session(children[0])["parent_session_id"] == parent_id
    assert session_db.get_messages_as_conversation(children[0]) == history
    runner.session_store.switch_session.assert_not_called()
    assert "Side task started" in result
    assert parent_id in result
    assert children[0] in result
    assert len(created) == 1


@pytest.mark.asyncio
async def test_busy_handler_intercepts_spawn_even_when_agent_running(session_db):
    plugin = load_plugin_module()
    plugin._install_gateway_patch()
    runner, _parent_id, _history = make_runner(session_db)
    adapter = MagicMock()
    adapter._send_with_retry = MagicMock()
    adapter._send_with_retry.return_value = asyncio.Future()
    adapter._send_with_retry.return_value.set_result(SimpleNamespace(success=True))
    runner.adapters[Platform.TELEGRAM] = adapter
    runner._is_user_authorized = MagicMock(return_value=True)
    runner._handle_spawn_command = MagicMock()
    runner._handle_spawn_command.return_value = asyncio.Future()
    runner._handle_spawn_command.return_value.set_result("side handled")
    session_key = build_session_key(make_event().source)
    runner._running_agents[session_key] = object()

    handled = await runner._handle_active_session_busy_message(make_event("/side Continue"), session_key)

    assert handled is True
    runner._handle_spawn_command.assert_called_once()
    adapter._send_with_retry.assert_called_once()
    assert adapter._send_with_retry.call_args.kwargs["content"] == "side handled"


@pytest.mark.asyncio
async def test_delivery_success_marks_outbox_delivered(session_db):
    plugin = load_plugin_module()
    runner, parent_id, _history = make_runner(session_db)
    event = make_event("/side Continue")

    async def send_with_retry(**_kwargs):
        return SimpleNamespace(success=True, message_id="msg-123")

    adapter = SimpleNamespace(_send_with_retry=send_with_retry)

    await plugin._deliver_spawn_result(
        runner,
        adapter,
        event.source,
        "Side task complete\nresult body",
        parent_session_id=parent_id,
        task_id="side_test",
        child_session_id="child_test",
        delivery_id="side_test_final",
    )

    outbox_path = Path(os.environ["HERMES_HOME"]) / "side-quest-outbox" / "side_test_final.json"
    record = json.loads(outbox_path.read_text())
    assert record["state"] == "delivered"
    assert record["message_id"] == "msg-123"
    assert record["task_id"] == "side_test"
    assert record["child_session_id"] == "child_test"


@pytest.mark.asyncio
async def test_delivery_failure_persists_outbox_and_schedules_retry(session_db):
    plugin = load_plugin_module()
    runner, parent_id, _history = make_runner(session_db)
    event = make_event("/side Continue")

    async def send_with_retry(**_kwargs):
        return SimpleNamespace(success=False, error="httpx.ConnectError: ", retryable=True)

    adapter = SimpleNamespace(_send_with_retry=send_with_retry)

    def capture_retry_task(coro):
        coro.close()
        return MagicMock()

    with patch("asyncio.create_task", side_effect=capture_retry_task) as create_task:
        await plugin._deliver_spawn_result(
            runner,
            adapter,
            event.source,
            "Side task complete\nresult body",
            parent_session_id=parent_id,
            task_id="side_test",
            child_session_id="child_test",
            delivery_id="side_test_final",
        )

    outbox_path = Path(os.environ["HERMES_HOME"]) / "side-quest-outbox" / "side_test_final.json"
    record = json.loads(outbox_path.read_text())
    assert record["state"] == "pending"
    assert record["retryable"] is True
    assert record["last_error"] == "httpx.ConnectError: "
    assert record["attempts"] == 1
    assert record["content"] == "Side task complete\nresult body"
    create_task.assert_called_once()

    messages = session_db.get_messages_as_conversation(parent_id)
    assert any("Side task complete" in msg["content"] for msg in messages)
    assert any("Side result delivery to chat failed" in msg["content"] for msg in messages)
    assert any(str(outbox_path) in msg["content"] for msg in messages)


def test_any_gateway_event_schedules_pending_outbox_drain(session_db):
    plugin = load_plugin_module()
    runner, parent_id, _history = make_runner(session_db)
    event = make_event("hello")
    runner.adapters[Platform.TELEGRAM] = SimpleNamespace(_send_with_retry=MagicMock())
    plugin._upsert_delivery_record(
        delivery_id="side_test_final",
        source=event.source,
        content="Side task complete\nresult body",
        metadata=None,
        parent_session_id=parent_id,
        task_id="side_test",
        child_session_id="child_test",
        state="pending",
        retryable=True,
    )

    def capture_retry_task(coro):
        coro.close()
        return MagicMock()

    with patch("asyncio.create_task", side_effect=capture_retry_task) as create_task:
        plugin._remember_gateway_event(event=event, gateway=runner)

    create_task.assert_called_once()
