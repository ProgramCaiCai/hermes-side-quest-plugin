"""Gateway /side plugin for Hermes Agent.

This plugin targets current upstream Hermes. It registers /side for gateway
menus and patches GatewayRunner so the command can access the active
MessageEvent, session store, and running-agent snapshot.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_PATCHED = False
_RUNNER_BY_SESSION_KEY: dict[str, Any] = {}
_DRAINING_DELIVERY_IDS: set[str] = set()
_MAX_REMEMBERED_EVENTS = 64
_OUTBOX_DIRNAME = "side-quest-outbox"
_RETRY_DELAYS_SECONDS = (30, 120, 300, 900)


def register(ctx) -> None:
    """Register the /side command and install the gateway runtime patch."""
    ctx.register_command(
        "side",
        handler=_handle_non_gateway_spawn,
        description="Clone the current gateway session and run a child task in the background.",
        args_hint="<prompt>",
    )
    ctx.register_hook("pre_gateway_dispatch", _remember_gateway_event)
    _install_gateway_patch()


def _handle_non_gateway_spawn(raw_args: str) -> str:
    """Bridge plugin command dispatch back to the active GatewayRunner."""
    event, runner = _pop_remembered_spawn(raw_args)
    if event is not None and runner is not None:
        return runner._handle_spawn_command(event)
    return _gateway_only_message()


def _install_gateway_patch() -> None:
    """Patch GatewayRunner with /side support for official current Hermes."""
    global _PATCHED
    if _PATCHED:
        return

    try:
        from gateway.run import GatewayRunner
    except Exception as exc:  # pragma: no cover - import-time environment issue
        logger.debug("side-quest: GatewayRunner unavailable: %s", exc)
        return

    original_busy_handler = getattr(GatewayRunner, "_handle_active_session_busy_message", None)
    if original_busy_handler is None:
        logger.warning("side-quest: GatewayRunner._handle_active_session_busy_message not found")
        return

    async def _handle_active_session_busy_message_with_spawn(self, event, session_key: str):
        if _event_command(event) == "side":
            if not self._is_user_authorized(event.source):
                logger.warning(
                    "side-quest: dropping unauthorized /side in active session user=%s platform=%s session=%s",
                    event.source.user_id,
                    event.source.platform.value if event.source.platform else "unknown",
                    session_key,
                )
                return True
            adapter = self.adapters.get(event.source.platform)
            if not adapter:
                return False
            response = await self._handle_spawn_command(event)
            thread_meta = {"thread_id": event.source.thread_id} if event.source.thread_id else None
            if response:
                await adapter._send_with_retry(
                    chat_id=event.source.chat_id,
                    content=response,
                    reply_to=event.message_id,
                    metadata=thread_meta,
                )
            return True
        return await original_busy_handler(self, event, session_key)

    GatewayRunner._handle_spawn_command = _handle_spawn_command
    GatewayRunner._persist_spawn_result_to_parent = _persist_spawn_result_to_parent
    GatewayRunner._deliver_spawn_result = _deliver_spawn_result
    GatewayRunner._run_spawn_task = _run_spawn_task
    GatewayRunner._handle_active_session_busy_message = _handle_active_session_busy_message_with_spawn
    GatewayRunner._spawn_session_plugin_patched = True
    _PATCHED = True


def _remember_gateway_event(event=None, gateway=None, **_kwargs) -> None:
    if event is None or gateway is None:
        return None
    _schedule_pending_outbox_drain(gateway, event.source)
    if _event_command(event) != "side":
        return None
    try:
        session_key = gateway._session_key_for_source(event.source)
    except Exception:
        session_key = _fallback_session_key(event.source)
    _RUNNER_BY_SESSION_KEY[session_key] = (event, gateway)
    while len(_RUNNER_BY_SESSION_KEY) > _MAX_REMEMBERED_EVENTS:
        oldest = next(iter(_RUNNER_BY_SESSION_KEY))
        _RUNNER_BY_SESSION_KEY.pop(oldest, None)
    return None


def _pop_remembered_spawn(raw_args: str) -> tuple[Any | None, Any | None]:
    for session_key, (event, runner) in reversed(list(_RUNNER_BY_SESSION_KEY.items())):
        try:
            if _event_command(event) == "side" and event.get_command_args().strip() == raw_args.strip():
                _RUNNER_BY_SESSION_KEY.pop(session_key, None)
                return event, runner
        except Exception:
            _RUNNER_BY_SESSION_KEY.pop(session_key, None)
    return None, None


def _fallback_session_key(source) -> str:
    return ":".join(
        str(part or "")
        for part in (
            getattr(getattr(source, "platform", None), "value", None),
            getattr(source, "chat_id", ""),
            getattr(source, "thread_id", ""),
            getattr(source, "user_id", ""),
        )
    )


def _gateway_only_message() -> str:
    return (
        "/side is a gateway session command. Restart the Hermes gateway after "
        "enabling the side-quest plugin, then use `/side <prompt>` from a "
        "messaging platform."
    )


def _event_command(event) -> str:
    try:
        command = event.get_command()
    except Exception:
        command = None
    return str(command or "").strip().lower().lstrip("/").replace("_", "-")


async def _handle_spawn_command(self, event) -> str:
    """Handle /side <prompt> by cloning the current session and running child work."""
    prompt = event.get_command_args().strip()
    if not prompt:
        return (
            "Usage: /side <prompt>\n"
            "Example: /side Continue this research in the background\n\n"
            "Clones the current session, keeps you here, and runs the prompt in the child session."
        )

    if not getattr(self, "_session_db", None):
        return "Session database not available."

    source = event.source
    current_entry = self.session_store.get_or_create_session(source)
    session_key = self._session_key_for_source(source)
    running_agent = getattr(self, "_running_agents", {}).get(session_key)
    history = []
    if running_agent is not None and not _is_pending_agent_sentinel(running_agent):
        history = list(getattr(running_agent, "_session_messages", []) or [])
    if not history:
        history = self.session_store.load_transcript(current_entry.session_id)
    if not history:
        return "No conversation to clone from -- send a message first."

    now = datetime.now()
    task_id = f"side_{now.strftime('%H%M%S')}_{os.urandom(3).hex()}"
    child_session_id = f"{now.strftime('%Y%m%d_%H%M%S')}_{os.urandom(3).hex()}"
    current_title = self._session_db.get_session_title(current_entry.session_id)
    child_title = self._session_db.get_next_title_in_lineage(current_title or "side")

    try:
        self._session_db.create_session(
            session_id=child_session_id,
            source=source.platform.value if source.platform else "gateway",
            model=(self.config.get("model", {}) or {}).get("default")
            if isinstance(self.config, dict)
            else None,
            user_id=source.user_id,
            parent_session_id=current_entry.session_id,
        )
        self._session_db.set_session_title(child_session_id, child_title)
        for message in history:
            self.session_store.append_to_transcript(child_session_id, message)
    except Exception as exc:
        logger.exception("side-quest: failed to create child session")
        return f"Failed to create side session: {exc}"

    task = asyncio.create_task(
        self._run_spawn_task(
            prompt,
            source,
            task_id,
            child_session_id,
            history,
            parent_session_id=current_entry.session_id,
        )
    )
    self._background_tasks.add(task)
    task.add_done_callback(self._background_tasks.discard)

    preview = _preview(prompt)
    return (
        f'Side task started: "{preview}"\n'
        f"Task ID: {task_id}\n"
        f"Parent session: {current_entry.session_id}\n"
        f"Child session: {child_session_id}\n"
        "You stay on the current session -- results will appear here when done."
    )


def _is_pending_agent_sentinel(value: Any) -> bool:
    try:
        from gateway import run as gateway_run

        return value is getattr(gateway_run, "_AGENT_PENDING_SENTINEL", object())
    except Exception:
        return False


def _persist_spawn_result_to_parent(self, parent_session_id: str | None, content: str) -> None:
    if not parent_session_id or not content:
        return
    try:
        self.session_store.append_to_transcript(
            parent_session_id,
            {
                "role": "assistant",
                "content": content,
                "timestamp": datetime.now().isoformat(),
                "mirror": True,
                "mirror_source": "side",
            },
        )
    except Exception as exc:
        logger.debug(
            "side-quest: failed to persist result to parent %s: %s",
            parent_session_id,
            exc,
        )


def _hermes_home() -> Path:
    try:
        from hermes_constants import get_hermes_home

        return Path(get_hermes_home())
    except Exception:
        return Path(os.environ.get("HERMES_HOME", "~/.hermes")).expanduser()


def _outbox_dir() -> Path:
    path = _hermes_home() / _OUTBOX_DIRNAME
    path.mkdir(parents=True, exist_ok=True)
    return path


def _safe_delivery_id(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in {"-", "_"} else "_" for ch in value)[:120]


def _delivery_record_path(delivery_id: str) -> Path:
    return _outbox_dir() / f"{_safe_delivery_id(delivery_id)}.json"


def _read_delivery_record(delivery_id: str) -> dict[str, Any]:
    path = _delivery_record_path(delivery_id)
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except Exception as exc:
        logger.warning("side-quest: failed to read delivery outbox %s: %s", path, exc)
        return {}


def _write_delivery_record(delivery_id: str, record: dict[str, Any]) -> Path:
    path = _delivery_record_path(delivery_id)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(record, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    tmp.replace(path)
    return path


def _source_platform_value(source) -> str:
    platform = getattr(source, "platform", None)
    return getattr(platform, "value", None) or str(platform or "")


def _upsert_delivery_record(
    *,
    delivery_id: str,
    source,
    content: str,
    metadata: dict | None,
    parent_session_id: str | None,
    task_id: str | None,
    child_session_id: str | None,
    state: str,
    error: str | None = None,
    message_id: str | None = None,
    retryable: bool | None = None,
) -> Path:
    now = datetime.now().isoformat()
    record = _read_delivery_record(delivery_id)
    attempts = int(record.get("attempts") or 0)
    if state in {"pending", "failed"} and error:
        attempts += 1
    record.update(
        {
            "id": delivery_id,
            "state": state,
            "task_id": task_id,
            "child_session_id": child_session_id,
            "parent_session_id": parent_session_id,
            "platform": _source_platform_value(source),
            "chat_id": getattr(source, "chat_id", None),
            "thread_id": getattr(source, "thread_id", None),
            "content": content,
            "metadata": metadata,
            "updated_at": now,
            "attempts": attempts,
            "last_error": error,
            "retryable": retryable,
        }
    )
    record.setdefault("created_at", now)
    if message_id:
        record["message_id"] = message_id
    if state == "delivered":
        record["delivered_at"] = now
    return _write_delivery_record(delivery_id, record)


def _is_retryable_send_failure(adapter, result, error_detail: str) -> bool:
    if bool(getattr(result, "retryable", False)):
        return True
    is_retryable = getattr(adapter, "_is_retryable_error", None)
    if callable(is_retryable):
        try:
            return bool(is_retryable(error_detail))
        except Exception:
            return False
    lowered = error_detail.lower()
    return any(
        token in lowered
        for token in (
            "connecterror",
            "connectionerror",
            "connectionreset",
            "connecttimeout",
            "network",
            "broken pipe",
            "eoferror",
        )
    )


def _schedule_delivery_retry(self, adapter, source, delivery_id: str) -> None:
    task = asyncio.create_task(_retry_delivery_from_outbox(self, adapter, source, delivery_id))
    background_tasks = getattr(self, "_background_tasks", None)
    if isinstance(background_tasks, set):
        background_tasks.add(task)
        task.add_done_callback(background_tasks.discard)


def _schedule_pending_outbox_drain(gateway, source) -> None:
    adapter = getattr(gateway, "adapters", {}).get(getattr(source, "platform", None))
    if adapter is None:
        return
    platform = _source_platform_value(source)
    chat_id = getattr(source, "chat_id", None)
    thread_id = getattr(source, "thread_id", None)
    try:
        paths = list(_outbox_dir().glob("*.json"))
    except Exception:
        return
    for path in paths:
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        delivery_id = record.get("id")
        if not delivery_id or delivery_id in _DRAINING_DELIVERY_IDS:
            continue
        if record.get("state") != "pending" or not record.get("retryable", True):
            continue
        if record.get("platform") != platform or record.get("chat_id") != chat_id:
            continue
        if record.get("thread_id") and record.get("thread_id") != thread_id:
            continue
        _DRAINING_DELIVERY_IDS.add(delivery_id)
        task = asyncio.create_task(
            _retry_delivery_from_outbox(gateway, adapter, source, delivery_id, delays=(0, *_RETRY_DELAYS_SECONDS))
        )
        task.add_done_callback(lambda _task, _id=delivery_id: _DRAINING_DELIVERY_IDS.discard(_id))
        background_tasks = getattr(gateway, "_background_tasks", None)
        if isinstance(background_tasks, set):
            background_tasks.add(task)
            task.add_done_callback(background_tasks.discard)


async def _retry_delivery_from_outbox(self, adapter, source, delivery_id: str, delays=None) -> None:
    for delay in (delays or _RETRY_DELAYS_SECONDS):
        await asyncio.sleep(delay)
        record = _read_delivery_record(delivery_id)
        if not record or record.get("state") == "delivered":
            return
        content = record.get("content") or ""
        if not content:
            return
        metadata = record.get("metadata")
        send_with_retry = getattr(adapter, "_send_with_retry", None)
        if callable(send_with_retry):
            result = await send_with_retry(
                chat_id=record.get("chat_id") or getattr(source, "chat_id", None),
                content=content,
                metadata=metadata,
            )
        else:
            result = await adapter.send(
                chat_id=record.get("chat_id") or getattr(source, "chat_id", None),
                content=content,
                metadata=metadata,
            )
        if bool(getattr(result, "success", False)):
            _upsert_delivery_record(
                delivery_id=delivery_id,
                source=source,
                content=content,
                metadata=metadata,
                parent_session_id=record.get("parent_session_id"),
                task_id=record.get("task_id"),
                child_session_id=record.get("child_session_id"),
                state="delivered",
                message_id=getattr(result, "message_id", None),
                retryable=False,
            )
            logger.info("side-quest: recovered side result delivery id=%s", delivery_id)
            return
        error_detail = getattr(result, "error", None) or "unknown send failure"
        retryable = _is_retryable_send_failure(adapter, result, error_detail)
        _upsert_delivery_record(
            delivery_id=delivery_id,
            source=source,
            content=content,
            metadata=metadata,
            parent_session_id=record.get("parent_session_id"),
            task_id=record.get("task_id"),
            child_session_id=record.get("child_session_id"),
            state="pending" if retryable else "failed",
            error=error_detail,
            retryable=retryable,
        )
        if not retryable:
            return
    logger.error("side-quest: exhausted deferred delivery retries id=%s", delivery_id)


async def _deliver_spawn_result(
    self,
    adapter,
    source,
    content: str,
    *,
    metadata: dict | None = None,
    parent_session_id: str | None = None,
    task_id: str | None = None,
    child_session_id: str | None = None,
    delivery_id: str | None = None,
):
    delivery_id = delivery_id or f"{task_id or 'side'}_{os.urandom(3).hex()}"
    self._persist_spawn_result_to_parent(parent_session_id, content)
    _upsert_delivery_record(
        delivery_id=delivery_id,
        source=source,
        content=content,
        metadata=metadata,
        parent_session_id=parent_session_id,
        task_id=task_id,
        child_session_id=child_session_id,
        state="pending",
        retryable=True,
    )
    send_with_retry = getattr(adapter, "_send_with_retry", None)
    if callable(send_with_retry):
        result = await send_with_retry(
            chat_id=source.chat_id,
            content=content,
            metadata=metadata,
        )
    else:
        result = await adapter.send(
            chat_id=source.chat_id,
            content=content,
            metadata=metadata,
        )

    if bool(getattr(result, "success", False)):
        _upsert_delivery_record(
            delivery_id=delivery_id,
            source=source,
            content=content,
            metadata=metadata,
            parent_session_id=parent_session_id,
            task_id=task_id,
            child_session_id=child_session_id,
            state="delivered",
            message_id=getattr(result, "message_id", None),
            retryable=False,
        )
        return result

    error_detail = getattr(result, "error", None) or "unknown send failure"
    retryable = _is_retryable_send_failure(adapter, result, error_detail)
    logger.error(
        "side-quest: failed to deliver result chat=%s parent=%s id=%s retryable=%s: %s",
        source.chat_id,
        parent_session_id,
        delivery_id,
        retryable,
        error_detail,
    )
    outbox_path = _upsert_delivery_record(
        delivery_id=delivery_id,
        source=source,
        content=content,
        metadata=metadata,
        parent_session_id=parent_session_id,
        task_id=task_id,
        child_session_id=child_session_id,
        state="pending" if retryable else "failed",
        error=error_detail,
        retryable=retryable,
    )
    self._persist_spawn_result_to_parent(
        parent_session_id,
        f"Side result delivery to chat failed after retry: {error_detail}\nOutbox: {outbox_path}",
    )
    if retryable:
        _schedule_delivery_retry(self, adapter, source, delivery_id)
    return result


async def _run_spawn_task(
    self,
    prompt: str,
    source,
    task_id: str,
    child_session_id: str,
    history_snapshot: list[dict],
    parent_session_id: str | None = None,
) -> None:
    """Execute the child-session agent task and deliver the final result."""
    from gateway.run import _load_gateway_config, _platform_config_key
    from run_agent import AIAgent

    adapter = self.adapters.get(source.platform)
    if not adapter:
        logger.warning("side-quest: no adapter for platform %s", source.platform)
        return

    thread_metadata = {"thread_id": source.thread_id} if source.thread_id else None

    try:
        user_config = _load_gateway_config()
        model, runtime_kwargs = self._resolve_session_agent_runtime(
            source=source,
            user_config=user_config,
        )
        if not runtime_kwargs.get("api_key"):
            await self._deliver_spawn_result(
                adapter,
                source,
                f"Side task {task_id} failed: no provider credentials configured.",
                metadata=thread_metadata,
                parent_session_id=parent_session_id,
                task_id=task_id,
                child_session_id=child_session_id,
                delivery_id=f"{task_id}_credentials_failure",
            )
            return

        platform_key = _platform_config_key(source.platform)

        from hermes_cli.tools_config import _get_platform_tools

        enabled_toolsets = sorted(_get_platform_tools(user_config, platform_key))
        agent_cfg = user_config.get("agent") or {}
        disabled_toolsets = agent_cfg.get("disabled_toolsets") or None

        provider_routing = getattr(self, "_provider_routing", {})
        max_iterations = int(os.getenv("HERMES_MAX_ITERATIONS", "90"))
        reasoning_config = self._resolve_session_reasoning_config(source=source)
        self._reasoning_config = reasoning_config
        self._service_tier = self._load_service_tier()
        turn_route = self._resolve_turn_agent_config(prompt, model, runtime_kwargs)

        def run_sync():
            agent = AIAgent(
                model=turn_route["model"],
                **turn_route["runtime"],
                max_iterations=max_iterations,
                quiet_mode=True,
                verbose_logging=False,
                enabled_toolsets=enabled_toolsets,
                disabled_toolsets=disabled_toolsets,
                reasoning_config=reasoning_config,
                service_tier=self._service_tier,
                request_overrides=turn_route.get("request_overrides"),
                providers_allowed=provider_routing.get("only"),
                providers_ignored=provider_routing.get("ignore"),
                providers_order=provider_routing.get("order"),
                provider_sort=provider_routing.get("sort"),
                provider_require_parameters=provider_routing.get("require_parameters", False),
                provider_data_collection=provider_routing.get("data_collection"),
                session_id=child_session_id,
                platform=platform_key,
                user_id=source.user_id,
                user_name=source.user_name,
                chat_id=source.chat_id,
                chat_name=source.chat_name,
                chat_type=source.chat_type,
                thread_id=source.thread_id,
                session_db=self._session_db,
                fallback_model=self._fallback_model,
                pass_session_id=False,
            )
            try:
                return agent.run_conversation(
                    user_message=prompt,
                    conversation_history=history_snapshot,
                    task_id=task_id,
                )
            finally:
                self._cleanup_agent_resources(agent)

        result = await self._run_in_executor_with_context(run_sync)

        response = result.get("final_response", "") if result else ""
        if not response and result and result.get("error"):
            response = f"Error: {result['error']}"

        header = (
            "Side task complete\n"
            f'Prompt: "{_preview(prompt)}"\n'
            f"Child session: {child_session_id}\n\n"
        )

        if response:
            media_files, response = adapter.extract_media(response)
            images, text_content = adapter.extract_images(response)
            await self._deliver_spawn_result(
                adapter,
                source,
                header + (text_content or "(See attached media)"),
                metadata=thread_metadata,
                parent_session_id=parent_session_id,
                task_id=task_id,
                child_session_id=child_session_id,
                delivery_id=f"{task_id}_final",
            )
            for image_url, alt_text in images or []:
                try:
                    await adapter.send_image(
                        chat_id=source.chat_id,
                        image_url=image_url,
                        caption=alt_text,
                        metadata=thread_metadata,
                    )
                except Exception:
                    pass
            for media_item in media_files or []:
                media_path = media_item[0] if isinstance(media_item, (tuple, list)) else media_item
                try:
                    await adapter.send_document(
                        chat_id=source.chat_id,
                        file_path=media_path,
                        metadata=thread_metadata,
                    )
                except Exception:
                    pass
        else:
            await self._deliver_spawn_result(
                adapter,
                source,
                header + "(No response generated)",
                metadata=thread_metadata,
                parent_session_id=parent_session_id,
                task_id=task_id,
                child_session_id=child_session_id,
                delivery_id=f"{task_id}_final",
            )
    except Exception as exc:
        logger.exception("side-quest: task %s failed", task_id)
        try:
            await self._deliver_spawn_result(
                adapter,
                source,
                f"Side task {task_id} failed: {exc}",
                metadata=thread_metadata,
                parent_session_id=parent_session_id,
                task_id=task_id,
                child_session_id=child_session_id,
                delivery_id=f"{task_id}_exception",
            )
        except Exception:
            pass


def _preview(text: str, limit: int = 60) -> str:
    return text[:limit] + ("..." if len(text) > limit else "")
