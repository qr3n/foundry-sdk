"""High-level bot conversations built on the Gateway event stream."""

import asyncio
import base64
import inspect
import math
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import asdict, dataclass, field
from typing import Any, Optional
from uuid import uuid4

from . import inbox
from .errors import (
    BotAutomationError,
    BotMessageNotFound,
    ButtonNotFound,
    ConversationClosed,
    ConversationTimeout,
)
from .flow_spec import (
    WAITS,
    render_step,
    message_matches,
    control,
    matches,
    validate_flow,
    validate_selector,
)
from .models import BotButton, BotMenuSnapshot, BotMessage

MessagePredicate = Callable[[BotMessage], bool | Awaitable[bool]]


@dataclass(frozen=True)
class ExplorationPolicy:
    """Safety limits and allowlists for active unknown-menu exploration."""

    allowed_labels: tuple[str, ...] = ()
    allow_callback: bool = False
    allow_reply: bool = False
    allow_urls: bool = False
    max_depth: int = 3
    max_nodes: int = 20
    max_actions: int = 30

    allowed_data: tuple[bytes, ...] = ()

    def allows(self, button: BotButton) -> bool:
        if not self.allowed_labels and not self.allowed_data:
            return False
        if self.allowed_labels and button.text not in self.allowed_labels:
            return False
        if button.type == "callback":
            return self.allow_callback and (
                not self.allowed_data or button.data in self.allowed_data
            )
        if button.type == "reply":
            return self.allow_reply and bool(self.allowed_labels)
        if button.type == "url":
            return self.allow_urls and bool(self.allowed_labels)
        return False

    def validate(self) -> None:
        if any(
            type(n) is not int
            for n in (self.max_depth, self.max_nodes, self.max_actions)
        ):
            raise ValueError("Expected integer budgets")
        if any(
            type(v) is not bool
            for v in (self.allow_callback, self.allow_reply, self.allow_urls)
        ):
            raise ValueError("Expected boolean permissions")
        for items, kind in ((self.allowed_labels, str), (self.allowed_data, bytes)):
            if not isinstance(items, (list, tuple)) or any(
                not isinstance(item, kind) or not item for item in items
            ):
                raise ValueError("Expected non-empty labels or callback bytes")
        if (self.allow_reply or self.allow_urls) and not self.allowed_labels:
            raise ValueError("Reply and URL buttons require explicit labels")
        if self.allow_callback and not (self.allowed_labels or self.allowed_data):
            raise ValueError("Callbacks require explicit labels or data")
        if self.max_depth < 0 or self.max_nodes < 1 or self.max_actions < 1:
            raise ValueError("Exploration limits must be positive")


@dataclass(frozen=True)
class BotMenuNode:
    """One observed message state in an explored bot menu."""

    key: str
    message: BotMessage
    depth: int


@dataclass(frozen=True)
class BotMenuEdge:
    """One allowed button action connecting two observed menu states."""

    source: str
    target: Optional[str]
    button: BotButton
    confirmed: bool = True
    outcome: str = "observed"


@dataclass
class BotMenuGraph:
    """Bounded graph of observed bot menu states and allowed actions."""

    nodes: list[BotMenuNode] = field(default_factory=list)
    edges: list[BotMenuEdge] = field(default_factory=list)
    actions: int = 0
    status: str = "done"
    payload: str | None = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, raw: dict) -> "BotMenuGraph":
        return cls(
            nodes=[
                BotMenuNode(n["key"], BotMessage.from_dict(n["message"]), n["depth"])
                for n in raw.get("nodes", [])
            ],
            edges=[
                BotMenuEdge(
                    e["source"],
                    e.get("target"),
                    BotButton.from_dict(e["button"]),
                    e["confirmed"],
                    e["outcome"],
                )
                for e in raw.get("edges", [])
            ],
            actions=raw.get("actions", 0),
            status=raw.get("status", "done"),
            payload=raw.get("payload"),
        )

    def to_json(self) -> str:
        """Export sensitive menu contents only to a trusted destination."""
        return json.dumps(asdict(self), ensure_ascii=False)

    def to_mermaid(self) -> str:
        """Export a diagram without embedding callback payloads or URLs."""
        import re

        names = {n.key: f"N{i}" for i, n in enumerate(self.nodes)}
        lines = ["flowchart TD"] + [
            f"{names[n.key]}[Menu {i}]" for i, n in enumerate(self.nodes)
        ]
        for edge in self.edges:
            if edge.target in names:
                label = re.sub(r"[^\w -]", "", edge.button.text)[:60] or "button"
                lines.append(f"{names[edge.source]} -->|{label}| {names[edge.target]}")
        return "\n".join(lines)

    def draft(self, target: str) -> "BotFlow":
        """Build a reviewable draft from the shortest confirmed route. No Telegram requests."""
        if not self.nodes or not self.actions:
            raise ValueError("No active route")
        queue = [(self.nodes[0].key, [])]
        seen = set()
        while queue:
            node, path = queue.pop(0)
            if node in seen:
                continue
            seen.add(node)
            if node == target:
                steps: list[FlowStep] = [Start(self.payload), WaitMessage()]
                for b in path:
                    selector = (
                        {"data_b64": b.data_b64}
                        if b.type == "callback" and b.data_b64
                        else {"label": b.text}
                    )
                    steps.extend(
                        [
                            WaitButton(button_type=b.type, **selector),
                            ClickButton(button_type=b.type, **selector),
                            WaitMessage(),
                        ]
                    )
                return BotFlow(steps)
            queue.extend(
                (e.target, [*path, e.button])
                for e in self.edges
                if e.source == node and e.confirmed and e.target
            )
        raise ValueError("No confirmed route")


class FlowStep:
    """Base class for a local bot flow step."""

    async def apply(
        self, conversation: "BotConversation", context: dict[str, Any]
    ) -> Any:
        raise NotImplementedError

    def to_dict(self) -> dict[str, Any]:
        raise NotImplementedError


@dataclass(frozen=True)
class Start(FlowStep):
    """Send the bot start command."""

    payload: Optional[str] = None

    async def apply(
        self, conversation: "BotConversation", context: dict[str, Any]
    ) -> BotMessage:
        if self.payload is not None:
            conversation.payload = self.payload
        result = await conversation.start()
        context["last_message"] = result
        return result

    def to_dict(self) -> dict[str, Any]:
        return {"type": "start", "payload": self.payload}


@dataclass(frozen=True)
class WaitMessage(FlowStep):
    """Wait for a new incoming message or edit matching the filters."""

    timeout: Optional[float] = None
    text: Optional[str] = None
    text_regex: Optional[str] = None
    require_buttons: bool = False
    text_contains: str | None = None

    async def apply(
        self, conversation: "BotConversation", context: dict[str, Any]
    ) -> BotMessage:
        result = await conversation.wait_for_message(
            timeout=self.timeout,
            text=self.text,
            text_regex=self.text_regex,
            require_buttons=self.require_buttons,
            text_contains=self.text_contains,
        )
        context["last_message"] = result
        return result

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": "wait_message",
            "timeout": self.timeout,
            "text": self.text,
            "text_regex": self.text_regex,
            "require_buttons": self.require_buttons,
            "text_contains": self.text_contains,
        }


@dataclass(frozen=True)
class SendText(FlowStep):
    """Send one text message to the bot."""

    text: str

    async def apply(
        self, conversation: "BotConversation", context: dict[str, Any]
    ) -> BotMessage:
        result = await conversation.send(self.text)
        context["last_message"] = result
        return result

    def to_dict(self) -> dict[str, Any]:
        return {"type": "send_text", "text": self.text}


@dataclass(frozen=True)
class _ButtonStep(FlowStep):
    """Click a button on the latest message or a supplied message."""

    label: Optional[str] = None
    label_regex: Optional[str] = None
    row: Optional[int] = None
    col: Optional[int] = None
    index: Optional[int] = None
    data: bytes | str | None = None
    data_b64: str | None = None
    button_type: str | None = None

    def to_dict(self) -> dict[str, Any]:
        args = asdict(self)
        validate_selector(args)
        data = args.pop("data")
        if data is not None:
            args["data_b64"] = base64.b64encode(
                data.encode() if isinstance(data, str) else data
            ).decode()
        return {"type": "click_button", **args}


@dataclass(frozen=True)
class ClickButton(_ButtonStep):
    """Click a unique button on the latest menu."""

    async def apply(
        self, conversation: "BotConversation", context: dict[str, Any]
    ) -> dict[str, Any]:
        return await conversation.click_button(
            message=context.get("last_message"), **asdict(self)
        )


@dataclass(frozen=True)
class WaitButton(_ButtonStep):
    """Wait for a unique matching button and retain its message."""

    timeout: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {**super().to_dict(), "type": "wait_button"}

    async def apply(
        self, conversation: "BotConversation", context: dict[str, Any]
    ) -> BotMessage:
        msg, _ = await conversation.wait_for_button(**asdict(self))
        context["last_message"] = msg
        return msg


@dataclass(frozen=True)
class Sleep(FlowStep):
    """Pause between bot actions without holding an account lease."""

    seconds: float

    async def apply(
        self, conversation: "BotConversation", context: dict[str, Any]
    ) -> None:
        if self.seconds < 0:
            raise ValueError("Sleep duration cannot be negative")
        await asyncio.sleep(self.seconds)

    def to_dict(self) -> dict[str, Any]:
        return {"type": "sleep", "seconds": self.seconds}


@dataclass(frozen=True)
class AssertMessage(FlowStep):
    """Require the last incoming message to satisfy a condition."""

    text: str | None = None
    text_regex: str | None = None
    require_buttons: bool = False
    text_contains: str | None = None

    def to_dict(self) -> dict:
        return {
            "type": "assert_message",
            "text": self.text,
            "text_regex": self.text_regex,
            "require_buttons": self.require_buttons,
            "text_contains": self.text_contains,
        }


@dataclass(frozen=True)
class Branch(AssertMessage):
    """Choose one sequence based on the last incoming message."""

    then: Sequence[FlowStep] = ()
    otherwise: Sequence[FlowStep] = ()

    def to_dict(self) -> dict:
        return {
            **super().to_dict(),
            "type": "branch",
            "then": [s.to_dict() for s in self.then],
            "otherwise": [s.to_dict() for s in self.otherwise],
        }


@dataclass(frozen=True)
class Repeat(FlowStep):
    """Repeat an explicitly bounded sequence."""

    count: int
    steps: Sequence[FlowStep]

    def to_dict(self) -> dict:
        return {
            "type": "repeat",
            "count": self.count,
            "steps": [s.to_dict() for s in self.steps],
        }


class Stop(FlowStep):
    """Finish the current run successfully."""

    def to_dict(self) -> dict:
        return {"type": "stop"}


@dataclass(frozen=True)
class Capture(FlowStep):
    """Save the first capture group, or the whole match if there are no groups."""

    name: str
    regex: str

    def to_dict(self) -> dict:
        return {"type": "capture", **asdict(self)}


@dataclass(frozen=True)
class SetVar(FlowStep):
    name: str
    value: str | int | float | bool

    def to_dict(self) -> dict:
        return {"type": "set_var", **asdict(self)}


@dataclass(frozen=True)
class Pause(FlowStep):
    """Pause a durable program. A named pause requires input when resumed."""

    name: str | None = None

    def to_dict(self) -> dict:
        return {"type": "pause", **asdict(self)}


@dataclass(frozen=True)
class Return(FlowStep):
    output: dict[str, Any]

    def to_dict(self) -> dict:
        return {"type": "return", **asdict(self)}


@dataclass(frozen=True)
class WaitEdit(WaitMessage):
    """Wait for an edit of the last received message."""

    def to_dict(self) -> dict:
        return {**super().to_dict(), "type": "wait_edit"}


@dataclass(frozen=True)
class WaitMedia(FlowStep):
    media_type: str
    timeout: float | None = None

    def to_dict(self) -> dict:
        return {"type": "wait_media", **asdict(self)}


@dataclass(frozen=True)
class WaitAny(FlowStep):
    options: Sequence[WaitMessage]
    timeout: float | None = None

    def to_dict(self) -> dict:
        if any(
            type(o) is not WaitMessage or o.timeout is not None for o in self.options
        ):
            raise ValueError("Use WaitMessage filters and one outer timeout")
        return {
            "type": "wait_any",
            "timeout": self.timeout,
            "options": [
                {k: v for k, v in asdict(o).items() if k != "timeout"}
                for o in self.options
            ],
        }


@dataclass(frozen=True)
class IfButton(_ButtonStep):
    then: Sequence[FlowStep] = ()
    otherwise: Sequence[FlowStep] = ()

    def to_dict(self) -> dict:
        return {
            **super().to_dict(),
            "type": "if_button",
            "then": [i.to_dict() for i in self.then],
            "otherwise": [i.to_dict() for i in self.otherwise],
        }


@dataclass(frozen=True)
class Switch(FlowStep):
    name: str
    cases: dict[str, Sequence[FlowStep]]
    otherwise: Sequence[FlowStep] = ()

    def to_dict(self) -> dict:
        return {
            "type": "switch",
            "name": self.name,
            "cases": {k: [i.to_dict() for i in v] for k, v in self.cases.items()},
            "otherwise": [i.to_dict() for i in self.otherwise],
        }


@dataclass(frozen=True)
class RepeatUntil(FlowStep):
    """Run the body at least once. Fail if the last response never matches."""

    steps: Sequence[FlowStep]
    count: int = 3
    text: str | None = None
    text_regex: str | None = None
    text_contains: str | None = None

    def to_dict(self) -> dict:
        return {
            "type": "repeat_until",
            "count": self.count,
            "steps": [i.to_dict() for i in self.steps],
            "text": self.text,
            "text_regex": self.text_regex,
            "text_contains": self.text_contains,
        }


@dataclass
class BotFlow:
    """A validated sequence for local execution or durable Gateway submission."""

    steps: list[FlowStep] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return the JSON-safe representation accepted by Gateway flow runs."""
        if len(self.steps) > 100:
            raise ValueError("A bot flow cannot contain more than 100 steps")
        return validate_flow({"steps": [step.to_dict() for step in self.steps]})

    def validate(self) -> dict:
        """Compile all paths and check the execution budget without network access."""
        return self.to_dict()

    def simulate(
        self,
        messages: Sequence[BotMessage | dict | str] = (),
        *,
        inputs: dict | None = None,
    ) -> dict:
        """Consume synthetic incoming replies in order. Never send or sleep."""
        replies = iter(messages)
        pending = self.validate()["steps"]
        ctx: dict[str, Any] = {"variables": {}, "trace": [], "actions": []}
        last: dict = {}
        consumed = False
        for index in range(100):
            if not pending:
                break
            step = render_step(pending.pop(0), ctx)
            kind = step["type"]
            ctx["trace"].append(kind)
            if control(step, last, pending, ctx):
                continue
            if kind == "pause":
                name = step.get("name")
                if name is None or name not in (inputs or {}):
                    return {**ctx, "status": "waiting_input" if name else "paused"}
                ctx["variables"][name] = (inputs or {})[name]
            if kind in WAITS:

                def match(raw: dict) -> bool:
                    if kind == "wait_edit" and raw.get("message_id") != last.get(
                        "message_id"
                    ):
                        return False
                    if kind != "wait_button":
                        return message_matches(step, raw)
                    try:
                        BotMessage.from_dict(raw).find_button(
                            **{
                                k: v
                                for k, v in step.items()
                                if k not in ("type", "timeout")
                            }
                        )
                        return True
                    except ButtonNotFound:
                        return False

                if kind == "wait_button" and last and not consumed and match(last):
                    continue
                for item in replies:
                    raw = (
                        asdict(item)
                        if isinstance(item, BotMessage)
                        else {"text": item}
                        if isinstance(item, str)
                        else item
                    )
                    if not raw.get("out") and match(raw):
                        last = raw
                        consumed = False
                        break
                else:
                    return {**ctx, "status": "waiting", "step": index}
            elif kind in {"start", "send_text", "click_button"}:
                if kind == "click_button":
                    BotMessage.from_dict(last).find_button(
                        **{k: v for k, v in step.items() if k != "type"}
                    )
                consumed = True
                ctx["actions"].append(step)
                if kind != "click_button":
                    last = {}
        if pending:
            raise ValueError("Step budget exceeded")
        return {**ctx, "status": "done"}

    async def run(self, conversation: "BotConversation") -> dict[str, Any]:
        pending = self.to_dict()["steps"]
        context: dict[str, Any] = {}
        while pending:
            step = render_step(pending.pop(0), context)
            last = context.get("last_message")
            if control(step, asdict(last) if last else {}, pending, context):
                continue
            kind = step["type"]
            args = {k: v for k, v in step.items() if k != "type"}
            if kind == "pause":
                return {
                    **context,
                    "status": "waiting_input" if step.get("name") else "paused",
                }
            result: Any
            if kind in WAITS and kind != "wait_button":

                def accepts(msg: BotMessage):
                    return message_matches(step, asdict(msg)) and (
                        kind != "wait_edit"
                        or (last and msg.message_id == last.message_id)
                    )

                result = await conversation.wait_for_message(
                    timeout=step.get("timeout"),
                    predicate=accepts,
                    edit_of=last.message_id if kind == "wait_edit" and last else None,
                )
                context["last_message"] = result
            else:
                constructors: dict[str, Any] = {
                    "start": Start,
                    "send_text": SendText,
                    "click_button": ClickButton,
                    "sleep": Sleep,
                    "wait_button": WaitButton,
                }
                result = await constructors[kind](**args).apply(conversation, context)
            context["last_result"] = result
            if kind == "click_button":
                if not isinstance(result, dict) or result.get("clicked") is not True:
                    context["status"] = "unconfirmed"
                    return context
        context["status"] = "done"
        return context


class BotConversation:
    """Short interactive dialogue. Each action borrows the account independently."""

    def __init__(
        self,
        account: Any,
        bot: Any,
        *,
        payload: str | None = None,
        timeout: float = 30,
        auto_start: bool = False,
    ) -> None:
        self.account, self.bot, self.payload = account, bot, payload
        self.timeout, self.auto_start = timeout, auto_start
        self.account_id: int | None = None
        self.bot_id = 0
        self.bot_entity: dict = {}
        self.start_message: BotMessage | None = None
        self._last: BotMessage | None = None
        self._owner = uuid4().hex
        self._closed = asyncio.Event()
        self._renewal: asyncio.Task | None = None
        self._expired = False
        self._state: dict[str, Any] = {}
        self._started = False
        self._waiting = False
        self._check_timeout(timeout)

    @staticmethod
    def _check_timeout(timeout: float) -> None:
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("Invalid conversation timeout")

    async def __aenter__(self) -> "BotConversation":
        if self.account_id or self._closed.is_set():
            raise ConversationClosed("Conversation cannot be reused")
        sdk = self.account._client
        info = await sdk.get_account(self.account.identifier)
        self.account = sdk.account(info["id"])
        self.bot_entity = await self.account.get_entity(self.bot)
        if not self.bot_entity.get("is_bot") or not self.bot_entity.get("id"):
            raise ValueError("Expected a Telegram bot")
        self.bot_id = int(self.bot_entity["id"])
        self.account_id = info["id"]
        try:
            await sdk._dialog(self.account_id, self.bot_id, self._owner, "open")
            self._renewal = asyncio.create_task(self._heartbeat())
            await self._baseline()
            if self.auto_start:
                await self.start()
            return self
        except BaseException:
            if self._renewal:
                await self.close()
            raise

    async def _heartbeat(self):
        try:
            while True:
                await asyncio.sleep(20)
                await self._renew()
        except Exception:
            self._expired = True
            self._closed.set()

    async def _renew(self):
        self._ensure_open()
        await self.account._client._dialog(
            self.account_id, self.bot_id, self._owner, "renew"
        )

    async def __aexit__(self, *args: Any) -> None:
        await self.close()

    def _ensure_open(self) -> None:
        if not self.account_id or self._closed.is_set():
            raise ConversationClosed("Enter an open conversation first")

    async def _read(self, **kw: Any) -> Any:
        return await self.account.get_messages(self.bot, **kw)

    async def _cursor(self) -> None:
        events = await self.account._client.event_history(
            account_id=self.account_id, limit=1, all_projects=True
        )
        self._state["cursor"] = events[-1].id if events else 0

    async def _baseline(self) -> None:
        await self._cursor()
        latest = inbox.rows(await self._read(limit=1))
        self._state.update(
            floor=max((m["message_id"] for m in latest), default=0), watched=None
        )

    async def start(self) -> BotMessage:
        """Send /start once. A missing acknowledgement never triggers a retry."""
        self._ensure_open()
        if self._started:
            if not self.start_message:
                raise BotAutomationError("Start outcome unknown")
            return self.start_message
        await self._renew()
        self._started = True
        result = await self.account.start_bot(self.bot, self.payload, wait_reply=False)
        inbox.anchor(self._state, result["sent"])
        self._last = None
        self.start_message = BotMessage.from_dict(result["sent"])
        return self.start_message

    async def send(self, text: str, **kwargs: Any) -> BotMessage:
        self._ensure_open()
        await self._renew()
        result = (
            await self.account.send_message(self.bot, text, **kwargs)
        ).model_dump()
        inbox.anchor(self._state, result)
        self._last = None
        return BotMessage.from_dict(result)

    def get_last_message(self) -> BotMessage | None:
        """Return the last matched incoming message since the last action."""
        return self._last

    async def wait_for_message(
        self,
        *,
        timeout: float | None = None,
        text: str | None = None,
        text_regex: str | None = None,
        text_contains: str | None = None,
        predicate: MessagePredicate | None = None,
        edit_of: int | None = None,
        require_buttons: bool = False,
    ) -> BotMessage:
        """Consume new replies and edits. Recover a gap from Telegram history."""
        self._ensure_open()
        seconds = self.timeout if timeout is None else timeout
        self._check_timeout(seconds)
        if self._waiting:
            raise BotAutomationError("A wait is already active")
        if text_regex is not None:
            matches(text_regex, "")
        self._waiting = True
        timer = asyncio.timeout(seconds)
        try:
            async with timer:
                async for raw in self._messages():
                    if edit_of is not None and raw.get("message_id") != edit_of:
                        continue
                    msg = inbox.accept(self._state, raw, self.bot_id)
                    if msg is None or (text is not None and msg.text != text):
                        continue
                    if text_contains and text_contains not in msg.text:
                        continue
                    if text_regex is not None and not matches(text_regex, msg.text):
                        continue
                    if require_buttons and not msg.all_buttons():
                        continue
                    if predicate:
                        ok = predicate(msg)
                        if inspect.isawaitable(ok):
                            ok = await ok
                        if not ok:
                            continue
                    self._last = msg
                    return msg
        except TimeoutError as exc:
            if timer.expired():
                raise ConversationTimeout(
                    "Timed out waiting for a bot message"
                ) from exc
            raise
        finally:
            self._waiting = False
        raise ConversationClosed("Conversation closed")

    async def _messages(self):
        # Read bounded pages from the cursor. No socket task can outlive close().
        loop = asyncio.get_running_loop()
        check_at = loop.time() + 4
        while not self._closed.is_set():
            events = await self.account._client.event_history(
                patterns=("tg.new_message", "tg.message_edited"),
                account_id=self.account_id,
                all_projects=True,
                since_id=self._state["cursor"],
                limit=100,
            )
            for ev in events:
                if ev.type == "stream.resync_required":
                    await self._renew()
                    self._state["cursor"] = ev.data["resume_after_snapshot"]
                    check_at = 0
                    break
                self._state["cursor"] = ev.id
                if ev.account_id == self.account_id and ev.type in (
                    "tg.new_message",
                    "tg.message_edited",
                ):
                    yield ev.data
            if len(events) == 100:
                continue
            if loop.time() >= check_at:
                for raw in await inbox.snapshot(self._read, self._state):
                    yield raw
                check_at = loop.time() + 4
            try:
                await asyncio.wait_for(self._closed.wait(), 0.2)
            except TimeoutError:
                pass

    async def wait_for_button(
        self, *, timeout: float | None = None, **selector: Any
    ) -> tuple[BotMessage, BotButton]:
        """Wait for a unique matching button, including callback data selectors."""
        self._ensure_open()
        if timeout is not None:
            self._check_timeout(timeout)
        validate_selector(selector)

        def has_button(msg: BotMessage) -> bool:
            try:
                msg.find_button(**selector)
                return True
            except ButtonNotFound:
                return False

        if self._last and has_button(self._last):
            return self._last, self._last.find_button(**selector)
        msg = await self.wait_for_message(
            timeout=timeout, require_buttons=True, predicate=has_button
        )
        return msg, msg.find_button(**selector)

    async def click_button(
        self,
        *,
        message: BotMessage | None = None,
        password: str | None = None,
        **selector: Any,
    ) -> dict:
        """Click a unique button after checking its identity again on the Gateway."""
        self._ensure_open()
        validate_selector(selector)
        message = (
            message or self._last or await self.wait_for_message(require_buttons=True)
        )
        if not inbox.incoming(message, self.bot_id) or not message.message_id:
            raise BotMessageNotFound("Not an incoming message from this bot")
        button = message.find_button(**selector)
        await self._cursor()
        inbox.watch(self._state, message, inbox.rows(await self._read(limit=1)))
        await self._renew()
        result = await self.account.click_button(
            self.bot,
            message.message_id,
            row=button.row,
            col=button.col,
            password=password,
            expected_key=button.stable_key,
            expected_bot_id=self.bot_id,
            expected_menu=inbox.fingerprint(message),
        )
        self._last = None
        if result.get("sent_message"):
            inbox.anchor(self._state, result["sent_message"])
        return result

    async def click(self, label: str) -> dict:
        """Wait for the requested button before pressing it."""
        msg, _ = await self.wait_for_button(label=label)
        return await self.click_button(message=msg, label=label)

    async def wait(self, **filters: Any) -> BotMessage:
        return await self.wait_for_message(**filters)

    async def inspect(self, *, limit: int = 20) -> BotMenuSnapshot:
        self._ensure_open()
        return await self.account.inspect_bot(self.bot, limit=limit)

    async def run(self, flow: BotFlow) -> dict[str, Any]:
        self._ensure_open()
        return await flow.run(self)

    async def explore(self, policy: ExplorationPolicy | None = None) -> BotMenuGraph:
        """Traverse allowed paths. Count resets and replays in the action budget."""
        self._ensure_open()
        policy = policy or ExplorationPolicy()
        policy.validate()
        graph = BotMenuGraph(actions=int(self._started))
        initial = self._last or await self.wait_for_message()
        pending: list[list[tuple[str, BotButton]]] = []
        seen = set()

        def add(msg: BotMessage, path: list) -> str:
            key = inbox.fingerprint(msg)
            if key not in seen:
                seen.add(key)
                graph.nodes.append(BotMenuNode(key, msg, len(path)))
                if len(path) < policy.max_depth:
                    for b in msg.all_buttons():
                        if policy.allows(b):
                            pending.append([*path, (key, b)])
            return key

        add(initial, [])
        current = initial
        while pending and len(seen) < policy.max_nodes:
            path = pending.pop(0)
            reset = current is not initial
            if graph.actions + len(path) + int(reset) > policy.max_actions:
                break
            if reset:
                graph.actions += 1
                self._started = False
                self.start_message = None
                await self.start()
                current = await self.wait_for_message()
            for source, button in path:
                if inbox.fingerprint(current) != source or not policy.allows(button):
                    return graph
                graph.actions += 1
                result = await self.click_button(
                    message=current, row=button.row, col=button.col
                )
                if result.get("clicked") is not True or result.get("kind") == "url":
                    graph.edges.append(
                        BotMenuEdge(
                            source,
                            None,
                            button,
                            result.get("clicked") is True,
                            result["kind"],
                        )
                    )
                    return graph
                try:
                    current = await self.wait_for_message()
                except ConversationTimeout:
                    graph.edges.append(
                        BotMenuEdge(source, None, button, False, "timeout")
                    )
                    return graph
            graph.edges.append(BotMenuEdge(source, add(current, path), button))
        return graph

    async def close(self) -> None:
        """Release only this conversation's listener ownership."""
        if self._closed.is_set() and not self._expired:
            return
        self._closed.set()
        self._expired = False
        if self._renewal:
            self._renewal.cancel()
            await asyncio.gather(self._renewal, return_exceptions=True)
        if self.account_id:
            await self.account._client._dialog(
                self.account_id, self.bot_id, self._owner, "close"
            )
