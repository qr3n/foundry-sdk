"""High-level client for a bot conversation owned by a Telegram user account."""

from __future__ import annotations

import asyncio
import base64
from dataclasses import asdict
from datetime import datetime
from typing import Any, TYPE_CHECKING, AsyncIterator
from uuid import uuid4

import httpx
from pydantic import BaseModel, ConfigDict, Field
from .bot import BotConversation, BotFlow, BotMenuGraph, ExplorationPolicy
from .models import BotMenuSnapshot
from .errors import OutcomeUnknown, GatewayError
from .resources import FlowRun

if TYPE_CHECKING:
    from .client import FoundryClient, RemoteAccountClient


class FlowOutput(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)


class FlowResult(FlowRun):
    output: FlowOutput = Field(default_factory=FlowOutput, repr=False)


class FlowEvent(BaseModel):
    step: int
    status: str
    at: datetime
    duration_ms: int | None = None


class FlowHandle:
    """Keep id to reconnect with client.flows.handle(id) from another process."""

    def __init__(self, client: FoundryClient, run_id: str):
        self.client, self.id = client, run_id

    async def get(self) -> FlowRun:
        return await self.client.flows.get(self.id)

    async def _action(self, action: str, **body: Any) -> FlowRun:
        return FlowRun.model_validate(
            await self.client._request_json(
                "POST", f"/v1/bot-flows/{self.id}/{action}", json=body
            )
        )

    async def pause(self) -> FlowRun:
        return await self._action("pause")

    async def resume(self, value: Any = None) -> FlowRun:
        return await self._action("resume", value=value)

    async def reconcile(
        self, *, confirmed: bool, message_id: int | None = None
    ) -> FlowRun:
        """Continue only after verifying a write. False terminates without retrying."""
        return await self._action("reconcile", confirmed=confirmed, value=message_id)

    async def cancel(self) -> FlowRun:
        await self.client.cancel_bot_flow(self.id)
        return await self.get()

    async def result(self) -> FlowResult:
        """Read the explicit output separately from public status and events."""
        raw = await self.client._request_json("GET", f"/v1/bot-flows/{self.id}/result")
        raw.pop("graph", None)
        return FlowResult.model_validate(raw)

    async def watch(self, *, after: int = 0) -> AsyncIterator[FlowEvent]:
        """Resume from the number of already processed durable transitions."""
        while True:
            try:
                rows = await self.client._request_json(
                    "GET",
                    f"/v1/bot-flows/{self.id}/events",
                    params={"after": after, "wait": min(15, self.client._timeout / 2)},
                )
            except (httpx.TransportError, GatewayError) as exc:
                if isinstance(exc, GatewayError) and exc.status not in {502, 503, 504}:
                    raise
                await asyncio.sleep(0.5)
                if (await self.get()).status not in {
                    "pending",
                    "scheduled",
                    "waiting",
                    "running",
                }:
                    return
                continue
            for row in rows:
                after += 1
                yield FlowEvent.model_validate(row)
            if not rows or rows[-1]["status"] not in {
                "scheduled",
                "pending",
                "running",
                "waiting",
            }:
                if (await self.get()).status not in {
                    "pending",
                    "scheduled",
                    "waiting",
                    "running",
                }:
                    return

    async def wait(self, *, timeout: float = 60) -> FlowResult:
        """A local timeout leaves the Gateway execution intact."""
        async with asyncio.timeout(timeout):
            async for _ in self.watch():
                pass
            return await self.result()


class ExplorationHandle:
    def __init__(
        self, client: FoundryClient, run_id: str, graph: BotMenuGraph | None = None
    ):
        self.id = run_id
        self.run = FlowHandle(client, run_id) if run_id else None
        self._graph = graph

    async def wait(self, *, timeout: float = 60) -> BotMenuGraph:
        if self._graph is not None:
            return self._graph
        assert self.run is not None
        async with asyncio.timeout(timeout):
            async for _ in self.run.watch():
                pass
            raw = await self.run.client._request_json(
                "GET", f"/v1/bot-flows/{self.id}/result"
            )
            graph = BotMenuGraph.from_dict(raw.get("graph") or {})
            graph.status = raw["status"]
            return graph


class BotClient:
    def __init__(self, account: RemoteAccountClient, bot: str | int):
        self.account, self.bot = account, bot

    async def inspect(self, *, limit: int = 20) -> BotMenuSnapshot:
        """Read recent incoming bot menus without sending a command."""
        return await self.account.inspect_bot(self.bot, limit=limit)

    def conversation(
        self, *, payload: str | None = None, timeout: float = 30
    ) -> BotConversation:
        return self.account.conversation(
            self.bot, payload=payload, timeout=timeout, auto_start=False
        )

    async def run_flow(self, flow: BotFlow, *, timeout: float = 30) -> dict:
        return await self.account.run_flow(self.bot, flow, timeout=timeout)

    async def start_flow(
        self, flow: BotFlow, *, run_id: str | None = None
    ) -> FlowHandle:
        row = await self.account.start_flow(self.bot, flow, run_id=run_id)
        return FlowHandle(self.account._client, row["id"])

    async def schedule_flow(
        self, flow: BotFlow, run_at: datetime, *, run_id: str | None = None
    ) -> FlowHandle:
        rid = uuid4().hex if run_id is None else run_id
        try:
            await self.account.schedule_flow(self.bot, flow, run_at, run_id=rid)
        except httpx.TransportError as exc:
            raise OutcomeUnknown("Check the scheduled flow", operation_id=rid) from exc
        return FlowHandle(self.account._client, rid)

    async def explore(
        self,
        *,
        allowed_labels: tuple[str, ...] = (),
        allowed_data: tuple[bytes, ...] = (),
        allow_callback: bool = False,
        allow_reply: bool = False,
        allow_urls: bool = False,
        max_depth: int = 3,
        max_nodes: int = 20,
        max_actions: int = 30,
        timeout: float = 30,
        payload: str | None = None,
        run_id: str | None = None,
    ) -> ExplorationHandle:
        """Passive by default. Active discovery sends /start and can replay approved routes."""
        client = self.account._client
        policy = ExplorationPolicy(
            allowed_labels,
            allow_callback,
            allow_reply,
            allow_urls,
            max_depth,
            max_nodes,
            max_actions,
            allowed_data,
        )
        policy.validate()
        if not (allow_callback or allow_reply):
            return ExplorationHandle(
                client, "", await self.account.explore_bot(self.bot, policy=policy)
            )
        rid = uuid4().hex if run_id is None else run_id
        body = {
            "bot": self.bot,
            "payload": payload,
            "run_id": rid,
            "timeout": timeout,
            "policy": {
                **asdict(policy),
                "allowed_data": [base64.b64encode(v).decode() for v in allowed_data],
            },
        }
        try:
            await client._request_json(
                "POST", f"/v1/accounts/{self.account.identifier}/explore", json=body
            )
        except httpx.TransportError as exc:
            raise OutcomeUnknown("Check the exploration", operation_id=rid) from exc
        return ExplorationHandle(client, rid)
