"""Typed resource clients. All operations share the parent HTTP connection pool."""

from __future__ import annotations

import asyncio
from typing import List
from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from typing import Any, TYPE_CHECKING, Generic, TypeVar, Literal
from pathlib import Path
import httpx
from pydantic import BaseModel, ConfigDict, Field
from .enums import AccountStatus, SpamStatus, ProxyStatus
from .models import FoundryEvent, ChannelPostSpec

if TYPE_CHECKING:
    from .client import FoundryClient, RemoteAccountClient
    from .handles import FlowHandle, ExplorationHandle

T = TypeVar("T")
DuplicatePolicy = Literal["skip", "update", "error"]


class _Record(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)


class AccountSummary(_Record):
    id: int
    username: str | None = None
    project: str | None = None
    status: AccountStatus
    spam_status: SpamStatus = SpamStatus.UNKNOWN
    batch_id: int | None = None
    tags: List[str] = []
    last_used_at: datetime | None = None
    last_checked_at: datetime | None = None
    cooldown_until: datetime | None = None
    spam_until: datetime | None = None
    proxy_id: int | None = None
    user_id: int | None = None


class Account(AccountSummary):
    phone: str | None = Field(default=None, repr=False)
    notes: str = Field(default="", repr=False)
    first_name: str | None = None
    last_name: str | None = None
    guard_state: str = "off"


class AccountHealth(_Record):
    account_id: int
    authorized: bool | None
    status: AccountStatus
    spam_status: SpamStatus


class Batch(_Record):
    id: int
    name: str
    project: str | None = None
    created_at: datetime | None = None


class Project(_Record):
    project: str | None
    total_accounts: int = 0


class Proxy(_Record):
    id: int
    status: ProxyStatus
    country: str | None = None
    host: str
    port: int


class Job(_Record):
    id: int
    job_type: str
    status: str
    run_at: datetime
    account_id: int | None = None
    attempts: int = 0
    created_at: datetime | None = None
    updated_at: datetime | None = None


class FlowRun(_Record):
    id: str
    status: str
    account_id: int
    current_step: int = 0
    step_type: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    last_error: str | None = None


class OperationReceipt(_Record):
    operation_id: str
    status: str
    result: Any = Field(default=None, repr=False)


class Message(_Record):
    def __getitem__(self, key: str) -> Any:
        return self.model_dump()[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self.model_dump().get(key, default)

    message_id: int = 0
    text: str = Field(default="", repr=False)
    chat_id: int | None = None
    sender_id: int | None = None


class ImportItem(_Record):
    index: int
    status: str
    account_id: int | None = None
    error: str | None = None


class ImportReport(_Record):
    imported: List[Account] = []
    updated: List[Account] = []
    skipped: List[str] = []
    errors: List[dict] = []
    items: List[ImportItem] = []


class Page(_Record, Generic[T]):
    items: List[T]
    next_cursor: int | None = None


class BatchResult(_Record, Generic[T]):
    items: List[T]
    errors: List[dict] = []


class _Resource:
    def __init__(self, client: FoundryClient):
        self._client = client


class Accounts(_Resource):
    async def get(self, identifier: int | str) -> Account:
        return Account.model_validate(await self._client.get_account(identifier))

    async def list(
        self,
        *,
        status: AccountStatus | str | None = None,
        search: str | None = None,
        limit: int = 100,
        after_id: int = 0,
        **filters: Any,
    ) -> List[AccountSummary]:
        """Read a single page in increasing local ID order."""
        rows = await self._client.list_accounts(
            status=AccountStatus(status) if status else None,
            search=search,
            limit=limit,
            after_id=after_id,
            **filters,
        )
        return [AccountSummary.model_validate(a) for a in rows]

    async def page(
        self, *, limit: int = 100, after_id: int = 0, **filters: Any
    ) -> Page[AccountSummary]:
        items = await self.list(limit=limit, after_id=after_id, **filters)
        return Page[AccountSummary](
            items=items, next_cursor=items[-1].id if len(items) == limit else None
        )

    async def iter(
        self, *, after_id: int = 0, **filters: Any
    ) -> AsyncIterator[AccountSummary]:
        while True:
            page = await self.page(after_id=after_id, **filters)
            for item in page.items:
                yield item
            if page.next_cursor is None:
                break
            after_id = page.next_cursor

    async def edit(
        self,
        identifier: int | str,
        *,
        tags: Sequence[str] | None = None,
        notes: str | None = None,
    ) -> Account:
        """Replace only the supplied fields. Use an empty list to clear tags."""
        account = self._client.account(identifier)
        fields = {
            k: v for k, v in {"tags": tags, "notes": notes}.items() if v is not None
        }
        return Account.model_validate(
            await self._client._request_json(
                "PATCH", f"/v1/accounts/{account.identifier}/metadata", json=fields
            )
        )

    async def health(
        self, identifier: int | str, *, check_spambot: bool = False
    ) -> AccountHealth:
        """No command is sent to SpamBot unless explicitly enabled."""
        return AccountHealth.model_validate(
            await self._client.check_health(identifier, check_spambot=check_spambot)
        )

    async def health_batch(
        self,
        account_ids: Sequence[int],
        *,
        check_spambot: bool = False,
        concurrency: int = 5,
    ) -> BatchResult[AccountHealth]:
        """Check each specified ID once. Empty input never selects all accounts."""
        if any(type(aid) is not int or aid <= 0 for aid in account_ids):
            raise ValueError("Expected positive local IDs")
        selected = list(dict.fromkeys(account_ids))
        if not selected:
            return BatchResult[AccountHealth](items=[])
        rows = await self._client.check_health_batch(
            account_ids=selected, check_spambot=check_spambot, concurrency=concurrency
        )
        results = {row["account_id"]: row for row in rows}
        items = []
        errors = []
        for aid in selected:
            row = results.get(aid)
            if row is None or row.get("error"):
                errors.append(
                    {
                        "account_id": aid,
                        "error": row["error"] if row else "not_selected",
                    }
                )
            else:
                items.append(AccountHealth.model_validate(row))
        return BatchResult[AccountHealth](items=items, errors=errors)

    async def preview(
        self, source: str | List[str] | Path, **options: Any
    ) -> ImportReport:
        """Parse the package and identify duplicates without saving accounts."""
        return await self.import_sessions(source, preview=True, **options)

    async def import_sessions(
        self,
        source: str | List[str] | Path,
        *,
        duplicates: DuplicatePolicy = "skip",
        preview: bool = False,
        **options: Any,
    ) -> ImportReport:
        """Use Path for file upload and strings only for authorized sessions."""
        if isinstance(source, Path):
            result = await self._client.import_file(
                source, duplicates=duplicates, preview=preview, **options
            )
        else:
            result = await self._client.import_accounts(
                source, duplicates=duplicates, preview=preview, **options
            )
        return ImportReport.model_validate(result)

    async def import_many(
        self, sources: Sequence[str | Path], **options: Any
    ) -> AsyncIterator[ImportItem]:
        """Yield one progress item per source. Close the iterator to stop before the next import."""
        from .errors import GatewayError

        for index, source in enumerate(tuple(sources)):
            try:
                result = await self.import_sessions(source, **options)
            except GatewayError as exc:
                yield ImportItem(index=index, status="error", error=str(exc.code))
                continue
            for item in result.items:
                yield item.model_copy(update={"index": index})
            for error in result.errors:
                yield ImportItem(index=index, status="error", error=error.get("error"))
            if not result.items and not result.errors:
                yield ImportItem(index=index, status="skipped")

    async def delete(self, identifier: int | str) -> bool:
        return bool((await self._client.delete_account(identifier))["deleted"])


class Batches(_Resource):
    async def list(self, **filters: Any) -> List[Batch]:
        return [
            Batch.model_validate(b) for b in await self._client.list_batches(**filters)
        ]

    async def create(self, name: str, **options: Any) -> Batch:
        return Batch.model_validate(await self._client.create_batch(name, **options))

    async def delete(self, batch: int | str) -> dict:
        return await self._client.delete_batch(batch)


class Projects(_Resource):
    async def list(self) -> List[Project]:
        return [Project.model_validate(p) for p in await self._client.list_projects()]


class Proxies(_Resource):
    async def add(self, proxy: Any, **options: Any) -> Proxy:
        return Proxy.model_validate(await self._client.add_proxy(proxy, **options))

    async def check(self, proxy_ids: Sequence[int], **options: Any) -> List[dict]:
        if not proxy_ids:
            return []
        return await self._client.check_proxies(proxy_ids=proxy_ids, **options)

    async def delete(self, proxy_id: int, *, reassign_accounts: bool = True) -> dict:
        return await self._client.remove_proxy(
            proxy_id, reassign_accounts=reassign_accounts
        )

    async def list(self, **filters: Any) -> List[Proxy]:
        return [
            Proxy.model_validate(p) for p in await self._client.list_proxies(**filters)
        ]

    async def get(self, proxy_id: int) -> Proxy:
        return Proxy.model_validate(await self._client.get_proxy(proxy_id))

    async def iter(self, *, limit: int = 100, **filters: Any) -> AsyncIterator[Proxy]:
        after = 0
        while True:
            rows = await self.list(limit=limit, after_id=after, **filters)
            for row in rows:
                yield row
            if len(rows) < limit:
                break
            after = rows[-1].id


class Jobs(_Resource):
    async def get(self, job_id: int) -> Job:
        return Job.model_validate(await self._client.get_job(job_id))

    async def list(self, **filters: Any) -> List[Job]:
        return [Job.model_validate(j) for j in await self._client.list_jobs(**filters)]

    async def iter(self, *, limit: int = 100, **filters: Any) -> AsyncIterator[Job]:
        after = 0
        while True:
            rows = await self.list(limit=limit, after_id=after, **filters)
            for row in rows:
                yield row
            if len(rows) < limit:
                break
            after = rows[-1].id

    async def cancel(self, job_id: int) -> dict:
        return await self._client.cancel_job(job_id)

    async def events(self, job_id: int) -> List[dict]:
        return await self._client._request_json("GET", f"/v1/jobs/{job_id}/events")

    async def schedule(self, job_type: str, run_at: datetime, **options: Any) -> Job:
        return Job.model_validate(
            await self._client.schedule_job(job_type, run_at, **options)
        )


class Flows(_Resource):
    def handle(self, run_id: str) -> FlowHandle:
        from .handles import FlowHandle

        return FlowHandle(self._client, run_id)

    def exploration(self, run_id: str) -> ExplorationHandle:
        from .handles import ExplorationHandle

        return ExplorationHandle(self._client, run_id)

    async def get(self, run_id: str) -> FlowRun:
        return FlowRun.model_validate(await self._client.get_flow(run_id))

    async def list(self, **filters: Any) -> List[FlowRun]:
        return [
            FlowRun.model_validate(j)
            for j in await self._client.list_bot_flows(**filters)
        ]

    async def iter(self, *, limit: int = 100, **filters: Any) -> AsyncIterator[FlowRun]:
        after = ""
        while True:
            rows = await self.list(limit=limit, after_id=after, **filters)
            for row in rows:
                yield row
            if len(rows) < limit:
                break
            after = rows[-1].id


class Operations(_Resource):
    async def get(
        self, operation_id: str, *, account_id: int | None = None
    ) -> OperationReceipt:
        params = {} if account_id is None else {"account_id": account_id}
        return OperationReceipt.model_validate(
            await self._client._request_json(
                "GET", f"/v1/operations/{operation_id}", params=params
            )
        )


class Events(_Resource):
    async def watch(
        self,
        patterns: str | Sequence[str] = "*",
        *,
        since_id: int = 0,
        sse: bool = False,
        **filters: Any,
    ) -> AsyncIterator[FoundryEvent]:
        """Reconnect on transport failures. Reload state upon stream.resync_required before requesting another event."""
        import websockets

        connect = self._client.subscribe_sse if sse else self._client.subscribe
        delay = 0.25
        while True:
            try:
                async for event in connect(patterns, since_id=since_id, **filters):
                    yield event
                    since_id = (
                        event.data["resume_after_snapshot"]
                        if event.type == "stream.resync_required"
                        else event.id
                    )
                    delay = 0.25
            except (OSError, httpx.TransportError, websockets.ConnectionClosed):
                pass
            await asyncio.sleep(delay)
            delay = min(10, delay * 2)


class Sessions:
    def __init__(self, account: RemoteAccountClient):
        self._account = account

    async def list(self) -> List[dict]:
        return await self._account.get_sessions()

    async def guard(self, **settings: Any) -> dict:
        return await self._account.set_session_guard(**settings)


class Channels:
    def __init__(self, account: RemoteAccountClient):
        self._account = account

    async def list(self, *, only_admin: bool = True) -> List[dict]:
        return await self._account.list_channels(only_admin=only_admin)

    async def publish(
        self, channel: Any, spec: ChannelPostSpec, **options: Any
    ) -> dict:
        return await self._account.publish_post(channel, spec, **options)
