# Foundry SDK

**For coding agents** — run `python -m foundry_sdk guide` offline, `python -m foundry_sdk list` for the index and `python -m foundry_sdk publish_post` for a specific contract. The SDK wheel includes GUIDE.md and API.md. The release ZIP also contains AGENTS.md and openapi.json for the built-in HTTP routes. The exported schema documents middleware authentication. WebSocket events and dynamically installed plugin routes are separate.


Async Python 3.12+ client for Foundry Gateway. Install the SDK wheel in each service. Only the Gateway needs a database, session keys and a Telegram connection. Use a private network and TLS. The Gateway token grants full administrator access.

```python
import asyncio
import os
from foundry_sdk import FoundryClient

async def main():
    async with FoundryClient(os.environ["FOUNDRY_URL"], token=os.environ["FOUNDRY_API_TOKEN"]) as client:
        print(await client.health_ping())

asyncio.run(main())
```

Use the matching SDK and Gateway versions. For raw TL calls, get_input_entity, upload_file returning a TL object, native entity objects and typed Telegram RPC exceptions, install the matching Legithon wheel (1.42.0.post2) as well. Keep the upstream Telethon distribution separate. Without Legithon, use JSON entity dictionaries and catch RemoteRPCError for Telegram errors.

For bot automation use `account.inspect_bot` for passive inspection, `account.conversation` for interactive logic, and `await account.start_flow(bot, flow, run_id=run_id)` for a durable Gateway run. Check progress with `run = client.flows.handle(run_id)` and `await run.wait()`. See `python -m foundry_sdk guide` for an example and the recovery rules.
