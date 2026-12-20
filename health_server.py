from __future__ import annotations

import os
from aiohttp import web


async def start_health_server() -> web.AppRunner:
    port = int(os.environ.get("PORT", "10000"))

    app = web.Application()

    async def healthz(_request: web.Request) -> web.Response:
        return web.Response(text="ok")

    app.router.add_get("/", healthz)
    app.router.add_get("/healthz", healthz)

    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=port)
    await site.start()
    return runner
