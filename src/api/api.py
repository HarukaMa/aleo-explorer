import asyncio
import contextlib
import logging
import os
import time
from typing import Any, Iterator

import aiohttp
import uvicorn
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.middleware.cors import CORSMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from db import Database
from middleware.api_filter import APIFilterMiddleware
from middleware.api_quota import APIQuotaMiddleware
from middleware.asgi_logger import AccessLoggerMiddleware
from middleware.server_timing import ServerTimingMiddleware
from util.cache import Cache
from util.set_proc_title import set_thread_title
from .address_routes import address_staking_route, address_delegated_route, address_program_id_route
from .execute_routes import preview_finalize_route
from .mapping_routes import mapping_route, mapping_list_route, mapping_value_list_route, mapping_key_count_route
from .solution_routes import solution_by_id_route
from .utils import get_remote_height


class UvicornServer(uvicorn.Server):

    def install_signal_handlers(self):
        pass

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield

async def status_route(request: Request):
    session = request.app.state.session
    db: Database = request.app.state.db
    version = request.path_params["version"]
    if version < 2:
        return JSONResponse({"error": "This endpoint is not supported in this version"}, status_code=400)
    node_height = None
    reference_height = None
    if rpc_root := os.environ.get("RPC_URL_ROOT"):
        node_height = await get_remote_height(session, rpc_root)
    if ref_rpc_root := os.environ.get("REF_RPC_URL_ROOT"):
        reference_height = await get_remote_height(session, ref_rpc_root)
    latest_block_height = await db.get_latest_height()
    latest_block_timestamp = await db.get_latest_block_timestamp()
    res = {
        "server_time": int(time.time()),
        "latest_block_height": latest_block_height,
        "latest_block_timestamp": latest_block_timestamp,
        "node_height": node_height,
        "reference_height": reference_height,
    }
    return JSONResponse(res)


routes = [
    Route("/v{version:int}/address/staking_info/{address}", address_staking_route),
    Route("/v{version:int}/address/delegated/{address}", address_delegated_route),
    Route("/v{version:int}/address/program_id/{address}", address_program_id_route),
    Route("/v{version:int}/mapping/get_value/{program_id}/{mapping}/{key}", mapping_route),
    Route("/v{version:int}/mapping/list_program_mappings/{program_id}", mapping_list_route),
    Route("/v{version:int}/mapping/list_program_mapping_values/{program_id}/{mapping}", mapping_value_list_route),
    Route("/v{version:int}/mapping/get_key_count/{program_id}/{mapping}", mapping_key_count_route),
    Route("/v{version:int}/simulate_execution/finalize", preview_finalize_route, methods=["POST"]),
    Route("/v{version:int}/solution/{solution_id}", solution_by_id_route),
    Route("/v{version:int}/status", status_route),

]

async def startup():
    async def noop(_: Any): pass

    # different thread so need to get a new database instance
    db = Database(server=os.environ["DB_HOST"], user=os.environ["DB_USER"], password=os.environ["DB_PASS"],
                  database=os.environ["DB_DATABASE"], schema=os.environ["DB_SCHEMA"],
                  message_callback=noop)
    await db.connect()
    app.state.db = db
    app.state.program_cache = Cache()
    app.state.mapping_key_count_cache = Cache(max_lifetime=15, max_size=256, refresh_on_get=False)
    app.state.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=1))
    set_thread_title("aleo-explorer: api")

async def shutdown() -> None:
    # noinspection PyUnresolvedReferences
    session = getattr(app.state, "session", None)
    if session is not None:
        await session.close()
    # noinspection PyUnresolvedReferences
    db = getattr(app.state, "db", None)
    if db is not None:
        await db.close()

log_format = '\033[92mAPI\033[0m: \033[94m%(client_addr)s\033[0m - - %(t)s \033[96m"%(request_line)s"\033[0m \033[93m%(s)s\033[0m %(B)s "%(f)s" "%(a)s" %(L)s'
# noinspection PyTypeChecker
app = Starlette(
    debug=True if os.environ.get("DEBUG") else False,
    routes=routes,
    on_startup=[startup],
    on_shutdown=[shutdown],
    middleware=[
        Middleware(AccessLoggerMiddleware, format=log_format, logger_name="api"),
        Middleware(CORSMiddleware, allow_origins=['*']),
        Middleware(ServerTimingMiddleware),
        Middleware(APIQuotaMiddleware),
        Middleware(APIFilterMiddleware),
    ]
)


async def run(stop_event: asyncio.Event | None = None):
    host = os.environ.get("API_HOST", "127.0.0.1")
    port = int(os.environ.get("API_PORT", 8001))
    config = uvicorn.Config(
        "api:app", reload=True, log_level="info", host=host, port=port,
        forwarded_allow_ips=["127.0.0.1", "::1", "10.0.4.1", "10.0.5.1"]
    )
    logging.getLogger("uvicorn.access").handlers = []
    server = UvicornServer(config=config)

    watcher: asyncio.Task[None] | None = None
    if stop_event is not None:
        event = stop_event

        async def watch_stop() -> None:
            await event.wait()
            server.should_exit = True

        watcher = asyncio.create_task(watch_stop())
    try:
        await server.serve()
    finally:
        if watcher is not None:
            watcher.cancel()
            try:
                await watcher
            except asyncio.CancelledError:
                pass
