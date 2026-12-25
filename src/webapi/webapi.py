import asyncio
import contextlib
import logging
import os
from typing import Any, Iterator

import aiohttp
import uvicorn
from dotenv import load_dotenv
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.routing import Route

from db import Database
from middleware.asgi_logger import AccessLoggerMiddleware
from middleware.auth import AuthMiddleware
from middleware.server_timing import ServerTimingMiddleware
from node.light_node import LightNodeState
from util.set_proc_title import set_thread_title
from .address_routes import address_route, ans_route
from .chain_routes import blocks_route, get_summary, recent_blocks_route, index_update_route, block_route, search_route, \
    transaction_route, transactions_route, \
    validators_route, transition_route, solution_route, nodes_route, calc_route
from .error_routes import bad_request, not_found, internal_error
from .program_routes import programs_route, program_route, similar_programs_route
from .utils import public_cache_seconds, out_of_sync_check, CJSONResponse

load_dotenv()

class UvicornServer(uvicorn.Server):

    def install_signal_handlers(self):
        pass

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield

async def index_route(request: Request):
    return CJSONResponse({"hello": "world"})

@public_cache_seconds(10)
async def sync_info_route(request: Request):
    db: Database = request.app.state.db
    sync_info = await out_of_sync_check(request.app.state.session, db)
    return CJSONResponse(sync_info)

@public_cache_seconds(5)
async def summary_route(request: Request):
    db: Database = request.app.state.db
    return CJSONResponse(await get_summary(db))

async def feedback_route(request: Request):
    db: Database = request.app.state.db
    data = await request.json()
    contact = data.get("contact")
    content = data.get("content")
    await db.save_feedback(contact, content)
    return CJSONResponse({"success": True})

routes = [
    Route("/", index_route),
    Route("/sync", sync_info_route),
    Route("/summary", summary_route),
    Route("/feedback", feedback_route, methods=["POST"]),

    Route("/block/recent", recent_blocks_route),
    Route("/block/index_update", index_update_route),

    Route("/blocks", blocks_route),
    Route("/block/{height}", block_route),
    Route("/validators", validators_route),
    Route("/transactions", transactions_route),
    Route("/transaction/{id}", transaction_route),
    Route("/transition/{id}", transition_route),
    Route("/solution/{id}", solution_route),
    Route("/search", search_route),
    Route("/nodes", nodes_route),
    Route("/calc", calc_route),

    Route("/programs", programs_route),
    Route("/program/{id}", program_route),
    Route("/program/{id}/{edition}", program_route),
    Route("/similar_programs/{id}", similar_programs_route),
    Route("/similar_programs/{id}/{edition}", similar_programs_route),

    Route("/address/{address}", address_route),
    Route("/ans/{name}", ans_route),
]

exc_handlers = {
    400: bad_request,
    404: not_found,
    550: internal_error,
}

async def startup():
    async def noop(_: Any): pass

    # different thread so need to get a new database instance
    db = Database(server=os.environ["DB_HOST"], user=os.environ["DB_USER"], password=os.environ["DB_PASS"],
                  database=os.environ["DB_DATABASE"], schema=os.environ["DB_SCHEMA"],
                  message_callback=noop)
    await db.connect()
    # noinspection PyUnresolvedReferences
    app.state.db = db
    # noinspection PyUnresolvedReferences
    app.state.lns.connect(os.environ.get("P2P_NODE_HOST", "127.0.0.1"), int(os.environ.get("P2P_NODE_PORT", "4133")), None)
    app.state.lns.start_listener()
    app.state.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=1))
    set_thread_title("aleo-explorer: webapi")

async def shutdown() -> None:
    # noinspection PyUnresolvedReferences
    lns = getattr(app.state, "lns", None)
    if lns is not None:
        await lns.shutdown()
    # noinspection PyUnresolvedReferences
    session = getattr(app.state, "session", None)
    if session is not None:
        await session.close()
    # noinspection PyUnresolvedReferences
    db = getattr(app.state, "db", None)
    if db is not None:
        await db.close()

log_format = '\033[92mWEB\033[0m: \033[94m%(client_addr)s\033[0m - - %(t)s \033[96m"%(request_line)s"\033[0m \033[93m%(s)s\033[0m %(B)s "%(f)s" "%(a)s" %(L)s'
# noinspection PyTypeChecker
app = Starlette(
    debug=True if os.environ.get("DEBUG") else False,
    routes=routes,
    on_startup=[startup],
    on_shutdown=[shutdown],
    exception_handlers=exc_handlers,
    middleware=[
        Middleware(AccessLoggerMiddleware, format=log_format, logger_name="webapi"),
        Middleware(ServerTimingMiddleware),
        Middleware(AuthMiddleware, token=os.environ.get("WEBAPI_TOKEN", "")),
    ]
)

async def run(stop_event: asyncio.Event | None = None):
    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("WEBAPI_PORT", 8002))
    config = uvicorn.Config(
        "webapi:app", reload=True, log_level="info", host=host, port=port,
        forwarded_allow_ips=["127.0.0.1", "::1", "10.0.4.1", "10.0.5.1"]
    )
    logging.getLogger("uvicorn.access").handlers = []
    server = UvicornServer(config=config)
    # noinspection PyUnresolvedReferences
    app.state.lns = LightNodeState()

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

async def run_profile():
    config = uvicorn.Config("webapi:app", reload=True, log_level="info", port=8888)
    await uvicorn.Server(config).serve()
