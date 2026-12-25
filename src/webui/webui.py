import asyncio
import contextlib
import logging
from typing import Iterator

import uvicorn
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.responses import FileResponse
from starlette.routing import Route, Mount
from starlette.staticfiles import StaticFiles

from middleware.asgi_logger import AccessLoggerMiddleware
from middleware.htmx import HtmxMiddleware
from middleware.minify import MinifyMiddleware
from middleware.server_timing import ServerTimingMiddleware
from util.set_proc_title import set_thread_title
from .chain_routes import *
from .error_routes import *
from .program_routes import *
from .proving_routes import *
from .utils import out_of_sync_check


class UvicornServer(uvicorn.Server):

    def install_signal_handlers(self):
        pass

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield


@htmx_template("index.jinja2")
async def index_route(request: Request):
    db: Database = request.app.state.db
    recent_blocks, network_speed, validators, participation_rate, sync_info, latest_block = await asyncio.gather(
        db.get_recent_blocks_fast(),
        db.get_network_speed(),
        db.get_current_validator_count(),
        db.get_network_participation_rate(),
        out_of_sync_check(request.app.state.session, db),
        db.get_latest_block_summary(),
    )
    ctx = {
        "latest_block": latest_block,
        "recent_blocks": recent_blocks,
        "network_speed": network_speed,
        "validators": validators,
        "participation_rate": participation_rate,
        "sync_info": sync_info,
    }
    return ctx, {'Cache-Control': 'public, max-age=10'}


@htmx_template("tools.jinja2")
async def tools_route(request: Request):
    return {}, {'Cache-Control': 'public, max-age=3600'}


@htmx_template("faq.jinja2")
async def faq_route(request: Request):
    return {}, {'Cache-Control': 'public, max-age=3600'}


@htmx_template("feedback.jinja2")
async def feedback_route(request: Request):
    if request.method == "POST":
        form = await request.form()
        contact = form.get("contact")
        content = form.get("content")
    else:
        contact = ""
        content = ""
    success = request.query_params.get("success")
    message = request.query_params.get("message")
    ctx = {
        "success": success,
        "message": message,
        "contact": contact,
        "content": content,
    }
    return ctx, {'Cache-Control': 'public, max-age=3600'}


async def submit_feedback_route(request: Request):
    db: Database = request.app.state.db
    form = await request.form()
    contact = form.get("contact")
    if isinstance(contact, UploadFile):
        return RedirectResponse(url="/feedback?message=Invalid contact")
    if contact == "" or contact is None:
        contact = "Anonymous"
    content = form.get("content")
    if not content or isinstance(content, UploadFile):
        return RedirectResponse(url="/feedback?message=Invalid content")
    turnstile_response = form.get("cf-turnstile-response")
    async with aiohttp.ClientSession() as session:
        data = {
            "secret": os.environ.get("TURNSTILE_SECRET_KEY"),
            "response": turnstile_response,
        }
        async with session.post("https://challenges.cloudflare.com/turnstile/v0/siteverify", data=data) as resp:
            if not resp.ok:
                return RedirectResponse(url="/feedback?message=Failed to verify captcha")
            json = await resp.json()
            if not json["success"]:
                return RedirectResponse(url=f"/feedback?message=Failed to verify captcha: {json['error-codes']}")
    await db.save_feedback(contact, content)
    return RedirectResponse(url="/feedback?success=1", status_code=303)


@htmx_template("privacy.jinja2")
async def privacy_route(request: Request):
    return {}, {'Cache-Control': 'public, max-age=3600'}

@htmx_template("changelog.jinja2")
async def changelog_route(request: Request):
    return {}, {'Cache-Control': 'public, max-age=600'}

async def robots_route(_: Request):
    return FileResponse("webui/robots.txt", headers={'Cache-Control': 'public, max-age=3600'})


routes = [
    Route("/", index_route),
    # Blockchain
    Route("/block", block_route),
    Route("/validators", validators_route),
    Route("/transaction", transaction_route),
    Route("/transition", transition_route),
    Route("/search", search_route),
    Route("/blocks", blocks_route),
    Route("/unconfirmed_transactions", unconfirmed_transactions_route),
    Route("/nodes", nodes_route),
    Route("/solution", solution_route),
    Route("/tokens", tokens_route),
    # Programs
    Route("/programs", programs_route),
    Route("/program", program_route),
    Route("/similar_programs", similar_programs_route),
    Route("/upload_source", upload_source_route, methods=["GET", "POST"]),
    Route("/submit_source", submit_source_route, methods=["POST"]),
    # Proving
    Route("/calc", calc_route),
    Route("/incentive", incentive_route),
    Route("/address", address_route),
    Route("/address_solution", address_solution_route),
    # Other
    Route("/tools", tools_route),
    Route("/faq", faq_route),
    Route("/feedback", feedback_route, methods=["GET", "POST"]),
    Route("/submit_feedback", submit_feedback_route, methods=["POST"]),
    Route("/privacy", privacy_route),
    Route("/changelog", changelog_route),
    Route("/robots.txt", robots_route),
    Route("/cf", cloudflare_error_page),
    Mount("/static", StaticFiles(directory="webui/static"), name="static"),
    Route("/favicon.ico", lambda _: FileResponse("webui/static/favicon.ico"))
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
    app.state.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=1))
    set_thread_title("aleo-explorer: webui")

async def shutdown() -> None:
    # noinspection PyUnresolvedReferences
    session = getattr(app.state, "session", None)
    if session is not None:
        await session.close()
    # noinspection PyUnresolvedReferences
    db = getattr(app.state, "db", None)
    if db is not None:
        await db.close()

log_format = '\033[92mACCESS\033[0m: \033[94m%(client_addr)s\033[0m - - %(t)s \033[96m"%(request_line)s"\033[0m \033[93m%(s)s\033[0m %(B)s "%(f)s" "%(a)s" %(L)s \033[95m%(htmx)s\033[0m'
# noinspection PyTypeChecker
app = Starlette(
    debug=True if os.environ.get("DEBUG") else False,
    routes=routes,
    on_startup=[startup],
    on_shutdown=[shutdown],
    exception_handlers=exc_handlers,
    middleware=[
        Middleware(AccessLoggerMiddleware, format=log_format, logger_name="webui"),
        Middleware(HtmxMiddleware),
        Middleware(MinifyMiddleware),
        Middleware(ServerTimingMiddleware),
    ]
)


async def run(stop_event: asyncio.Event | None = None):
    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", 8000))
    config = uvicorn.Config(
        "webui:app", reload=True, log_level="info", host=host, port=port,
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

async def run_profile():
    config = uvicorn.Config("webui:app", reload=True, log_level="info", port=8888)
    await uvicorn.Server(config).serve()
