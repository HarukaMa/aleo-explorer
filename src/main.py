import asyncio
import decimal
import gc
import platform
import signal
from types import FrameType

from dotenv import load_dotenv

from explorer import Explorer
from util.set_proc_title import set_proc_title, set_thread_title

load_dotenv()


async def main():
    if platform.python_implementation() == "CPython":
        # https://mkennedy.codes/posts/python-gc-settings-change-this-and-make-your-app-go-20pc-faster/
        # Clean up what might be garbage so far.
        gc.collect(2)
        # Exclude current items from future GC.
        gc.freeze()

        allocs, gen1, gen2 = gc.get_threshold()
        allocs = 200_000  # Start the GC sequence every 200K not 700 allocations.
        gen1 = gen1 * 5
        gen2 = gen2 * 5
        gc.set_threshold(allocs, gen1, gen2)

    set_proc_title("aleo-explorer")
    set_thread_title("aleo-explorer: main")
    decimal.getcontext().prec = 80
    e = Explorer()
    e.start()
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    def signal_handler(_signum: int, _frame: FrameType | None) -> None:
        loop.call_soon_threadsafe(stop_event.set)

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            try:
                signal.signal(sig, signal_handler)
            except (ValueError, OSError):
                pass

    try:
        await stop_event.wait()
    except (asyncio.CancelledError, KeyboardInterrupt):
        pass
    finally:
        print("shutting down...")
        try:
            await asyncio.wait_for(e.stop(), timeout=10)
        except (asyncio.TimeoutError, asyncio.CancelledError, KeyboardInterrupt):
            pass


if __name__ == "__main__":
    asyncio.run(main())
