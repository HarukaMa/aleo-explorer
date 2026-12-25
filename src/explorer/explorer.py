import asyncio
import os
import traceback
from sys import stdout

from aleo_types import Block, BlockHash
from api import api
from db import Database
from interpreter.interpreter import init_builtin_program
# from node.light_node import LightNodeState
from node import Network
from node import Node
#from rdb import RocksDB
from util.global_cache import MappingCache
from webapi import webapi
from webui import webui
from .types import Request, Message, ExplorerRequest


class Explorer:

    def __init__(self):
        self.task = None
        self.stop_event = asyncio.Event()
        self.server_tasks: list[asyncio.Task[None]] = []
        self.message_queue: asyncio.Queue[Message] = asyncio.Queue()
        self.node = None
        self.db = Database(server=os.environ["DB_HOST"], user=os.environ["DB_USER"], password=os.environ["DB_PASS"],
                           database=os.environ["DB_DATABASE"], schema=os.environ["DB_SCHEMA"],
                           message_callback=self.message)

        # states
        self.dev_mode = False
        self.latest_height = 0
        self.latest_block_hash: BlockHash = Network.genesis_block.block_hash

    def start(self):
        self.task = asyncio.create_task(self.main_loop())

    async def stop(self) -> None:
        self.stop_event.set()
        if self.node is not None:
            await self.node.shutdown()
        if self.task is not None and not self.task.done():
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
        pending = [task for task in self.server_tasks if not task.done()]
        if pending:
            try:
                await asyncio.wait_for(asyncio.gather(*pending, return_exceptions=True), timeout=5)
            except asyncio.TimeoutError:
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
        await self.db.close()

    async def message(self, msg: Message):
        await self.message_queue.put(msg)

    async def node_request(self, request: ExplorerRequest):
        if isinstance(request, Request.GetLatestHeight):
            return self.latest_height
        elif isinstance(request, Request.ProcessUnconfirmedTransaction):
            await self.db.save_unconfirmed_transaction(request.tx)
        elif isinstance(request, Request.ProcessBlock):
            await self.add_block(request.block)
        elif isinstance(request, Request.GetBlockByHeight):
            return await self.db.get_block_by_height(request.height)
        elif isinstance(request, Request.GetBlockHashByHeight):
            if request.height == self.latest_height:
                return self.latest_block_hash
            return await self.db.get_block_hash_by_height(request.height)
        elif isinstance(request, Request.GetBlockHeaderByHeight):
            return await self.db.get_block_header_by_height(request.height)
        elif isinstance(request, Request.RevertToBlock):
            raise NotImplementedError
        elif isinstance(request, Request.GetDevMode):
            return self.dev_mode
        else:
            print("unhandled explorer request")

    async def check_genesis(self):
        height = await self.db.get_latest_height()
        if height is None:
            if self.dev_mode:
                await self.add_block(Network.dev_genesis_block)
            else:
                await self.add_block(Network.genesis_block)

    async def main_loop(self):
        try:
            await self.db.connect()
            await self.db.migrate()
            MappingCache(self.db)
            await self.check_clear()
            await self.check_dev_mode()
            for program, edition, activation_height in Network.builtin_programs:
                if activation_height is not None:
                    await init_builtin_program(self.db, program, edition, activation_height)
            await self.check_genesis()
            if await self.db.check_dirty():
                if not os.path.exists("revert_flag"):
                    open("revert_flag", "w").close()
            await self.check_revert()
            await MappingCache().pre_populate()
            latest_height = await self.db.get_latest_height()
            if latest_height is None:
                raise ValueError("no block in database")
            self.latest_height = latest_height
            latest_block_hash = await self.db.get_block_hash_by_height(self.latest_height)
            if latest_block_hash is None:
                raise ValueError("no block in database")
            self.latest_block_hash = latest_block_hash
            print(f"latest height: {self.latest_height}")
            self.server_tasks = [
                asyncio.create_task(webapi.run(self.stop_event)),
                asyncio.create_task(webui.run(self.stop_event)),
                asyncio.create_task(api.run(self.stop_event)),
            ]
            if rocksdb_dir := os.environ.get("SYNC_ROCKSDB"):
                self.sync_from_rocksdb(rocksdb_dir)
                node_sync = False
            else:
                node_sync = True
            self.node = Node(node_sync, explorer_message=self.message, explorer_request=self.node_request)
            await self.node.connect(os.environ.get("P2P_NODE_HOST", "127.0.0.1"), int(os.environ.get("P2P_NODE_PORT", "4133")))
            while True:
                msg = await self.message_queue.get()
                match msg.type:
                    case Message.Type.NodeConnectError:
                        print("node connect error:", msg.data)
                    case Message.Type.NodeConnected:
                        print("node connected")
                    case Message.Type.NodeDisconnected:
                        print("node disconnected")
                    case Message.Type.DatabaseConnectError:
                        print("database connect error:", msg.data)
                    case Message.Type.DatabaseConnected:
                        print("database connected")
                    case Message.Type.DatabaseDisconnected:
                        print("database disconnected")
                    case Message.Type.DatabaseError:
                        print("database error:", msg.data)
                    case Message.Type.DatabaseBlockAdded:
                        # maybe do something later?
                        pass
        except Exception as e:
            print("explorer error:", e)
            traceback.print_exc()
            raise

    async def add_block(self, block: Block):
        if block in [Network.genesis_block, Network.dev_genesis_block]:
            await self.db.save_block(block)
            return
        if block.previous_hash != self.latest_block_hash:
            print(f"ignoring block {block} because previous block hash does not match")
        else:
            print(f"adding block {block}")
            await self.db.save_block(block)
            self.latest_height = block.header.metadata.height
            self.latest_block_hash = block.block_hash

    async def get_latest_block(self):
        return await self.db.get_latest_block()

    async def check_dev_mode(self):
        dev_mode = os.environ.get("DEV_MODE", "")
        if dev_mode == "1":
            self.dev_mode = True

        if await self.db.get_latest_height() is not None:
            db_genesis = await self.db.get_block_by_height(0)
            if db_genesis is None:
                return
            if self.dev_mode:
                genesis_block = Network.dev_genesis_block
            else:
                genesis_block = Network.genesis_block
            if db_genesis.header.transactions_root != genesis_block.header.transactions_root:
                await self.clear_database()

    async def clear_database(self):
        print("The current database has a different genesis block!\nPress Ctrl+C to abort, or wait 10 seconds to clear the database.")
        i = 10
        while i > 0:
            print(f"\x1b[G\x1b[2K!!! Clearing database in {i} seconds !!!", end="")
            stdout.flush()
            await asyncio.sleep(1)
            i -= 1
        print("\x1b[G\x1b[2K!!! Clearing database now !!!")
        stdout.flush()
        await self.db.clear_database()

    async def check_revert(self):
        if os.path.exists("revert_flag") and os.path.isfile("revert_flag"):
            try:
                try:
                    with open("revert_flag", "r") as f:
                        height = int(f.read())
                except ValueError:
                    height = None
                os.remove("revert_flag")
                await self.db.revert_to_last_backup(height)
            except OSError as e:
                print("Cannot remove revert_flag:", e)

    async def check_clear(self):
        if os.path.exists("clear_flag") and os.path.isfile("clear_flag"):
            try:
                os.remove("clear_flag")
            except OSError as e:
                print("Cannot remove clear_flag:", e)
            await self.db.clear_database()

    def sync_from_rocksdb(self, rocksdb_dir: str):
        try:
            import rocksdbpy
        except ImportError:
            print("rocksdb-py not installed, cannot sync from rocksdb")
            return

        print("syncing from local rocksdb")
        rdb = RocksDB(rocksdb_dir)
        _ = asyncio.create_task(self.sync_task(rdb))


    async def sync_task(self, rdb: "RocksDB"):
        latest_height = await self.db.get_latest_height()
        if latest_height is None:
            raise RuntimeError("no block in database")
        height = latest_height + 1
        while True:
            rdb.catch_up()
            try:
                while block := rdb.get_block(height):
                    await self.add_block(block)
                    height += 1
            except Exception as e:
                print("sync error:", e)
                traceback.print_exc()
                await asyncio.sleep(59)
            await asyncio.sleep(1)
