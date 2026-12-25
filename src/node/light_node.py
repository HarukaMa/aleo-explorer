import asyncio
import os
import random
import struct
import time
from io import BytesIO
from typing import Optional, Any, cast

import aiohttp
import aleo_explorer_rust
import requests

from aleo_types import ChallengeRequest, NodeType, u16, u64, Frame, Message, ChallengeResponse, \
    PeerRequest, Ping, PeerResponse, Pong, bool_, BlockLocators, Address, Signature, Option, Data, Vec, FixedSize, u8, \
    u32, Disconnect, BlockHash
from . import Network


_locator_size = 4 + BlockHash.size


def parse_ping(frame: bytes) -> tuple[NodeType, int | None]:
    # dispatch_frame already checked the two-byte tag.
    _, node, marker = struct.unpack_from("<IBB", frame, 2)
    node_type = NodeType(node)
    if marker == 0:
        if len(frame) != 8:
            raise ValueError("trailing ping data")
        return node_type, None
    if marker not in (1, 2):
        raise ValueError("invalid block locators marker")

    recents, = struct.unpack_from("<I", frame, 8)
    checkpoints_offset = 12 + recents * _locator_size
    checkpoints, = struct.unpack_from("<I", frame, checkpoints_offset)
    trailer_size = 4 if marker == 2 else 0
    end = checkpoints_offset + 4 + checkpoints * _locator_size + trailer_size
    if end > len(frame):
        raise struct.error("truncated ping")
    if end != len(frame):
        raise ValueError("trailing ping data")

    height = max(struct.unpack_from("<I", frame, offset)[0] for offset in range(12, checkpoints_offset, _locator_size))
    return node_type, height


class LightNodeState:
    def __init__(self):
        self.states: dict[str, dict[str, Any]] = {}
        self.nodes: dict[str, LightNode] = {}
        self.last_connect_attempt: dict[str, float] = {}

        # prevent infinite self connection loop
        r = requests.get("https://api.ipify.org/?format=json")
        self.self_ip = r.json()["ip"]
        print(f"self ip: {self.self_ip}")
        self.listener = LightNodeListener(self)

    def start_listener(self):
        self.listener.start()

    def connect(self, ip: str, port: int, node_type: Optional[NodeType]):
        if ip == self.self_ip and port == 14133:
            return
        key = ":".join([ip, str(port)])
        if key not in self.states:
            self.states[key] = {
                "last_ping": time.time(),
                "node_type": node_type,
                "direction": "disconnected",
            }
            self.nodes[key] = LightNode(self)
            self.nodes[key].connect(ip, port)
            self.last_connect_attempt[key] = time.time()
        else:
            connected = key in self.nodes
            if not connected:
                if node_type is not None:
                    self.states[key]["last_ping"] = time.time()
                    self.states[key]["node_type"] = node_type
                if time.time() - self.last_connect_attempt[key] > 60:
                    self.nodes[key] = LightNode(self)
                    self.nodes[key].connect(ip, port)
                    self.last_connect_attempt[key] = time.time()
                    self.states[key]["last_ping"] = time.time()
                    self.states[key]["height"] = None

    def incoming(self, ip: str, port: int, node: "LightNode"):
        key = ":".join([ip, str(port)])
        if key not in self.states:
            self.states[key] = {
                "last_ping": time.time(),
                "node_type": None,
                "direction": "disconnected",
            }
            self.nodes[key] = node
            self.last_connect_attempt[key] = time.time()

    def node_connected(self, ip: str, port: int, address: str, is_incoming: bool):
        key = ":".join([ip, str(port)])
        if key in self.states:
            self.states[key]["address"] = address
            self.states[key]["last_ping"] = time.time()
            if is_incoming:
                self.states[key]["direction"] = "incoming"
            else:
                self.states[key]["direction"] = "outgoing"

    def node_ping(self, ip: str, port: int, node_type: NodeType, height: Optional[int]):
        key = ":".join([ip, str(port)])
        if key in self.states:
            self.states[key]["last_ping"] = time.time()
            self.states[key]["node_type"] = node_type
            self.states[key]["height"] = height

    def node_peer_count(self, ip: str, port: int, peer_count: int):
        key = ":".join([ip, str(port)])
        if key in self.states:
            self.states[key]["peer_count"] = peer_count

    def node_height(self, ip: str, port: int, height: int):
        key = ":".join([ip, str(port)])
        if key in self.states:
            self.states[key]["height"] = height

    def disconnected(self, ip: str, port: int):
        key = ":".join([ip, str(port)])
        if key in self.states:
            if key in self.nodes:
                del self.nodes[key]
            self.states[key]["direction"] = "disconnected"

    def cleanup(self):
        outdated: list[str] = []
        for k, v in self.states.items():
            if time.time() - v["last_ping"] > 300:
                outdated.append(k)
        for k in outdated:
            del self.states[k]
            if k in self.nodes:
                self.nodes[k].close_outdated()
                del self.nodes[k]

    async def shutdown(self) -> None:
        await self.listener.stop()
        nodes = list(self.nodes.values())
        if nodes:
            await asyncio.gather(*(node.shutdown() for node in nodes), return_exceptions=True)
        self.nodes.clear()
        self.states.clear()

class LightNode:
    def __init__(self, state: LightNodeState, is_incoming: bool = False):
        self.state = state
        self.is_incoming = is_incoming

        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.ping_task: Optional[asyncio.Task[None]] = None
        self.worker_task: Optional[asyncio.Task[None]] = None
        self.ip: str
        self.port: int

        self.aiohttp_session: Optional[aiohttp.ClientSession] = None
        self.last_rest_query = 0

        self.nonce = u64(random.randint(0, 2 ** 64 - 1))
        self.log_enabled = bool(os.getenv("LIGHT_NODE_LOG", ""))

    def incoming(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.ip = writer.get_extra_info("peername")[0]
        self.port = writer.get_extra_info("peername")[1]
        self.worker_task = asyncio.create_task(self.__incoming_worker(reader, writer))

    def connect(self, ip: str, port: int):
        self.ip = ip
        self.port = port
        self.worker_task = asyncio.create_task(self.__worker(self.ip, self.port))

    async def __worker(self, host: str, port: int):
        self.log(f"connecting to {host}:{port}")
        try:
            source_ip = os.environ.get("SOURCE_IP")
            local_addr = (source_ip, 0) if source_ip else None
            self.reader, self.writer = await asyncio.wait_for(asyncio.open_connection(host, port, local_addr=local_addr), timeout=5)
        except Exception as e:
            self.log(f"connection to {host}:{port} failed: {e}")
            await self.close()
            return
        try:
            challenge_request = ChallengeRequest(
                version=Network.version,
                listener_port=u16(14134),
                node_type=NodeType.Prover,
                address=Address.loads("aleo1s3ws5tra87fjycnjrwsjcrnw2qxr8jfqqdugnf0xzqqw29q9m5pqem2u4t"),
                nonce=self.nonce,
                snarkos_sha=Vec[u8, FixedSize[40]](list(map(u8, b"\x00" * 40))),
            )
            await self.send_message(challenge_request)
            self.aiohttp_session = aiohttp.ClientSession(f"http://{self.ip}:3030", timeout=aiohttp.ClientTimeout(total=1))
            while True:
                try:
                    size = await self.reader.readexactly(4)
                except Exception as e:
                    self.log(f"connection to {host}:{port} closed: {e}")
                    raise Exception("connection closed")
                size = int.from_bytes(size, byteorder="little")
                try:
                    frame = await self.reader.readexactly(size)
                except Exception as e:
                    self.log(f"connection to {host}:{port} closed: {e}")
                    raise Exception("connection closed")
                await self.dispatch_frame(frame)
        except Exception as e:
            self.log(f"connection to {host}:{port} closed: {e}")
            await self.close()
            return

    async def __incoming_worker(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        host, port = writer.get_extra_info('peername')
        self.log(f"connection from {host}:{port}")
        self.reader = reader
        self.writer = writer
        try:
            self.aiohttp_session = aiohttp.ClientSession(f"http://{self.ip}:3030", timeout=aiohttp.ClientTimeout(total=1))
            while True:
                try:
                    size = await self.reader.readexactly(4)
                except Exception as e:
                    self.log(f"connection from {host}:{port} closed: {e}")
                    raise Exception("connection closed")
                size = int.from_bytes(size, byteorder="little")
                try:
                    frame = await self.reader.readexactly(size)
                except Exception as e:
                    self.log(f"connection from {host}:{port} closed: {e}")
                    raise Exception("connection closed")
                await self.dispatch_frame(frame)
        except Exception as e:
            self.log(f"connection from {host}:{port} closed: {e}")
            await self.close()
            return

    async def ping_task_func(self):
        while True:
            await asyncio.sleep(5)
            await self.send_ping()

    __handled_message_types = (
        Message.Type.ChallengeRequest,
        Message.Type.ChallengeResponse,
        Message.Type.PeerResponse,
        Message.Type.Disconnect,
    )

    async def dispatch_frame(self, frame: bytes):
        if len(frame) < 2:
            return
        try:
            message_type = Message.Type(int.from_bytes(frame[:2], "little"))
        except ValueError:
            return
        if message_type is Message.Type.Ping:
            node_type, height = parse_ping(frame)
            self.state.node_ping(self.ip, self.port, node_type, height)
            await self.send_message(Pong(is_fork=Option[bool_](None)))
            await self.send_message(PeerRequest())
            return
        if message_type not in self.__handled_message_types:
            return
        await self.parse_message(Frame.load(BytesIO(frame)))

    async def parse_message(self, frame: Frame):

        if isinstance(frame.message, ChallengeRequest):
            self.log(f"received challenge request from {self.ip}:{self.port}")
            msg = frame.message
            if self.is_incoming:
                self.port = int(msg.listener_port)
                self.state.incoming(self.ip, self.port, self)
            self.state.node_connected(self.ip, self.port, str(msg.address), self.is_incoming)
            resp_nonce = u64(random.randint(0, 2 ** 64 - 1))
            response = ChallengeResponse(
                genesis_header=Network.genesis_block.header,
                restrictions_id=Network.restrictions_id,
                signature=Data[Signature](Signature.load(BytesIO(aleo_explorer_rust.sign_nonce("APrivateKey1zkp2RWGDcde3efb89rjhME1VYA8QMxcxep5DShNBR6n8Yjh", msg.nonce.dump() + resp_nonce.dump())))),
                nonce=resp_nonce,
            )
            await self.send_message(response)
            self.log(f"sent challenge response to {self.ip}:{self.port}")

            if not self.is_incoming:
                await self.send_ping()
                self.ping_task = asyncio.create_task(self.ping_task_func())
                self.log(f"connection to {self.ip}:{self.port} established")
            else:
                challenge_request = ChallengeRequest(
                    version=Network.version,
                    listener_port=u16(14134),
                    node_type=NodeType.Prover,
                    address=Address.loads("aleo1s3ws5tra87fjycnjrwsjcrnw2qxr8jfqqdugnf0xzqqw29q9m5pqem2u4t"),
                    nonce=self.nonce,
                    snarkos_sha=Vec[u8, FixedSize[40]](list(map(u8, b"\x00" * 40))),
                )
                await self.send_message(challenge_request)
                self.log(f"sent challenge request to {self.ip}:{self.port}")

        elif isinstance(frame.message, ChallengeResponse):
            self.log(f"received challenge response from {self.ip}:{self.port}")
            if self.is_incoming:
                await self.send_ping()
                self.ping_task = asyncio.create_task(self.ping_task_func())
                self.log(f"connection from {self.ip}:{self.port} established")

        # case Message.Type.Pong:
        #     msg: Pong = frame.message
        #
        #     latest_block_height_of_peer = 0
        #     peer_block_locators = OrderedDict(sorted(msg.block_locators.items(), key=lambda k: k[0]))
        #     for block_height, (block_hash, _) in peer_block_locators.items():
        #         if block_height > latest_block_height_of_peer:
        #             latest_block_height_of_peer = block_height
        #
        #     peer_cumulative_weight = peer_block_locators[latest_block_height_of_peer][1].metadata.cumulative_weight
        #     self.state.node_pong(self.ip, self.port, latest_block_height_of_peer, peer_cumulative_weight)

        elif isinstance(frame.message, PeerResponse):
            msg = frame.message
            self.state.node_peer_count(self.ip, self.port, len(msg.peers))
            peer_types: dict[str, NodeType] = {}
            if time.time() - self.last_rest_query > 300:
                self.last_rest_query = time.time()
                try:
                    r = await cast(aiohttp.ClientSession, self.aiohttp_session).get(f"/{os.environ.get('NETWORK', 'unknown')}/peers/all/metrics")
                    if r.ok:
                        data = await r.json()
                        for p in data:
                            peer_types[p[0]] = NodeType[p[1]]
                except Exception:
                    pass
            self.log(f"Peers from {self.ip}:{self.port}: {msg.peers}")
            for peer in msg.peers:
                if str(peer) in peer_types:
                    peer_type = peer_types[str(peer)]
                else:
                    peer_type = None
                self.state.connect(str(peer[0].ip), peer[0].port, peer_type)
                if peer[1].value is not None:
                    self.state.node_height(str(peer[0].ip), peer[0].port, peer[1].value)

        elif isinstance(frame.message, Disconnect):
            msg = frame.message
            self.log(f"Disconnected from {self.ip}:{self.port}: {msg.reason.name}")

        else:
            pass

    async def send_ping(self):
        ping = Ping(
            version=Network.version,
            node_type=NodeType.Prover,
            block_locators=Option[BlockLocators](None),
            oldest_retained=Option[u32](None),
        )
        await self.send_message(ping)

    async def send_message(self, message: Message):
        if self.writer is None:
            raise Exception("connection is not established")
        frame = Frame(message=message)
        data = frame.dump()
        size = len(data)
        self.writer.write(size.to_bytes(4, "little") + data)
        await self.writer.drain()

    async def close(self):
        self.state.disconnected(self.ip, self.port)
        if self.ping_task is not None:
            self.ping_task.cancel()
        if self.writer is not None and not self.writer.is_closing():
            self.writer.close()
            await self.writer.wait_closed()
        if self.aiohttp_session is not None:
            await self.aiohttp_session.close()

    async def close_session(self):
        if self.aiohttp_session is not None:
            await self.aiohttp_session.close()

    async def shutdown(self) -> None:
        tasks: list[asyncio.Task[None]] = []
        for task in (self.worker_task, self.ping_task):
            if task is not None:
                task.cancel()
                tasks.append(task)
        self.worker_task = None
        self.ping_task = None
        if self.writer is not None:
            if not self.writer.is_closing():
                self.writer.close()
            try:
                await asyncio.wait_for(self.writer.wait_closed(), timeout=1)
            except (asyncio.TimeoutError, Exception):
                pass
        if self.aiohttp_session is not None and not self.aiohttp_session.closed:
            try:
                await self.aiohttp_session.close()
            except (asyncio.CancelledError, Exception):
                pass
        for task in tasks:
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    def close_outdated(self):
        if self.worker_task is not None:
            self.worker_task.cancel()
        if self.ping_task is not None:
            self.ping_task.cancel()
        if self.writer is not None and not self.writer.is_closing():
            self.writer.close()
        asyncio.create_task(self.close_session())

    def log(self, message: str):
        if self.log_enabled:
            print(f"LightNode: {message}")


class LightNodeListener:
    def __init__(self, state: LightNodeState):
        self.state = state
        self.listen_task: Optional[asyncio.Task[asyncio.Server]] = None

    def start(self):
        host = os.environ.get("LNL_HOST", "0.0.0.0")
        port = int(os.environ.get("LNL_PORT", 14134))
        print("Starting light node listener")
        self.listen_task = asyncio.create_task(asyncio.start_server(self.incoming, host=host, port=port))

    async def incoming(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        node = LightNode(self.state, is_incoming=True)
        node.incoming(reader, writer)

    async def stop(self) -> None:
        task = self.listen_task
        if task is None:
            return
        self.listen_task = None
        if not task.done():
            task.cancel()
        server: Optional[asyncio.Server] = None
        try:
            server = await task
        except (asyncio.CancelledError, Exception):
            pass
        if server is not None:
            server.close()
            try:
                await server.wait_closed()
            except (asyncio.CancelledError, Exception):
                pass




