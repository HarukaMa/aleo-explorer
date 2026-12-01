from typing import Optional

from .vm_block import *

class NodeType(IntEnumu8):
    Client = 0
    Prover = 1
    Validator = 2
    Beacon = 3

    def __str__(self):
        return self.name

    def __repr__(self):
        return self.name


class Message(EnumBaseSerialize, RustEnum, Serializable):
    class Type(IntEnumu16):
        BlockRequest = 0
        BlockResponse = 1
        ChallengeRequest = 2
        ChallengeResponse = 3
        Disconnect = 4
        PeerRequest = 5
        PeerResponse = 6
        Ping = 7
        Pong = 8
        PuzzleRequest = 9
        PuzzleResponse = 10
        UnconfirmedSolution = 11
        UnconfirmedTransaction = 12

        def __str__(self):
            return self.name

        def __repr__(self):
            return self.__class__.__name__ + "." + self.name

    type: Type

    @classmethod
    def load(cls, data: BytesIO):
        type_ = Message.Type(struct.unpack("<H", data.read(2))[0])
        match type_:
            case Message.Type.BlockRequest:
                message = BlockRequest.load(data)
            case Message.Type.BlockResponse:
                message = BlockResponse.load(data)
            case Message.Type.ChallengeRequest:
                message = ChallengeRequest.load(data)
            case Message.Type.ChallengeResponse:
                message = ChallengeResponse.load(data)
            case Message.Type.Disconnect:
                message = Disconnect.load(data)
            case Message.Type.PeerRequest:
                message = PeerRequest.load(data)
            case Message.Type.PeerResponse:
                message = PeerResponse.load(data)
            case Message.Type.Ping:
                message = Ping.load(data)
            case Message.Type.Pong:
                message = Pong.load(data)
            case Message.Type.PuzzleRequest:
                message = PuzzleRequest.load(data)
            case Message.Type.PuzzleResponse:
                message = PuzzleResponse.load(data)
            case Message.Type.UnconfirmedSolution:
                message = UnconfirmedSolution.load(data)
            case Message.Type.UnconfirmedTransaction:
                message = UnconfirmedTransaction.load(data)
        # noinspection PyUnboundLocalVariable
        return message

class BlockRequest(Message):
    type = Message.Type.BlockRequest

    def __init__(self, *, start_height: u32, end_height: u32):
        self.start_height = start_height
        self.end_height = end_height

    def dump(self) -> bytes:
        return self.type.dump() + self.start_height.dump() + self.end_height.dump()

    @classmethod
    def load(cls, data: BytesIO):
        start_height = u32.load(data)
        end_height = u32.load(data)
        return cls(start_height=start_height, end_height=end_height)


class BlockUnavailable(Serializable):
    class Reason(IntEnumu8):
        Pruned = 0
        NotYet = 1

    # height is the oldest retained height for Pruned, the latest height for NotYet
    def __init__(self, *, reason: Reason, height: u32):
        self.reason = reason
        self.height = height

    def dump(self) -> bytes:
        return self.reason.dump() + self.height.dump()

    @classmethod
    def load(cls, data: BytesIO):
        reason = cls.Reason.load(data)
        height = u32.load(data)
        return cls(reason=reason, height=height)

    def __str__(self):
        return f"{self.reason.name}({self.height})"


class BlockResponse(Message):
    type = Message.Type.BlockResponse

    def __init__(self, *, request: BlockRequest, blocks: Data[Vec[Block, u8]], latest_consensus_version: Option[u16],
                 unavailable: Optional[BlockUnavailable]):
        self.request = request
        self.blocks = blocks
        self.latest_consensus_version = latest_consensus_version
        self.unavailable = unavailable

    def dump(self) -> bytes:
        if self.unavailable is not None:
            return b"".join([
                self.type.dump(),
                u32(u32.max).dump(),
                self.request.start_height.dump(),
                self.request.end_height.dump(),
                self.unavailable.dump(),
            ])
        # it seems we don't ever need to serialize block responses, so skipping consensus version signalling
        return self.type.dump() + self.request.dump() + self.blocks.dump()

    @classmethod
    def load(cls, data: BytesIO):
        start_height = u32.load(data)
        # u32::MAX is never a valid start height and marks a status reply without blocks
        if start_height == u32.max:
            request = BlockRequest.load(data)
            unavailable = BlockUnavailable.load(data)
            return cls(request=request, blocks=Data[Vec[Block, u8]](Vec[Block, u8]([])),
                       latest_consensus_version=Option[u16](None), unavailable=unavailable)
        contains_consensus_version = start_height == 0
        if contains_consensus_version:
            request = BlockRequest.load(data)
        else:
            request = BlockRequest(start_height=start_height, end_height=u32.load(data))
        blocks = Data[Vec[Block, u8]].load(data)
        if contains_consensus_version:
            latest_consensus_version = u16.load(data)
        else:
            latest_consensus_version = None
        return cls(request=request, blocks=blocks, latest_consensus_version=Option[u16](latest_consensus_version),
                   unavailable=None)


class ChallengeRequest(Message):
    type = Message.Type.ChallengeRequest

    def __init__(self, *, version: u32, listener_port: u16, node_type: NodeType, address: Address, nonce: u64,
                 snarkos_sha: Vec[u8, FixedSize[40]]):
        self.version = version
        self.listener_port = listener_port
        self.node_type = node_type
        self.address = address
        self.nonce = nonce
        self.snarkos_sha = snarkos_sha


    def dump(self) -> bytes:
        return b"".join([
            self.type.dump(),
            self.version.dump(),
            self.listener_port.dump(),
            self.node_type.dump(),
            self.address.dump(),
            self.nonce.dump(),
            self.snarkos_sha.dump(),
        ])

    @classmethod
    def load(cls, data: BytesIO):
        version = u32.load(data)
        listener_port = u16.load(data)
        node_type = NodeType.load(data)
        address = Address.load(data)
        nonce = u64.load(data)
        snarkos_sha = Vec[u8, FixedSize[40]].load(data)
        return cls(version=version, listener_port=listener_port, node_type=node_type, address=address, nonce=nonce,
                   snarkos_sha=snarkos_sha)

    def __str__(self):
        return "ChallengeRequest(version={}, listener_port={}, node_type={}, address={}, nonce={})".format(
            self.version, self.listener_port, self.node_type, self.address, self.nonce
        )

    def __repr__(self):
        return self.__str__()


class ChallengeResponse(Message):
    type = Message.Type.ChallengeResponse

    def __init__(self, *, genesis_header: BlockHeader, restrictions_id: Field, signature: Data[Signature], nonce: u64):
        self.genesis_header = genesis_header
        self.restrictions_id = restrictions_id
        self.signature = signature
        self.nonce = nonce

    def dump(self) -> bytes:
        return self.type.dump() + self.genesis_header.dump() + self.restrictions_id.dump() + self.signature.dump() + self.nonce.dump()

    @classmethod
    def load(cls, data: BytesIO):
        genesis_header = BlockHeader.load(data)
        restrictions_id = Field.load(data)
        signature = Data[Signature].load(data)
        nonce = u64.load(data)
        return cls(genesis_header=genesis_header, restrictions_id=restrictions_id, signature=signature, nonce=nonce)


class DisconnectReason(IntEnumu8):
    ExceededForkRange = 0
    InvalidChallengeResponse = 1
    InvalidForkDepth = 2
    INeedToSyncFirst = 3
    NoReasonGiven = 4
    ProtocolViolation = 5
    OutdatedClientVersion = 6
    PeerHasDisconnected = 7
    PeerRefresh = 8
    ShuttingDown = 9
    SyncComplete = 10
    TooManyFailures = 11
    TooManyPeers = 12
    YouNeedToSyncFirst = 13
    YourPortIsClosed = 14

    @classmethod
    def load(cls, data: BytesIO):
        if data.getbuffer().nbytes == 0:
            return cls(cls.NoReasonGiven)
        reason = u8.load(data)
        return cls(reason)


class Disconnect(Message):
    type = Message.Type.Disconnect

    def __init__(self, *, reason: DisconnectReason):
        self.reason = reason

    def dump(self) -> bytes:
        return self.type.dump() + self.reason.dump()

    @classmethod
    def load(cls, data: BytesIO):
        return cls(reason=DisconnectReason.load(data))


class PeerRequest(Message):
    type = Message.Type.PeerRequest

    def __init__(self):
        pass

    def dump(self) -> bytes:
        return self.type.dump()

    @classmethod
    def load(cls, data: BytesIO):
        return cls()


class PeerResponse(Message):
    type = Message.Type.PeerResponse

    def __init__(self, *, peers: list[tuple[SocketAddr, Option[u32]]]):
        self.peers = peers

    def dump(self) -> bytes:
        raise NotImplementedError

    @classmethod
    def load(cls, data: BytesIO):
        version = u8.load(data)
        if version == 0:
            contains_heights = True
            count = u8.load(data)
        else:
            contains_heights = False
            count = version
        peers: list[tuple[SocketAddr, Option[u32]]] = []
        for _ in range(count):
            addr = SocketAddr.load(data)
            if contains_heights:
                height = Option[u32].load(data)
            else:
                height = Option[u32](None)
            peers.append((addr, height))
        return cls(peers=peers)

class BlockLocators(Serializable):

    def __init__(self, *, recents: dict[u32, BlockHash], checkpoints: dict[u32, BlockHash]):
        self.recents = recents
        self.checkpoints = checkpoints

    def dump(self) -> bytes:
        res = len(self.recents).to_bytes(4, "little")
        for height, block_hash in self.recents.items():
            res += height.dump() + block_hash.dump()
        res += len(self.checkpoints).to_bytes(4, "little")
        for height, block_hash in self.checkpoints.items():
            res += height.dump() + block_hash.dump()
        return res

    @classmethod
    def load(cls, data: BytesIO):
        num_locators = u32.load(data)
        recents: dict[u32, BlockHash] = {}
        for _ in range(num_locators):
            height = u32.load(data)
            block_hash = BlockHash.load(data)
            recents[height] = block_hash
        num_checkpoints = u32.load(data)
        checkpoints: dict[u32, BlockHash] = {}
        for _ in range(num_checkpoints):
            height = u32.load(data)
            block_hash = BlockHash.load(data)
            checkpoints[height] = block_hash
        return cls(recents=recents, checkpoints=checkpoints)

class Ping(Message):
    type = Message.Type.Ping

    def __init__(self, *, version: u32, node_type: NodeType, block_locators: Option[BlockLocators],
                 oldest_retained: Option[u32]):
        self.version = version
        self.node_type = node_type
        self.block_locators = block_locators
        self.oldest_retained = oldest_retained

    def dump(self) -> bytes:
        res = self.type.dump() + self.version.dump() + self.node_type.dump()
        block_locators = self.block_locators.value
        oldest_retained = self.oldest_retained.value
        if block_locators is None:
            if oldest_retained is not None:
                raise ValueError("oldest_retained requires block locators")
            return res + b"\x00"
        if oldest_retained is None:
            return res + b"\x01" + block_locators.dump()
        return res + b"\x02" + block_locators.dump() + oldest_retained.dump()

    @classmethod
    def load(cls, data: BytesIO):
        version = u32.load(data)
        node_type = NodeType.load(data)
        marker = u8.load(data)
        match marker:
            case 0:
                block_locators = None
                oldest_retained = None
            case 1:
                block_locators = BlockLocators.load(data)
                oldest_retained = None
            case 2:
                block_locators = BlockLocators.load(data)
                oldest_retained = u32.load(data)
            case _:
                raise ValueError("invalid block locators marker")
        return cls(version=version, node_type=node_type, block_locators=Option[BlockLocators](block_locators),
                   oldest_retained=Option[u32](oldest_retained))

class Pong(Message):
    type = Message.Type.Pong

    def __init__(self, *, is_fork: Option[bool_]):
        self.is_fork = is_fork

    def dump(self) -> bytes:
        match self.is_fork.value:
            case bool_(True):
                res = u8()
            case bool_():
                res = u8(1)
            case None:
                res = u8(2)
        # noinspection PyUnboundLocalVariable
        return self.type.dump() + res.dump()

    @classmethod
    def load(cls, data: BytesIO):
        fork_flag = u8.load(data)
        match fork_flag:
            case 0:
                is_fork = Option[bool_](bool_(True))
            case 1:
                is_fork = Option[bool_](bool_())
            case 2:
                is_fork = Option[bool_](None)
            case _:
                raise ValueError("fork_flag is not 0, 1, or 2")
        return cls(is_fork=is_fork)



class PuzzleRequest(Message):
    type = Message.Type.PuzzleRequest

    def __init__(self):
        pass

    def dump(self) -> bytes:
        return self.type.dump()

    @classmethod
    def load(cls, data: BytesIO):
        return cls()


class PuzzleResponse(Message):
    type = Message.Type.PuzzleResponse

    def __init__(self, *, epoch_challenge: EpochChallenge, block_header: BlockHeader):
        self.epoch_challenge = epoch_challenge
        self.block_header = block_header

    def dump(self) -> bytes:
        return self.type.dump() + self.epoch_challenge.dump() + self.block_header.dump()

    @classmethod
    def load(cls, data: BytesIO):
        epoch_challenge = EpochChallenge.load(data)
        block_header = BlockHeader.load(data)
        return cls(epoch_challenge=epoch_challenge, block_header=block_header)


class UnconfirmedSolution(Message):
    type = Message.Type.UnconfirmedSolution

    def __init__(self, *, solution_id: SolutionID, solution: Data[Solution]):
        self.solution_id = solution_id
        self.solution = solution

    def dump(self) -> bytes:
        return self.type.dump() + self.solution_id.dump() + self.solution.dump()

    @classmethod
    def load(cls, data: BytesIO):
        solution_id = SolutionID.load(data)
        solution = Data[Solution].load(data)
        return cls(solution_id=solution_id, solution=solution)


class UnconfirmedTransaction(Message):
    type = Message.Type.UnconfirmedTransaction

    def __init__(self, *, transaction_id: TransactionID, transaction: Data[Transaction]):
        self.transaction_id = transaction_id
        self.transaction = transaction

    def dump(self) -> bytes:
        return self.type.dump() + self.transaction_id.dump() + self.transaction.dump()

    @classmethod
    def load(cls, data: BytesIO):
        transaction_id = TransactionID.load(data)
        transaction = Data[Transaction].load(data)
        return cls(transaction_id=transaction_id, transaction=transaction)


class Frame(Serializable):

    def __init__(self, *, message: Message):
        self.message = message

    def dump(self) -> bytes:
        return self.message.dump()

    @classmethod
    def load(cls, data: BytesIO):
        message = Message.load(data)

        return cls(message=message)

    def __str__(self):
        return f"Frame(message={self.message})"

    def __repr__(self):
        return self.__str__()