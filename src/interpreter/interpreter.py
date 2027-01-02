from typing import Iterable

import psycopg

from aleo_types import *
from aleo_types.cached import cached_get_key_id, cached_get_mapping_id
from db import Database
from interpreter.finalizer import execute_finalizer, ExecuteError, mapping_cache_read, \
    profile  # pyright: ignore [reportAttributeAccessIssue, reportUnknownVariableType]
from interpreter.utils import FinalizeState, load_active_program
from util.global_cache import global_mapping_cache, global_program_cache, get_program, MappingCache, MappingCacheDict


async def init_builtin_program(db: Database, program: Program, edition: int, activation_height: int = 0):
    if activation_height == 0:
        for mapping in program.mappings:
            mapping_id = cached_get_mapping_id(str(program.id), str(mapping))
            await db.initialize_builtin_mapping(mapping_id, str(program.id), str(mapping))
    if await db.get_program(str(program.id), edition) is None:
        await db.save_builtin_program(program, edition)

async def _execute_public_fee(db: Database, cur: psycopg.AsyncCursor[dict[str, Any]], finalize_state: FinalizeState,
                              fee_transition: Transition, mapping_cache: MappingCache,
                              local_mapping_cache: dict[Field, MappingCacheDict], allow_state_change: bool
                              ) -> list[dict[str, Any]]:
    if fee_transition.program_id != "credits.aleo" or fee_transition.function_name != "fee_public":
        raise TypeError("not a fee transition")
    output = fee_transition.outputs[0]
    if not isinstance(output, FutureTransitionOutput):
        raise TypeError("invalid fee transition output")
    future = output.future.value
    if future is None:
        raise RuntimeError("invalid fee transition output")
    program_id = str(future.program_id)
    latest_edition = await db.get_program_latest_edition(program_id)
    if latest_edition is None:
        raise RuntimeError("program not found")
    program = await get_program(db, program_id, latest_edition)
    if not program:
        raise RuntimeError("program not found")

    inputs: list[Value] = load_input_from_arguments(future.arguments)
    return await execute_finalizer(db, cur, finalize_state, [fee_transition.id], set(), program, future.function_name, inputs,
                                   mapping_cache, local_mapping_cache, allow_state_change)

async def finalize_deploy(db: Database, cur: psycopg.AsyncCursor[dict[str, Any]], finalize_state: FinalizeState,
                          confirmed_transaction: ConfirmedTransaction, deployments_frozen: bool
                          ) -> tuple[list[FinalizeOperation], list[dict[str, Any]], Optional[str]]:
    transaction = confirmed_transaction.transaction
    if isinstance(transaction, (DeployTransaction, FeeTransaction)):
        transition = cast(Fee, transaction.fee).transition
    else:
        raise NotImplementedError
    if transition.function_name == "fee_public":
        operations = await _execute_public_fee(db, cur, finalize_state, transition, MappingCache(), {}, True)
    else:
        operations: list[dict[str, Any]] = []

    if isinstance(confirmed_transaction, AcceptedDeploy):
        deployment = cast(DeployTransaction, transaction).deployment
        is_amendment = isinstance(deployment, DeploymentV3)
        program = deployment.program
        expected_operations = confirmed_transaction.finalize
        if not is_amendment:
            for mapping in program.mappings.keys():
                mapping_id = Field.loads(cached_get_mapping_id(str(program.id), str(mapping)))
                if not await db.mapping_id_exists(str(mapping_id)):
                    operation = {
                        "type": FinalizeOperation.Type.InitializeMapping,
                        "mapping_id": mapping_id,
                        "program_id": program.id,
                        "mapping": mapping,
                    }
                    operations.append(operation)
                    await execute_operations(cur, [operation])
        rejected_reason = None
        owner = cast(DeployTransaction, transaction).owner.address
    elif isinstance(confirmed_transaction, RejectedDeploy):
        if deployments_frozen:
            return confirmed_transaction.finalize, operations, "deployments are frozen"
        rejected = cast(RejectedDeployment, confirmed_transaction.rejected)
        is_amendment = isinstance(rejected.deploy, DeploymentV3)
        expected_operations = confirmed_transaction.finalize
        deployment = rejected.deploy
        program = deployment.program
        rejected_reason = "(detailed reason not available)"
        owner = rejected.program_owner.address
    else:
        raise NotImplementedError

    # V3 amendments don't run constructors or initialize mappings
    if not is_amendment and program.constructor.value is not None:
        try:
            operations.extend(
                await execute_finalizer(
                    db, cur, finalize_state, [TransitionID(b"\x00" * 32)], set(), program,
                    Identifier(value="constructor"), [], MappingCache(), {},
                    isinstance(confirmed_transaction, AcceptedDeploy), owner
                )
            )
        except ExecuteError as e:
            rejected_reason = f"execute error: {e}, at constructor, instruction \"{e.instruction}\""
    return expected_operations, operations, rejected_reason

def load_input_from_arguments(arguments: list[Argument]) -> list[Value]:
    inputs: list[Value] = []
    for argument in arguments:
        if isinstance(argument, PlaintextArgument):
            inputs.append(PlaintextValue(plaintext=argument.plaintext))
        elif isinstance(argument, FutureArgument):
            inputs.append(FutureValue(future=argument.future))
        elif isinstance(argument, DynamicFutureArgument):
            inputs.append(DynamicFutureValue(dynamic_future=argument.dynamic_future))
        else:
            raise NotImplementedError
    return inputs

LocalCallGraphNode = TypedDict("LocalCallGraphNode", {"index": int, "name": str, "transition_id": TransitionID, "calls": list["LocalCallGraphNode"]})

async def _trace_execution(db: Database, transition_ids: list[TransitionID], program: Program, function_name: Identifier, node: Program.CallGraphNode, async_order: list[TransitionID]):
    # add transition ids to call graph
    for c in node["calls"]:
        cast(LocalCallGraphNode, c)["transition_id"] = transition_ids[c["index"]]
    future_register_map: dict[int, LocalCallGraphNode] = {}
    finalize_register_map: dict[int, LocalCallGraphNode] = {}
    function = program.functions[function_name]
    if function.finalize.value is None:
        return
    call_index = 0
    for inst in function.instructions:
        if isinstance(inst.literals, CallInstruction) and isinstance(inst.literals.operator, LocatorCallOperator):
            locator = inst.literals.operator.locator
            called_program_id = str(locator.id)
            latest_edition = await db.get_program_latest_edition(called_program_id)
            if latest_edition is None:
                raise RuntimeError("program not found")
            called_program = await get_program(db, called_program_id, latest_edition)
            if not called_program:
                raise RuntimeError("program not found")
            if locator.resource in called_program.closures:
                # ignore closure calls as they don't create transitions
                continue
            called_function = called_program.functions[locator.resource]
            if called_function.finalize.value is None:
                call_index += 1
                continue
            future_destination = cast(LocatorRegister, inst.literals.destinations[-1])
            future_register_map[future_destination.locator] = cast(LocalCallGraphNode, node["calls"][call_index])
            if f"{called_program.id}/{called_function.name}" != node["calls"][call_index]["name"]:
                raise RuntimeError("call analysis failed")
            call_index += 1
        elif isinstance(inst.literals, AsyncInstruction):
            for param_index, operand in enumerate(inst.literals.operands):
                if isinstance(operand, RegisterOperand) and isinstance(operand.register, LocatorRegister):
                    if operand.register.locator in future_register_map:
                        finalize_register_map[param_index] = future_register_map[operand.register.locator]

    for cmd in function.finalize.value.commands:
        if isinstance(cmd, AwaitCommand):
            locator = cmd.register.locator
            if locator not in finalize_register_map:
                # dynamic call - resolved at runtime via dynamic_future_map
                continue
            called_node = finalize_register_map[locator]
            async_order.append(called_node["transition_id"])
            p, f = called_node["name"].split("/")
            latest_edition = await db.get_program_latest_edition(p)
            if latest_edition is None:
                raise RuntimeError("program not found")
            called_program = await get_program(db, p, latest_edition)
            if not called_program:
                raise RuntimeError("program not found")
            if Identifier.loads(f) not in called_program.functions:
                raise RuntimeError("function not found")
            await _trace_execution(db, transition_ids, called_program, Identifier.loads(f), called_node, async_order)


async def build_async_order(db: Database, transition_ids: list[TransitionID], program: Program, function_name: Identifier) -> list[TransitionID]:
    call_graph = await program.call_graph(function_name, db)

    if call_graph is None:
        raise RuntimeError("call graph must exist")
    root_call_graph: Program.CallGraphNode = {
        "index": len(transition_ids) - 1,
        "name": "",
        "calls": call_graph,
    }

    async_order = [transition_ids[-1]]

    await _trace_execution(db, transition_ids, program, function_name, root_call_graph, async_order)

    return async_order

@profile
async def finalize_execute(db: Database, cur: psycopg.AsyncCursor[dict[str, Any]], finalize_state: FinalizeState,
                           confirmed_transaction: ConfirmedTransaction, proof_switch_active: bool = False
                           ) -> tuple[list[FinalizeOperation], list[dict[str, Any]], Optional[str]]:
    expected_operations = list(confirmed_transaction.finalize)
    local_mapping_cache: dict[Field, MappingCacheDict] = {}
    if isinstance(confirmed_transaction, AcceptedExecute):
        transaction = confirmed_transaction.transaction
        if not isinstance(transaction, ExecuteTransaction):
            raise TypeError("invalid execute transaction")
        execution = transaction.execution
        allow_state_change = True
        fee = cast(Option[Fee], transaction.fee).value
    elif isinstance(confirmed_transaction, RejectedExecute):
        if not isinstance(confirmed_transaction.rejected, RejectedExecution):
            raise TypeError("invalid rejected execute transaction")
        execution = confirmed_transaction.rejected.execution
        allow_state_change = False
        if not isinstance(confirmed_transaction.transaction, FeeTransaction):
            raise TypeError("invalid rejected execute transaction")
        fee = cast(Fee, confirmed_transaction.transaction.fee)
    else:
        raise NotImplementedError
    operations: list[dict[str, Any]] = []
    skip_execution = proof_switch_active and isinstance(confirmed_transaction, RejectedExecute)
    reject_reason: str | None = "proofs are disabled" if skip_execution else None
    transition = None if skip_execution else execution.transitions[-1]
    if transition is not None and len(transition.outputs) != 0:
        maybe_future_output = transition.outputs[-1]
        if isinstance(maybe_future_output, FutureTransitionOutput):
            future_option = maybe_future_output.future
            if future_option.value is None:
                raise RuntimeError("invalid future is None")
            future = future_option.value
            called_program_id = str(future.program_id)
            latest_edition = await db.get_program_latest_edition(called_program_id)
            if latest_edition is None:
                raise RuntimeError("program not found")
            program = await get_program(db, called_program_id, latest_edition)
            if not program:
                raise RuntimeError("program not found")

            transition_ids = [x.id for x in execution.transitions]

            # Build dynamic_future_map: for each transition with a Future output,
            # compute the DynamicFuture key so DynamicFutureValues can be resolved at await time.
            dynamic_future_map: dict[tuple[Field, Field, Field, Field], tuple[Future, TransitionID]] = {}
            if not hasattr(aleo_explorer_rust, 'dynamic_future_key_from_future'):
                raise RuntimeError("aleo_explorer_rust.dynamic_future_key_from_future not available - update aleo-explorer-rust")
            for t in execution.transitions:
                if len(t.outputs) > 0:
                    last_output = t.outputs[-1]
                    if isinstance(last_output, FutureTransitionOutput) and last_output.future.value is not None:
                        future_val = last_output.future.value
                        key_bytes = aleo_explorer_rust.dynamic_future_key_from_future(future_val.dump())
                        key = (Field.load(BytesIO(key_bytes[0])), Field.load(BytesIO(key_bytes[1])),
                               Field.load(BytesIO(key_bytes[2])), Field.load(BytesIO(key_bytes[3])))
                        dynamic_future_map[key] = (future_val, t.id)

            async_order = await build_async_order(db, transition_ids, program, future.function_name)

            inputs: list[Value] = load_input_from_arguments(future.arguments)
            try:
                operations.extend(
                    await execute_finalizer(db, cur, finalize_state, async_order, set(), program, future.function_name, inputs, MappingCache(), local_mapping_cache, allow_state_change, dynamic_future_map=dynamic_future_map)
                )
            except ExecuteError as e:
                reject_reason = f"execute error: {e}, at transition #{e.transition_index}, instruction \"{e.instruction}\""
                operations = []
    if isinstance(confirmed_transaction, RejectedExecute) and reject_reason is None:
        # execute fee as part of rejected execute as it failed here
        # this is the case when the account doesn't have enough credits for fee after executing other transitions
        transition = cast(Fee, fee).transition
        if transition.function_name == "fee_public":
            try:
                operations.extend(await _execute_public_fee(db, cur, finalize_state, transition, MappingCache(), local_mapping_cache, allow_state_change))
            except ExecuteError as e:
                reject_reason = f"execute error: {e}, at fee transition, instruction \"{e.instruction}\""
                operations = []
            else:
                # well we don't really know the reason, but have to continue
                reject_reason = "unknown reason"
                operations = []
        else:
            # same as above but for private fee
            reject_reason = "unknown reason"
            operations = []

    if fee:
        transition = fee.transition
        if transition.function_name == "fee_public":
            # failure means aborted transaction, so this is bound to succeed
            operations.extend(await _execute_public_fee(db, cur, finalize_state, transition, MappingCache(), {}, True))
    return expected_operations, operations, reject_reason

_CONTROLS = "aleo_protocol_controls.aleo"


def _window_bounds(window: StructPlaintext) -> tuple[int, int]:
    start = cast(LiteralPlaintext, window.get_member(Identifier(value="start"))).literal.primitive
    end = cast(LiteralPlaintext, window.get_member(Identifier(value="end"))).literal.primitive
    return int(cast(u32, start)), int(cast(u32, end))


async def _control_active(db: Database, height: int, control_key: u8) -> bool:
    key = LiteralPlaintext(literal=Literal(type_=Literal.Type.U8, primitive=control_key))
    raw = await db.get_mapping_value(_CONTROLS, "freeze", cached_get_key_id(_CONTROLS, "freeze", key.dump()))
    if raw is None:
        return False
    start, end = _window_bounds(cast(StructPlaintext, cast(PlaintextValue, Value.load(BytesIO(raw))).plaintext))
    return start <= height < end


async def _deployments_frozen(db: Database, height: int) -> bool:
    return await _control_active(db, height, u8(0))


async def _proof_switch_active(db: Database, height: int) -> bool:
    return await _control_active(db, height, u8(1))


async def _intent_read(program: str, mapping: str, key: Plaintext) -> Plaintext | None:
    mapping_id = Field.loads(cached_get_mapping_id(program, mapping))
    key_id = Field.loads(cached_get_key_id(program, mapping, key.dump()))
    entry = await MappingCache()[mapping_id][key_id]
    return cast(PlaintextValue, entry["value"]).plaintext if entry else None


def _intent_update(program: str, mapping: str, key: Plaintext, plaintext: Plaintext, height: int) -> dict[str, Any]:
    key_id = Field.loads(cached_get_key_id(program, mapping, key.dump()))
    value = PlaintextValue(plaintext=plaintext)
    return {
        "type": FinalizeOperation.Type.UpdateKeyValue,
        "mapping_id": Field.loads(cached_get_mapping_id(program, mapping)),
        "key_id": key_id,
        "value_id": Field.loads(aleo_explorer_rust.get_value_id(str(key_id), value.dump())),
        "key": key,
        "value": value,
        "program_name": program,
        "mapping_name": Identifier(value=mapping),
        "height": height,
        "from_transaction": True,
    }


async def _intent_u64(program: str, mapping: str, key: Plaintext) -> int:
    value = await _intent_read(program, mapping, key)
    return int(cast(u64, cast(LiteralPlaintext, value).literal.primitive)) if value is not None else 0


async def _intent_fee(header: IntentHeader, height: int) -> dict[str, Any]:
    signer = LiteralPlaintext(literal=Literal(type_=Literal.Type.Address, primitive=header.signer))
    balance = await _intent_u64("credits.aleo", "account", signer)
    remaining = u64(balance - int(header.base_fee) - int(header.priority_fee))
    value = LiteralPlaintext(literal=Literal(type_=Literal.Type.U64, primitive=remaining))
    return _intent_update("credits.aleo", "account", signer, value, height)


async def finalize_builtin(finalize_state: FinalizeState, confirmed_transaction: ConfirmedTransaction
                           ) -> tuple[list[FinalizeOperation], list[dict[str, Any]], Optional[str]]:
    transaction = cast(BuiltinTransaction, confirmed_transaction.transaction)
    height = int(finalize_state.block_height)
    operations = [await _intent_fee(transaction.header, height)]
    if isinstance(confirmed_transaction, RejectedBuiltin):
        return confirmed_transaction.finalize, operations, "(detailed reason not available)"

    vote = cast(ProtocolVote, transaction.payload)
    key = LiteralPlaintext(literal=Literal(type_=Literal.Type.U8, primitive=vote.control_key))
    if vote.action == 2:
        start = end = 0
    elif vote.action != 1:
        raise ValueError("invalid protocol vote action")
    elif vote.duration is None:
        start, end = height + 1, u32.max
    else:
        start, end = height + 60, height + int(vote.duration)
        previous = await _intent_read(_CONTROLS, "freeze", key)
        if previous is not None:
            old_start, old_end = _window_bounds(cast(StructPlaintext, previous))
            if old_start <= height < old_end:
                start = old_start
    window = StructPlaintext(members=Vec[Tuple[Identifier, Plaintext], u8]([
        Tuple[Identifier, Plaintext]((Identifier(value=name), LiteralPlaintext(literal=Literal(type_=Literal.Type.U32, primitive=u32(number)))))
        for name, number in (("start", start), ("end", end))
    ]))
    nonce = await _intent_u64(_CONTROLS, "nonce", key)
    next_nonce = LiteralPlaintext(literal=Literal(type_=Literal.Type.U64, primitive=u64(nonce + 1)))
    operations.append(_intent_update(_CONTROLS, "freeze", key, window, height))
    operations.append(_intent_update(_CONTROLS, "nonce", key, next_nonce, height))
    return confirmed_transaction.finalize, operations, None


async def finalize_signed_execution(db: Database, cur: psycopg.AsyncCursor[dict[str, Any]], finalize_state: FinalizeState,
                                    confirmed_transaction: ConfirmedTransaction
                                    ) -> tuple[list[FinalizeOperation], list[dict[str, Any]], Optional[str]]:
    transaction = cast(SignedExecutionTransaction, confirmed_transaction.transaction)
    fee = await _intent_fee(transaction.header, int(finalize_state.block_height))
    if isinstance(confirmed_transaction, RejectedSignedExecution):
        return confirmed_transaction.finalize, [fee], "(detailed reason not available)"

    call = cast(SignedCall, transaction.payload)
    if call.program_id != "credits.aleo":
        raise ValueError("invalid signed execution program")
    inputs: list[Value] = [PlaintextValue(plaintext=value) for value in call.inputs]
    if str(call.function_name) in ("bond_validator", "bond_public", "unbond_public", "set_validator_state", "transfer_public"):
        inputs.insert(0, PlaintextValue(plaintext=fee["key"]))
    elif call.function_name != "claim_unbond_public":
        raise ValueError("invalid signed execution function")
    program = await load_active_program(db, "credits.aleo", finalize_state)
    # Keep the fee visible to finalize while staging all writes until the operations match.
    local_cache = {fee["mapping_id"]: {fee["key_id"]: {"key": fee["key"], "value": fee["value"]}}}
    operations = await execute_finalizer(db, cur, finalize_state, [TransitionID(b"\x00" * 32)], set(),
                                         program, call.function_name, inputs, MappingCache(), local_cache, False)
    return confirmed_transaction.finalize, [fee, *operations], None


@profile  # pyright: ignore [reportUntypedFunctionDecorator]
async def finalize_block(db: Database, cur: psycopg.AsyncCursor[dict[str, Any]], block: Block) -> list[Optional[str]]:
    finalize_state = FinalizeState(block)
    from node import Network
    height = int(block.height)
    if height > 0:
        for program, _ in Network.get_builtin_programs_activated_at(height):
            for mapping in program.mappings:
                mapping_id = cached_get_mapping_id(str(program.id), str(mapping))
                if not await db.mapping_id_exists(mapping_id):
                    await Database.initialize_mapping(cur, mapping_id, str(program.id), str(mapping))
    deployments_frozen = (
        Network.get_builtin_program_at(_CONTROLS, height) is not None
        and any(isinstance(tx, RejectedDeploy) for tx in block.transactions.transactions)
        and await _deployments_frozen(db, height)
    )
    v25_active = Network.consensus_v25_height is not None and height >= Network.consensus_v25_height
    proof_switch_active = (
        v25_active
        and any(isinstance(tx, (RejectedDeploy, RejectedExecute)) for tx in block.transactions.transactions)
        and await _proof_switch_active(db, height)
    )
    deployments_frozen = deployments_frozen or proof_switch_active
    reject_reasons: list[Optional[str]] = []
    for confirmed_transaction in block.transactions.transactions:
        confirmed_transaction: ConfirmedTransaction
        CTType = ConfirmedTransaction.Type
        if confirmed_transaction.type in [CTType.AcceptedDeploy, CTType.RejectedDeploy]:
            expected_operations, operations, reject_reason = await finalize_deploy(db, cur, finalize_state, confirmed_transaction, deployments_frozen)
        elif confirmed_transaction.type in [CTType.AcceptedExecute, CTType.RejectedExecute]:
            expected_operations, operations, reject_reason = await finalize_execute(db, cur, finalize_state, confirmed_transaction, proof_switch_active)
        elif confirmed_transaction.type in [CTType.AcceptedBuiltin, CTType.RejectedBuiltin]:
            expected_operations, operations, reject_reason = await finalize_builtin(finalize_state, confirmed_transaction)
        elif confirmed_transaction.type in [CTType.AcceptedSignedExecution, CTType.RejectedSignedExecution]:
            expected_operations, operations, reject_reason = await finalize_signed_execution(db, cur, finalize_state, confirmed_transaction)
        else:
            raise NotImplementedError

        if len(expected_operations) != len(operations):
            print("expected:", expected_operations)
            print("actual:", operations)
            print(reject_reason)
            MappingCache().clear()
            await MappingCache().pre_populate()
            raise TypeError("invalid finalize operation length")

        for e, o in zip(expected_operations, operations):
            try:
                if e.type != o["type"]:
                    raise TypeError("invalid finalize operation type")
                if e.mapping_id != o["mapping_id"]:
                    raise TypeError("invalid finalize mapping id")
                if isinstance(e, InitializeMapping):
                    pass
                elif isinstance(e, UpdateKeyValue):
                    if e.key_id != o["key_id"] or e.value_id != o["value_id"]:
                        raise TypeError("invalid finalize update key operation")
                elif isinstance(e, RemoveKeyValue):
                    if e.key_id != o["key_id"]:
                        raise TypeError("invalid finalize remove key operation")
                else:
                    raise NotImplementedError
            except TypeError:
                from pprint import pprint
                print("expected:", e.__dict__)
                print("actual:", o)
                MappingCache().clear()
                await MappingCache().pre_populate()
                raise

        await execute_operations(cur, filter(lambda x: x["type"] != FinalizeOperation.Type.InitializeMapping, operations))
        if isinstance(confirmed_transaction.transaction, IntentTransaction):
            cache = MappingCache()
            for op in operations:
                cache[op["mapping_id"]][op["key_id"]] = (
                    None if op["type"] == FinalizeOperation.Type.RemoveKeyValue else {"key": op["key"], "value": op["value"]}
                )
        reject_reasons.append(reject_reason)
    return reject_reasons


async def execute_operations(cur: psycopg.AsyncCursor[dict[str, Any]], operations: Iterable[dict[str, Any]]):
    for operation in operations:
        match operation["type"]:
            case FinalizeOperation.Type.InitializeMapping:
                mapping_id = operation["mapping_id"]
                program_id = operation["program_id"]
                mapping = operation["mapping"]
                await Database.initialize_mapping(cur, str(mapping_id), str(program_id), str(mapping))
            case FinalizeOperation.Type.UpdateKeyValue:
                mapping_id = operation["mapping_id"]
                key_id = operation["key_id"]
                value_id = operation["value_id"]
                key = operation["key"]
                value = operation["value"]
                program_name = operation["program_name"]
                mapping_name = operation["mapping_name"]
                from_transaction = operation["from_transaction"]
                await Database.update_mapping_key_value(cur, program_name, mapping_name, str(mapping_id), str(key_id), str(value_id), key.dump(), value.dump(), operation["height"], from_transaction)
            case FinalizeOperation.Type.RemoveKeyValue:
                mapping_id = operation["mapping_id"]
                key_id = operation["key_id"]
                key = operation["key"]
                program_name = operation["program_name"]
                mapping_name = operation["mapping_name"]
                from_transaction = operation["from_transaction"]
                height = operation["height"]
                await Database.remove_mapping_key_value(cur, program_name, mapping_name, str(mapping_id), str(key_id), key.dump(), height, from_transaction)
            case _:
                raise NotImplementedError

async def get_mapping_value(db: Database, program_id: str, mapping_name: str, key: str) -> Value:
    # where was this used?
    mapping_id = Field.loads(cached_get_mapping_id(program_id, mapping_name))
    if mapping_id not in global_mapping_cache:
        global_mapping_cache[mapping_id] = await mapping_cache_read(db, program_id, mapping_name)

    latest_edition = await db.get_program_latest_edition(program_id)
    if latest_edition is None:
        raise RuntimeError("program not found")
    if program_id in global_program_cache:
        program = global_program_cache[program_id][latest_edition]
    else:
        program_bytes = await db.get_program(str(program_id), latest_edition)
        if program_bytes is None:
            raise RuntimeError("program not found")
        program = Program.load(BytesIO(program_bytes))
        global_program_cache[str(program_id)][latest_edition] = program
    mapping = program.mappings[Identifier(value=mapping_name)]
    mapping_key_type = mapping.key.plaintext_type
    if not isinstance(mapping_key_type, LiteralPlaintextType):
        raise TypeError("unsupported key type")
    key_plaintext = LiteralPlaintext(literal=Literal.loads(Literal.Type(mapping_key_type.literal_type.value), key))
    key_id = Field.loads(cached_get_key_id(program_id, mapping_name, key_plaintext.dump()))
    if key_id not in global_mapping_cache[mapping_id]:
        raise ExecuteError(f"key {key} not found in mapping {mapping_id}", None, "", )
    else:
        value = global_mapping_cache[mapping_id][key_id]["value"]
        if not isinstance(value, PlaintextValue):
            raise TypeError("invalid value type")
    return value

async def preview_finalize_execution(db: Database, program: Program, function_name: Identifier, inputs: list[Value]) -> list[dict[str, Any]]:
    block = await db.get_latest_block()
    finalize_state = FinalizeState(block)
    return await execute_finalizer(
        db,
        None,
        finalize_state,
        TransitionID.load(BytesIO(b"\x00" * 32)),
        program,
        function_name,
        inputs,
        mapping_cache={},
        local_mapping_cache={},
        allow_state_change=False,
        execute_await=True,
    )