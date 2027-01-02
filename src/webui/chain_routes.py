import os
from io import BytesIO
from typing import Any, cast, Optional, ParamSpec, TypeVar, Callable, Awaitable

import aiohttp
import aleo_explorer_rust
from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import RedirectResponse

import util.arc0137
from aleo_types import u32, Transition, ExecuteTransaction, PrivateTransitionInput, \
    RecordTransitionInput, TransitionOutput, RecordTransitionOutput, DeployTransaction, PublicTransitionInput, \
    PublicTransitionOutput, PrivateTransitionOutput, ExternalRecordTransitionInput, \
    ExternalRecordTransitionOutput, AcceptedDeploy, AcceptedExecute, RejectedExecute, \
    FeeTransaction, RejectedDeploy, RejectedExecution, Identifier, Entry, FutureTransitionOutput, Future, \
    PlaintextArgument, FutureArgument, DynamicFutureArgument, StructPlaintext, Finalize, \
    PlaintextFinalizeType, StructPlaintextType, UpdateKeyValue, Value, Plaintext, RemoveKeyValue, FinalizeOperation, \
    NodeType, Fee, Option, Address, RejectedDeployment, \
    DynamicRecordTransitionInput, RecordWithDynamicIDTransitionInput, ExternalRecordWithDynamicIDTransitionInput, \
    DynamicRecordTransitionOutput, RecordWithDynamicIDTransitionOutput, ExternalRecordWithDynamicIDTransitionOutput, \
    Execution, IntentTransaction, BuiltinTransaction, SignedCall, AcceptedBuiltin, RejectedBuiltin, \
    AcceptedSignedExecution, RejectedSignedExecution
from aleo_types.cached import cached_get_key_id, cached_get_mapping_id
from db import Database
from util import arc0021
from util.global_cache import get_program
from util.typing_exc import Unreachable
from .classes import UIAddress
from .template import htmx_template
from .utils import function_signature, out_of_sync_check, function_definition

try:
    from line_profiler import profile  # pyright: ignore [reportUnknownVariableType, reportMissingImports]
except ImportError:
    P = ParamSpec('P')
    R = TypeVar('R')
    def profile(func: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            return await func(*args, **kwargs)
        return wrapper

DictList = list[dict[str, Any]]


def _inclusion_root(item: Fee | Execution) -> tuple[str, str]:
    if item.commitments_root is not None:
        return "Commitments root", str(item.commitments_root)
    return "Global state root", str(item.global_state_root)


@profile  # pyright: ignore [reportUntypedFunctionDecorator]
@htmx_template("block.jinja2")
async def block_route(request: Request):
    db: Database = request.app.state.db
    height = request.query_params.get("h")
    block_hash = request.query_params.get("bh")
    if height is None and block_hash is None:
        raise HTTPException(status_code=400, detail="Missing height or block hash")
    if height is not None:
        block = await db.get_block_by_height(u32(int(height)))
        if block is None:
            raise HTTPException(status_code=404, detail="Block not found")
        block_hash = block.block_hash
    elif block_hash is not None:
        block = await db.get_block_by_hash(block_hash)
        if block is None:
            raise HTTPException(status_code=404, detail="Block not found")
        height = block.header.metadata.height
    else:
        raise RuntimeError("unreachable")
    height = int(height)

    coinbase_reward = await db.get_block_coinbase_reward_by_height(height)
    css: DictList = []
    target_sum = 0
    if coinbase_reward is not None:
        solutions = await db.get_solution_by_height(height, 0, 100)
        for solution in solutions:
            css.append({
                "address": solution["address"],
                "address_trunc": solution["address"][:15] + "..." + solution["address"][-10:],
                "counter": solution["counter"],
                "target": solution["target"],
                "reward": solution["reward"],
                "solution_id": solution["solution_id"],
            })
            target_sum += solution["target"]
    ass: list[str] = list(map(str, block.aborted_solution_ids))
    txs: DictList = []
    total_base_fee = 0
    total_priority_fee = 0
    total_burnt_fee = 0
    for ct in block.transactions.transactions:
        # TODO: use proper fee calculation
        # fee_breakdown = await ct.get_fee_breakdown(db)
        tx = ct.transaction
        if isinstance(tx, IntentTransaction):
            base_fee, priority_fee = int(tx.header.base_fee), int(tx.header.priority_fee)
        elif isinstance(tx.fee, Fee):
            base_fee, priority_fee = tx.fee.amount
        elif tx.fee.value is not None:
            base_fee, priority_fee = tx.fee.value.amount
        else:
            base_fee, priority_fee = 0, 0
        burnt_fee = 0
        total_base_fee += base_fee
        total_priority_fee += priority_fee
        total_burnt_fee += burnt_fee
        if isinstance(ct, AcceptedDeploy):
            tx = ct.transaction
            if not isinstance(tx, DeployTransaction):
                raise HTTPException(status_code=550, detail="Invalid transaction type")
            t = {
                "tx_id": tx.id,
                "index": ct.index,
                "type": "Deploy",
                "state": "Accepted",
                "transitions_count": 1,
                "base_fee": base_fee - burnt_fee,
                "priority_fee": priority_fee,
                "burnt_fee": burnt_fee,
                "program_id": tx.deployment.program.id,
            }
            txs.append(t)
        elif isinstance(ct, AcceptedExecute):
            tx = ct.transaction
            if not isinstance(tx, ExecuteTransaction):
                raise HTTPException(status_code=550, detail="Invalid transaction type")
            fee = cast(Option[Fee], tx.fee).value
            if fee is not None:
                base_fee, priority_fee = fee.amount
            else:
                base_fee, priority_fee = 0, 0
            root_transition = tx.execution.transitions[-1]
            t = {
                "tx_id": tx.id,
                "index": ct.index,
                "type": "Execute",
                "state": "Accepted",
                "transitions_count": len(tx.execution.transitions) + bool(fee is not None),
                "base_fee": base_fee - burnt_fee,
                "priority_fee": priority_fee,
                "burnt_fee": burnt_fee,
                "root_transition": f"{root_transition.program_id}/{root_transition.function_name}",
            }
            txs.append(t)
        elif isinstance(ct, RejectedDeploy):
            tx = ct.transaction
            if not isinstance(tx, FeeTransaction):
                raise HTTPException(status_code=550, detail="Invalid transaction type")
            rejected = ct.rejected
            if not isinstance(rejected, RejectedDeployment):
                raise HTTPException(status_code=550, detail="Invalid rejected transaction type")
            base_fee, priority_fee = cast(Fee, tx.fee).amount
            t = {
                "tx_id": tx.id,
                "index": ct.index,
                "type": "Deploy",
                "state": "Rejected",
                "transitions_count": 1,
                "base_fee": base_fee - burnt_fee,
                "priority_fee": priority_fee,
                "burnt_fee": burnt_fee,
                "program_id": rejected.deploy.program.id,
            }
            txs.append(t)
        elif isinstance(ct, RejectedExecute):
            tx = ct.transaction
            if not isinstance(tx, FeeTransaction):
                raise HTTPException(status_code=550, detail="Invalid transaction type")
            base_fee, priority_fee = cast(Fee, tx.fee).amount
            rejected = ct.rejected
            if not isinstance(rejected, RejectedExecution):
                raise HTTPException(status_code=550, detail="Invalid rejected transaction type")
            root_transition = rejected.execution.transitions[-1]
            t = {
                "tx_id": tx.id,
                "index": ct.index,
                "type": "Execute",
                "state": "Rejected",
                "transitions_count": 1,
                "base_fee": base_fee - burnt_fee,
                "priority_fee": priority_fee,
                "burnt_fee": burnt_fee,
                "root_transition": f"{root_transition.program_id}/{root_transition.function_name}",
            }
            txs.append(t)
        elif isinstance(ct, (AcceptedBuiltin, RejectedBuiltin, AcceptedSignedExecution, RejectedSignedExecution)):
            tx = ct.transaction
            if not isinstance(tx, IntentTransaction):
                raise HTTPException(status_code=550, detail="Invalid transaction type")
            payload = tx.payload
            t = {
                "tx_id": tx.id,
                "index": ct.index,
                "type": "Builtin" if isinstance(tx, BuiltinTransaction) else "SignedExecution",
                "state": "Rejected" if isinstance(ct, (RejectedBuiltin, RejectedSignedExecution)) else "Accepted",
                "transitions_count": 0,
                "base_fee": base_fee - burnt_fee,
                "priority_fee": priority_fee,
                "burnt_fee": burnt_fee,
                "action": f"{payload.program_id}/{payload.function_name}" if isinstance(payload, SignedCall)
                          else "protocol_vote",
            }
            txs.append(t)
        else:
            raise HTTPException(status_code=550, detail="Unsupported transaction type")
    atxs: list[str] = list(map(str, block.aborted_transaction_ids))
    validators, all_validators_raw = await db.get_validator_by_height(height)
    all_validators_map = await UIAddress.resolve_many(db, [v["address"] for v in all_validators_raw])
    all_validators: list[UIAddress] = [all_validators_map[v["address"]] for v in all_validators_raw]

    sync_info = await out_of_sync_check(request.app.state.session, db)
    ctx = {
        "block": block,
        "block_hash_trunc": str(block_hash)[:12] + "..." + str(block_hash)[-6:],
        "validator": "Not implemented", # await db.get_miner_from_block_hash(block.block_hash),
        "coinbase_reward": coinbase_reward,
        "transactions": txs,
        "aborted_transactions": atxs,
        "coinbase_solutions": css,
        "aborted_solutions": ass,
        "target_sum": target_sum,
        "total_base_fee": total_base_fee,
        "total_priority_fee": total_priority_fee,
        "total_burnt_fee": total_burnt_fee,
        "validators": validators,
        "all_validators": all_validators,
        "sync_info": sync_info,
    }
    return ctx, {'Cache-Control': 'public, max-age=3600'}


@htmx_template("transaction.jinja2")
async def transaction_route(request: Request):
    db: Database = request.app.state.db
    tx_id = request.query_params.get("id")
    if tx_id is None:
        raise HTTPException(status_code=400, detail="Missing transaction id")
    tx_id = await db.get_updated_transaction_id(tx_id)
    is_confirmed = await db.is_transaction_confirmed(tx_id)
    if is_confirmed is None:
        raise HTTPException(status_code=404, detail="Transaction not found")
    if is_confirmed:
        confirmed_transaction = await db.get_confirmed_transaction(tx_id)
        if confirmed_transaction is None:
            raise HTTPException(status_code=550, detail="Database inconsistent")
        transaction = confirmed_transaction.transaction
        aborted = None
    else:
        confirmed_transaction = None
        transaction = await db.get_unconfirmed_transaction(tx_id)
        if transaction is None:
            raise HTTPException(status_code=404, detail="Transaction not found")
        aborted = await db.is_transaction_aborted(tx_id)
    first_seen = await db.get_transaction_first_seen(tx_id)
    index = -1
    original_txid: Optional[str] = None
    program_info: Optional[dict[str, Any]] = None
    if isinstance(transaction, DeployTransaction):
        transaction_type = "Deploy"
        if is_confirmed:
            transaction_state = "Accepted"
            if confirmed_transaction is None:
                raise Unreachable
            index = confirmed_transaction.index
        else:
            if aborted:
                transaction_state = "Aborted"
            else:
                transaction_state = "Unconfirmed"
            program_info = await db.get_deploy_transaction_program_info(tx_id)
            if program_info is None:
                raise HTTPException(status_code=550, detail="Database inconsistent")
    elif isinstance(transaction, ExecuteTransaction):
        transaction_type = "Execute"
        if is_confirmed:
            transaction_state = "Accepted"
            if confirmed_transaction is None:
                raise Unreachable
            index = confirmed_transaction.index
        else:
            if aborted:
                transaction_state = "Aborted"
            else:
                transaction_state = "Unconfirmed"
    elif isinstance(transaction, FeeTransaction):
        if confirmed_transaction is None:
            raise HTTPException(status_code=550, detail="Database inconsistent")
        index = confirmed_transaction.index
        if isinstance(confirmed_transaction, RejectedDeploy):
            transaction_type = "Deploy"
            transaction_state = "Rejected"
            program_info = await db.get_deploy_transaction_program_info(tx_id)
        elif isinstance(confirmed_transaction, RejectedExecute):
            transaction_type = "Execute"
            transaction_state = "Rejected"
        else:
            raise HTTPException(status_code=550, detail="Database inconsistent")
        original_txid = await db.get_rejected_transaction_original_id(tx_id)
    elif isinstance(transaction, IntentTransaction):
        transaction_type = "Builtin" if isinstance(transaction, BuiltinTransaction) else "SignedExecution"
        if is_confirmed:
            if confirmed_transaction is None:
                raise Unreachable
            index = confirmed_transaction.index
            if isinstance(confirmed_transaction, (RejectedBuiltin, RejectedSignedExecution)):
                transaction_state = "Rejected"
            else:
                transaction_state = "Accepted"
        else:
            if aborted:
                transaction_state = "Aborted"
            else:
                transaction_state = "Unconfirmed"
    else:
        raise HTTPException(status_code=550, detail="Unsupported transaction type")

    if aborted:
        height = await db.get_transaction_aborted_height(tx_id)
        if height is None:
            raise HTTPException(status_code=550, detail="Database inconsistent")
        block_info = await db.get_block_info_by_height(height)
        if block_info is None:
            raise HTTPException(status_code=550, detail="Database inconsistent")
        block_height = int(block_info["height"])
        block_confirm_time = block_info["confirm_timestamp"]
    elif confirmed_transaction is None:
        block_height = None
        block_confirm_time = None
    else:
        block_info = await db.get_block_info_by_transaction_id(tx_id)
        if block_info is None:
            raise HTTPException(status_code=550, detail="Database inconsistent")
        block_height = int(block_info["height"])
        block_confirm_time = block_info["confirm_timestamp"]

    fee = transaction.fee
    if isinstance(transaction, IntentTransaction):
        base_fee, priority_fee = int(transaction.header.base_fee), int(transaction.header.priority_fee)
    elif isinstance(fee, Fee):
        base_fee, priority_fee = fee.amount
    elif fee.value is not None:
        base_fee, priority_fee = fee.value.amount
    else:
        base_fee, priority_fee = 0, 0
    fee_auth = fee if isinstance(fee, Fee) else fee.value

    minimum_fee = base_fee
    storage_cost = 0
    synthesis_cost = 0
    constructor_cost = 0
    namespace_cost = 0
    finalize_costs: list[int] = []
    operation_cost = 0
    burnt = 0
    detailed_fee_breakdown = isinstance(
        confirmed_transaction, (AcceptedDeploy, AcceptedExecute, AcceptedBuiltin, AcceptedSignedExecution)
    )
    if detailed_fee_breakdown:
        if block_height is None:
            raise HTTPException(status_code=550, detail="Database inconsistent")
        breakdown = await confirmed_transaction.get_fee_breakdown(db, block_height)
        minimum_fee = breakdown.minimum_fee
        storage_cost = breakdown.storage_cost
        synthesis_cost = breakdown.synthesis_cost
        constructor_cost = breakdown.constructor_cost
        namespace_cost = breakdown.namespace_cost
        finalize_costs = breakdown.finalize_costs
        operation_cost = breakdown.operation_cost
        if priority_fee != breakdown.priority_fee:
            raise HTTPException(status_code=550, detail="Fee mismatch")
        burnt = breakdown.burnt

    sync_info = await out_of_sync_check(request.app.state.session, db)
    ctx: dict[str, Any] = {
        "tx_id": tx_id,
        "tx_id_trunc": str(tx_id)[:12] + "..." + str(tx_id)[-6:],
        "block_height": block_height,
        "block_confirm_time": block_confirm_time,
        "index": index,
        "transaction": transaction,
        "type": transaction_type,
        "state": transaction_state,
        "total_fee": base_fee + priority_fee,
        "base_fee": base_fee,
        "minimum_fee": minimum_fee,
        "storage_cost": storage_cost,
        "synthesis_cost": synthesis_cost,
        "constructor_cost": constructor_cost,
        "namespace_cost": namespace_cost,
        "finalize_costs": finalize_costs,
        "operation_cost": operation_cost,
        "priority_fee": priority_fee,
        "burnt_fee": burnt,
        "detailed_fee_breakdown": detailed_fee_breakdown,
        "fee_signature": fee_auth.signature if fee_auth is not None else None,
        "fee_tvk": fee_auth.tvk if fee_auth is not None else None,
        "first_seen": first_seen,
        "original_txid": original_txid,
        "program_info": program_info,
        "reject_reason": await db.get_transaction_reject_reason(tx_id) if transaction_state == "Rejected" else None,
        "aborted": aborted,
        "sync_info": sync_info,
    }

    if isinstance(transaction, DeployTransaction):
        deployment = transaction.deployment
        program = deployment.program
        fee_transition = cast(Fee, transaction.fee).transition
        ctx.update({
            "edition": int(deployment.edition),
            "program_id": str(program.id),
            "transitions": [{
                "transition_id": fee_transition.id,
                "action": f"{fee_transition.program_id}/{fee_transition.function_name}",
            }],
        })
    elif isinstance(transaction, ExecuteTransaction):
        inclusion_root_label, inclusion_root = _inclusion_root(transaction.execution)
        proof = transaction.execution.proof.value
        transitions: DictList = []

        for transition in transaction.execution.transitions:
            transitions.append({
                "transition_id": transition.id,
                "action":f"{transition.program_id}/{transition.function_name}",
                "obj": transition,
            })
        fee = cast(Option[Fee], transaction.fee).value
        if fee is not None:
            transition = fee.transition
            fee_transition = {
                "transition_id": transition.id,
                "action":f"{transition.program_id}/{transition.function_name}",
            }
        else:
            fee_transition = None
        ctx.update({
            "inclusion_root_label": inclusion_root_label,
            "inclusion_root": inclusion_root,
            "proof": proof,
            "proof_trunc": str(proof)[:30] + "..." + str(proof)[-30:] if proof else None,
            "transitions": transitions,
            "fee_transition": fee_transition,
        })
    elif isinstance(transaction, FeeTransaction):
        fee = cast(Fee, transaction.fee)
        inclusion_root_label, inclusion_root = _inclusion_root(fee)
        proof = fee.proof.value
        transitions = []
        rejected_transitions: DictList = []
        transition = fee.transition
        transitions.append({
            "transition_id": transition.id,
            "action":f"{transition.program_id}/{transition.function_name}",
        })
        if isinstance(confirmed_transaction, RejectedExecute):
            rejected = confirmed_transaction.rejected
            if not isinstance(rejected, RejectedExecution):
                raise HTTPException(status_code=550, detail="invalid rejected transaction")
            for transition in rejected.execution.transitions:
                transition: Transition
                program_id = transition.program_id
                latest_edition = await db.get_program_latest_edition(str(program_id))
                if latest_edition is None:
                    raise HTTPException(status_code=550, detail="Program not found")
                rejected_transitions.append({
                    "transition_id": transition.id,
                    "action": await function_signature(db, str(program_id), str(transition.function_name), latest_edition),
                })
        elif isinstance(confirmed_transaction, RejectedDeploy):
            rejected = confirmed_transaction.rejected
            if not isinstance(rejected, RejectedDeployment):
                raise HTTPException(status_code=550, detail="invalid rejected transaction")
        else:
            raise HTTPException(status_code=550, detail="Unsupported transaction type")
        ctx.update({
            "inclusion_root_label": inclusion_root_label,
            "inclusion_root": inclusion_root,
            "proof": proof,
            "proof_trunc": str(proof)[:30] + "..." + str(proof)[-30:] if proof else None,
            "transitions": transitions,
            "rejected_transitions": rejected_transitions,
        })
    elif isinstance(transaction, IntentTransaction): # type: ignore[reportUnnecessaryIsInstance] # future proof
        header = transaction.header
        payload = transaction.payload
        ctx.update({
            "signer": str(header.signer),
            "intent_signature": str(transaction.authorization.signature),
            "expires_at": int(header.expires_at),
            "intent_state_root": str(header.state_root),
            "transitions": [],
        })
        if isinstance(payload, SignedCall):
            ctx["call"] = {
                "program_id": str(payload.program_id),
                "function_name": str(payload.function_name),
                "edition": int(payload.edition),
                "inputs": [str(value) for value in payload.inputs],
            }
        else:
            ctx["vote"] = {
                "kind": "Deployment freeze" if payload.duration is not None else "Proof switch",
                "action": {1: "Activate", 2: "Clear"}.get(int(payload.action), str(payload.action)),
                "duration": None if payload.duration is None else int(payload.duration),
                "nonce": int(payload.nonce),
                "expires": int(payload.expires),
                "signers": [str(entry.signer) for entry in payload.entries],
            }
    else:
        raise HTTPException(status_code=550, detail="Unsupported transaction type")

    mapping_operations: Optional[list[dict[str, Any]]] = None
    if confirmed_transaction is not None and not aborted:
        if block_height is None:
            raise Unreachable
        limited_tracking = {
            cached_get_mapping_id("credits.aleo", "committee"): ("credits.aleo", "committee"),
            cached_get_mapping_id("credits.aleo", "bonded"): ("credits.aleo", "bonded"),
        }
        finalize_ops = await db.get_finalize_operations_by_height(block_height)
        fos: list[FinalizeOperation] = []
        untracked_fos: list[FinalizeOperation] = []
        for fo in finalize_ops:
            if isinstance(fo, (UpdateKeyValue, RemoveKeyValue)):
                if str(fo.mapping_id) in limited_tracking:
                    untracked_fos.append(fo)
                else:
                    fos.append(fo)
        mhs = await db.get_transaction_mapping_history_by_height(block_height)
        # TODO: remove compatibility after mainnet
        after_tracking = False
        if len(fos) + len(untracked_fos) == len(mhs):
            after_tracking = True
            fos = list(finalize_ops)
        if len(fos) == len(mhs):
            indices: list[int] = []
            untracked_indices: list[int] = []
            last_index = -1
            for fo in confirmed_transaction.finalize:
                if isinstance(fo, (UpdateKeyValue, RemoveKeyValue)):
                    if not after_tracking and fo in untracked_fos:
                        untracked_indices.append(untracked_fos.index(fo))
                    else:
                        last_index = fos.index(fo, last_index + 1)
                        indices.append(last_index)
            mapping_operations = []
            for i in untracked_indices:
                fo = untracked_fos[i]
                program_id, mapping_name = limited_tracking[str(fo.mapping_id)]
                if isinstance(fo, UpdateKeyValue):
                    mapping_operations.append({
                        "type": "Update",
                        "program_id": program_id,
                        "mapping_name": mapping_name,
                        "key": None,
                        "value": None,
                        "previous_value": None,
                    })
                elif isinstance(fo, RemoveKeyValue):
                    mapping_operations.append({
                        "type": "Remove",
                        "program_id": program_id,
                        "mapping_name": mapping_name,
                        "key": None,
                        "value": None,
                        "previous_value": None,
                    })
            for i in indices:
                fo = fos[i]
                mh = mhs[i]
                if str(fo.mapping_id) != str(mh["mapping_id"]):
                    mapping_operations = None
                    break
                limited_tracked = str(fo.mapping_id) in limited_tracking
                if isinstance(fo, UpdateKeyValue):
                    if mh["value"] is None:
                        mapping_operations = None
                        break
                    key_id = cached_get_key_id(mh["program_id"], mh["mapping"], mh["key"])
                    value_id = aleo_explorer_rust.get_value_id(str(key_id), mh["value"])
                    if value_id != str(fo.value_id):
                        mapping_operations = None
                        break
                    if limited_tracked:
                        previous_value = None
                    else:
                        previous_value = await db.get_mapping_history_previous_value(mh["id"], mh["key_id"])
                    if previous_value is not None:
                        previous_value = str(Value.load(BytesIO(previous_value)))
                    mapping_operations.append({
                        "type": "Update",
                        "program_id": mh["program_id"],
                        "mapping_name": mh["mapping"],
                        "key": str(Plaintext.load(BytesIO(mh["key"]))),
                        "value": str(Value.load(BytesIO(mh["value"]))),
                        "previous_value": previous_value,
                        "limited_tracked": limited_tracked,
                    })
                elif isinstance(fo, RemoveKeyValue):
                    if mh["value"] is not None:
                        mapping_operations = None
                        break
                    if limited_tracked:
                        previous_value = None
                    else:
                        previous_value = await db.get_mapping_history_previous_value(mh["id"], mh["key_id"])
                    if previous_value is not None:
                        previous_value = str(Value.load(BytesIO(previous_value)))
                    elif not limited_tracked:
                        mapping_operations = None
                        break
                    mapping_operations.append({
                        "type": "Remove",
                        "program_id": mh["program_id"],
                        "mapping_name": mh["mapping"],
                        "key": str(Plaintext.load(BytesIO(mh["key"]))),
                        "previous_value": previous_value,
                        "limited_tracked": limited_tracked,
                    })

    ctx["mapping_operations"] = mapping_operations

    return ctx, {'Cache-Control': 'public, max-age=15'}


@htmx_template("transition.jinja2")
async def transition_route(request: Request):
    db: Database = request.app.state.db
    ts_id = request.query_params.get("id")
    if ts_id is None:
        raise HTTPException(status_code=400, detail="Missing transition id")
    transition = await db.get_transition(ts_id)
    if transition is None:
        raise HTTPException(status_code=404, detail="Transition not found")
    transaction_context = await db.get_transaction_context_from_transition_id(ts_id)
    if transaction_context is None or transaction_context["height"] is None or transaction_context["index"] is None:
        raise HTTPException(status_code=404, detail="Transition not found")
    transaction_id = transaction_context["transaction_id"]
    confirmed = await db.get_confirmed_transaction(transaction_id)
    if confirmed is None:
        raise HTTPException(status_code=550, detail="Database inconsistent")
    if isinstance(confirmed, AcceptedDeploy):
        tx = confirmed.transaction
        if not isinstance(tx, DeployTransaction):
            raise HTTPException(status_code=550, detail="Database inconsistent")
        fee = cast(Fee, tx.fee)
        if str(fee.transition.id) != ts_id:
            raise HTTPException(status_code=550, detail="Transition not found in block")
        state = "Accepted"
    elif isinstance(confirmed, AcceptedExecute):
        tx = confirmed.transaction
        if not isinstance(tx, ExecuteTransaction):
            raise HTTPException(status_code=550, detail="Database inconsistent")
        state = "Accepted"
        fee = cast(Option[Fee], tx.fee).value
        found = any(str(ts.id) == ts_id for ts in tx.execution.transitions)
        if not found and fee is not None:
            found = str(fee.transition.id) == ts_id
        if not found:
            raise HTTPException(status_code=550, detail="Transition not found in block")
    elif isinstance(confirmed, RejectedExecute):
        tx = confirmed.transaction
        if not isinstance(tx, FeeTransaction):
            raise HTTPException(status_code=550, detail="Database inconsistent")
        fee = cast(Fee, tx.fee)
        if str(fee.transition.id) == ts_id:
            state = "Accepted"
        else:
            rejected = confirmed.rejected
            if not isinstance(rejected, RejectedExecution):
                raise HTTPException(status_code=550, detail="Database inconsistent")
            if not any(str(ts.id) == ts_id for ts in rejected.execution.transitions):
                raise HTTPException(status_code=550, detail="Transition not found in block")
            state = "Rejected"
    else:
        raise HTTPException(status_code=550, detail="Not implemented")

    program_id = transition.program_id
    function_name = transition.function_name
    tpk = transition.tpk
    tcm = transition.tcm

    inputs: DictList = []
    for input_ in transition.inputs:
        if isinstance(input_, PublicTransitionInput):
            inputs.append({
                "type": "Public",
                "plaintext_hash": input_.plaintext_hash,
                "plaintext": input_.plaintext.value,
            })
        elif isinstance(input_, PrivateTransitionInput):
            inputs.append({
                "type": "Private",
                "ciphertext_hash": input_.ciphertext_hash,
                "ciphertext": input_.ciphertext.value,
            })
        elif isinstance(input_, RecordTransitionInput):
            inputs.append({
                "type": "Record",
                "serial_number": input_.serial_number,
                "tag": input_.tag,
            })
        elif isinstance(input_, ExternalRecordTransitionInput):
            inputs.append({
                "type": "External record",
                "commitment": input_.input_commitment,
            })
        elif isinstance(input_, DynamicRecordTransitionInput):
            inputs.append({
                "type": "Dynamic record",
                "hash": input_.input_hash,
            })
        elif isinstance(input_, RecordWithDynamicIDTransitionInput):
            inputs.append({
                "type": "Record",
                "serial_number": input_.serial_number,
                "tag": input_.tag,
                "dynamic_id": input_.dynamic_id,
            })
        elif isinstance(input_, ExternalRecordWithDynamicIDTransitionInput):
            inputs.append({
                "type": "External record",
                "commitment": input_.external_hash,
                "dynamic_id": input_.dynamic_id,
            })
        else:
            raise HTTPException(status_code=550, detail="Not implemented")

    outputs: DictList = []
    self_future: Optional[Future] = None
    for output in transition.outputs:
        output: TransitionOutput
        if isinstance(output, PublicTransitionOutput):
            outputs.append({
                "type": "Public",
                "plaintext_hash": output.plaintext_hash,
                "plaintext": output.plaintext.value,
            })
        elif isinstance(output, PrivateTransitionOutput):
            outputs.append({
                "type": "Private",
                "ciphertext_hash": output.ciphertext_hash,
                "ciphertext": output.ciphertext.value,
            })
        elif isinstance(output, RecordTransitionOutput):
            output_data: dict[str, Any] = {
                "type": "Record",
                "commitment": output.commitment,
                "checksum": output.checksum,
                "record": output.record_ciphertext.value,
                "sender_ciphertext": output.sender_ciphertext.value,
            }
            record = output.record_ciphertext.value
            if record is not None:
                record_data: dict[str, Any] = {
                    "owner": record.owner,
                }
                data: list[tuple[Identifier, Entry[Any]]] = []
                for identifier, entry in record.data:
                    data.append((identifier, entry))
                record_data["data"] = data
                output_data["record_data"] = record_data
            outputs.append(output_data)
        elif isinstance(output, ExternalRecordTransitionOutput):
            outputs.append({
                "type": "External record",
                "commitment": output.commitment,
            })
        elif isinstance(output, FutureTransitionOutput):
            outputs.append({
                "type": "Future",
                "future_hash": output.future_hash,
                "future": output.future.value,
            })
            if output.future.value is not None:
                future = output.future.value
                if future.program_id == program_id and future.function_name == function_name:
                    self_future = future
        elif isinstance(output, DynamicRecordTransitionOutput):
            outputs.append({
                "type": "Dynamic record",
                "commitment": output.commitment,
            })
        elif isinstance(output, RecordWithDynamicIDTransitionOutput):
            output_data: dict[str, Any] = {
                "type": "Record",
                "commitment": output.commitment,
                "checksum": output.checksum,
                "record": output.record_ciphertext.value,
                "sender_ciphertext": output.sender_ciphertext.value,
                "dynamic_id": output.dynamic_id,
            }
            record = output.record_ciphertext.value
            if record is not None:
                record_data: dict[str, Any] = {
                    "owner": record.owner,
                }
                data: list[tuple[Identifier, Entry[Any]]] = []
                for identifier, entry in record.data:
                    data.append((identifier, entry))
                record_data["data"] = data
                output_data["record_data"] = record_data
            outputs.append(output_data)
        elif isinstance(output, ExternalRecordWithDynamicIDTransitionOutput):
            outputs.append({
                "type": "External record",
                "commitment": output.external_hash,
                "dynamic_id": output.dynamic_id,
            })
        else:
            raise HTTPException(status_code=550, detail="Not implemented")

    finalizes: list[dict[str, str]] = []
    if self_future is not None:
        for i, argument in enumerate(self_future.arguments):
            if isinstance(argument, PlaintextArgument):
                struct_type = ""
                if isinstance(argument.plaintext, StructPlaintext):
                    # program signatures won't change or disappear, just use the latest edition is fine
                    latest_edition = await db.get_program_latest_edition(str(program_id))
                    if latest_edition is None:
                        raise HTTPException(status_code=550, detail="Program not found")
                    program = await get_program(db, str(program_id), latest_edition)
                    if program is None:
                        raise HTTPException(status_code=550, detail="Program not found")
                    finalize = cast(Finalize, program.functions[transition.function_name].finalize.value)
                    finalize_type = cast(PlaintextFinalizeType, finalize.inputs[i].finalize_type)
                    struct_type = str(finalize_type.plaintext_type)
                finalizes.append({
                    "type": "Plaintext",
                    "struct_type": struct_type,
                    "value": str(argument.plaintext)
                })
            elif isinstance(argument, FutureArgument):
                future = argument.future
                finalizes.append({
                    "type": "Future",
                    "value": f"{future.program_id}/{future.function_name}(...)",
                })
            elif isinstance(argument, DynamicFutureArgument):
                finalizes.append({
                    "type": "Dynamic future",
                    "value": str(argument.dynamic_future.checksum),
                })
    latest_edition = await db.get_program_latest_edition(str(program_id))
    if latest_edition is None:
        raise HTTPException(status_code=550, detail="Program not found")

    sync_info = await out_of_sync_check(request.app.state.session, db)
    ctx = {
        "ts_id": ts_id,
        "ts_id_trunc": str(ts_id)[:12] + "..." + str(ts_id)[-6:],
        "transaction_id": transaction_id,
        "transition": transition,
        "state": state,
        "program_id": program_id,
        "function_name": function_name,
        "tpk": tpk,
        "tcm": tcm,
        "function_signature": await function_signature(db, str(program_id), str(function_name), latest_edition),
        "function_definition": await function_definition(db, str(program_id), str(function_name), latest_edition),
        "inputs": inputs,
        "outputs": outputs,
        "finalizes": finalizes,
        "sync_info": sync_info,
    }
    return ctx, {'Cache-Control': 'public, max-age=15'}


@htmx_template("search_result.jinja2")
async def search_route(request: Request):
    db: Database = request.app.state.db
    query = request.query_params.get("q")
    if query is None:
        raise HTTPException(status_code=400, detail="Missing query")
    query = query.lower().strip()
    remaining_query = dict(request.query_params)
    del remaining_query["q"]
    if remaining_query:
        remaining_query = "&" + "&".join([f"{k}={v}" for k, v in remaining_query.items()])
    else:
        remaining_query = ""
    try:
        height = int(query)
        return RedirectResponse(f"/block?h={height}{remaining_query}", status_code=302)
    except ValueError:
        pass
    if query.startswith("aprivatekey1zkp"):
        raise HTTPException(status_code=400, detail=">>> YOU HAVE LEAKED YOUR PRIVATE KEY <<< Please throw it away and generate a new one.")
    elif query.startswith("ab1"):
        # block hash
        blocks = await db.search_block_hash(query)
        if not blocks:
            raise HTTPException(status_code=404, detail="Block not found")
        if len(blocks) == 1:
            return RedirectResponse(f"/block?bh={blocks[0]}{remaining_query}", status_code=302)
        too_many = False
        if len(blocks) > 50:
            blocks = blocks[:50]
            too_many = True
        ctx = {
            "query": query,
            "type": "block",
            "blocks": blocks,
            "too_many": too_many,
        }
        return ctx, {'Cache-Control': 'public, max-age=15'}
    elif query.startswith("at1"):
        # transaction id
        transactions = await db.search_transaction_id(query)
        if not transactions:
            raise HTTPException(status_code=404, detail="Transaction not found")
        if len(transactions) == 1:
            return RedirectResponse(f"/transaction?id={transactions[0]}{remaining_query}", status_code=302)
        too_many = False
        if len(transactions) > 50:
            transactions = transactions[:50]
            too_many = True
        ctx = {
            "query": query,
            "type": "transaction",
            "transactions": transactions,
            "too_many": too_many,
        }
        return ctx, {'Cache-Control': 'public, max-age=15'}
    elif query.startswith("au1"):
        # transition id
        transitions = await db.search_transition_id(query)
        if not transitions:
            raise HTTPException(status_code=404, detail="Transition not found")
        if len(transitions) == 1:
            return RedirectResponse(f"/transition?id={transitions[0]}{remaining_query}", status_code=302)
        too_many = False
        if len(transitions) > 50:
            transitions = transitions[:50]
            too_many = True
        ctx = {
            "query": query,
            "type": "transition",
            "transitions": transitions,
            "too_many": too_many,
        }
        return ctx, {'Cache-Control': 'public, max-age=15'}
    elif query.startswith("aleo1"):
        # address
        addresses = await db.search_address(query)
        if not addresses:
            try: # try to convert to a valid address
                Address.loads(query)
                return RedirectResponse(f"/address?a={query}{remaining_query}", status_code=302)
            except:
                raise HTTPException(status_code=400, detail="Invalid address format")
        if len(addresses) == 1:
            return RedirectResponse(f"/address?a={addresses[0]}{remaining_query}", status_code=302)
        too_many = False
        if len(addresses) > 50:
            addresses = addresses[:50]
            too_many = True
        ctx = {
            "query": query,
            "type": "address",
            "addresses": addresses,
            "too_many": too_many,
        }
        return ctx, {'Cache-Control': 'public, max-age=15'}
    elif query.startswith("solution1"):
        # solution id
        solutions = await db.search_solution(query)
        if not solutions:
            raise HTTPException(status_code=404, detail="Solution not found")
        if len(solutions) == 1:
            height = await db.get_solution_block_height(solutions[0])
            return RedirectResponse(f"/block?h={height}{remaining_query}", status_code=302)
        too_many = False
        if len(solutions) > 50:
            solutions = solutions[:50]
            too_many = True
        ctx = {
            "query": query,
            "type": "solution",
            "solutions": solutions,
            "too_many": too_many,
        }
        return ctx, {'Cache-Control': 'public, max-age=15'}
    elif query.endswith(".ans"):
        address = await util.arc0137.get_address_from_domain(db, query)
        if address is None:
            raise HTTPException(status_code=404, detail="ANS domain not found")
        if address == "":
            raise HTTPException(status_code=404, detail="ANS domain is private")
        return RedirectResponse(f"/address?a={address}{remaining_query}", status_code=302)
    else:
        # have to do this to support program name prefix search
        programs = await db.search_program(query)
        if programs:
            if len(programs) == 1:
                return RedirectResponse(f"/program?id={programs[0]}{remaining_query}", status_code=302)
            too_many = False
            if len(programs) > 50:
                programs = programs[:50]
                too_many = True
            ctx = {
                "query": query,
                "type": "program",
                "programs": programs,
                "too_many": too_many,
            }
            return ctx, {'Cache-Control': 'public, max-age=15'}
    raise HTTPException(status_code=404, detail="Unknown object type or searching is not supported")


@htmx_template("blocks.jinja2")
async def blocks_route(request: Request):
    db: Database = request.app.state.db
    try:
        page = request.query_params.get("p")
        if page is None:
            page = 1
        else:
            page = int(page)
    except:
        raise HTTPException(status_code=400, detail="Invalid page")
    total_blocks = await db.get_latest_height()
    if not total_blocks:
        raise HTTPException(status_code=550, detail="No blocks found")
    total_pages = (total_blocks // 50) + 1
    if page < 1 or page > total_pages:
        raise HTTPException(status_code=400, detail="Invalid page")
    start = total_blocks - 50 * (page - 1)
    blocks = await db.get_blocks_range_fast(start, start - 50)

    sync_info = await out_of_sync_check(request.app.state.session, db)
    ctx = {
        "blocks": blocks,
        "page": page,
        "total_pages": total_pages,
        "sync_info": sync_info,
    }
    return ctx, {'Cache-Control': 'public, max-age=15'}


@htmx_template("validators.jinja2")
async def validators_route(request: Request):
    db: Database = request.app.state.db
    try:
        page = request.query_params.get("p")
        if page is None:
            page = 1
        else:
            page = int(page)
    except:
        raise HTTPException(status_code=400, detail="Invalid page")
    latest_height = await db.get_latest_height()
    if latest_height is None:
        raise HTTPException(status_code=550, detail="No blocks found")
    total_validators = await db.get_validator_count_at_height(latest_height)
    if not total_validators:
        raise HTTPException(status_code=550, detail="No validators found")
    total_pages = (total_validators // 50) + 1
    if page < 1 or page > total_pages:
        raise HTTPException(status_code=400, detail="Invalid page")
    start = 50 * (page - 1)
    validators_data = await db.get_validators_range_at_height(latest_height, start, start + 50)
    validators_addresses = await UIAddress.resolve_many(db, [v["address"] for v in validators_data])
    validators: list[dict[str, Any]] = []
    total_stake = 0
    for validator in validators_data:
        validators.append({
            "address": validators_addresses[validator["address"]],
            "stake": validator["stake"],
            "uptime": validator["uptime"] * 100,
            "commission": validator["commission"],
            "open": validator["is_open"],
        })
        total_stake += validator["stake"]

    sync_info = await out_of_sync_check(request.app.state.session, db)
    ctx = {
        "validators": validators,
        "total_stake": total_stake,
        "page": page,
        "total_pages": total_pages,
        "sync_info": sync_info,
    }
    return ctx, {'Cache-Control': 'public, max-age=15'}


@htmx_template("unconfirmed_transactions.jinja2")
async def unconfirmed_transactions_route(request: Request):
    db: Database = request.app.state.db
    try:
        page = request.query_params.get("p")
        if page is None:
            page = 1
        else:
            page = int(page)
    except:
        raise HTTPException(status_code=400, detail="Invalid page")
    total_transactions = await db.get_unconfirmed_transaction_count()
    total_pages = (total_transactions // 50) + 1
    if page < 1 or page > total_pages:
        raise HTTPException(status_code=400, detail="Invalid page")
    start = 50 * (page - 1)
    data = await db.get_unconfirmed_transactions_range_fast(start, 50)
    transactions: list[dict[str, Any]] = [
        {
            "tx_id": tx["transaction_id"],
            "type": tx["type"],
            "first_seen": tx["timestamp"],
        }
        for tx in data
    ]

    sync_info = await out_of_sync_check(request.app.state.session, db)
    ctx = {
        "transactions": transactions,
        "page": page,
        "total_pages": total_pages,
        "sync_info": sync_info,
    }
    return ctx, {'Cache-Control': 'public, max-age=5'}

async def solution_route(request: Request):
    db: Database = request.app.state.db
    solution_id = request.query_params.get("id")
    if solution_id is None:
        raise HTTPException(status_code=400, detail="Missing solution id")
    height = await db.get_solution_block_height(solution_id)
    if height is None:
        raise HTTPException(status_code=404, detail="Solution not found")
    return RedirectResponse(f"/block?h={height}", status_code=302)

@htmx_template("nodes.jinja2")
async def nodes_route(request: Request):
    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("WEBAPI_PORT", 8002));
    session = aiohttp.ClientSession(headers={
        "Authorization": "Token " + os.environ.get("WEBAPI_TOKEN", "token"),
    })
    try:
        async with session.get(f"http://{host}:{port}/nodes") as response:
            ctx = await response.json()
            ctx["nodes"] = dict(ctx["nodes"])
        for node in ctx["nodes"].values():
            if (node_type := node.get("node_type", None)) is not None:
                node["node_type"] = NodeType(node_type)
    except:
        from traceback import print_exc
        print_exc()
        ctx = {}
    return ctx, {'Cache-Control': 'no-cache'}


@htmx_template("tokens.jinja2")
async def tokens_route(request: Request):
    db: Database = request.app.state.db
    try:
        page = request.query_params.get("p")
        if page is None:
            page = 1
        else:
            page = int(page)
    except:
        raise HTTPException(status_code=400, detail="Invalid page")
    tokens = await arc0021.token_list(db)
    total_pages = (len(tokens) // 50) + 1
    if page < 1 or page > total_pages:
        raise HTTPException(status_code=400, detail="Invalid page")
    start = 50 * (page - 1)
    tokens = tokens[start:start + 50]
    ctx = {
        "tokens": tokens,
        "page": page,
        "total_pages": total_pages,
    }
    return ctx, {'Cache-Control': 'public, max-age=15'}

