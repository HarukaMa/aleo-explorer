import asyncio
import time
from io import BytesIO
from typing import Any, cast, Optional

from starlette.exceptions import HTTPException
from starlette.requests import Request

from aleo_types import PlaintextValue, LiteralPlaintext, Literal, \
    Address, Value, StructPlaintext, Int, u64
from aleo_types.cached import cached_get_key_id
from db import Database
from .classes import UIAddress
from .template import htmx_template
from .utils import out_of_sync_check


@htmx_template("calc.jinja2")
async def calc_route(request: Request):
    db: Database = request.app.state.db
    block_summary, (total_solutions, avg_reward), sync_info = await asyncio.gather(
        db.get_latest_block_summary(),
        db.get_solution_stats(),
        out_of_sync_check(request.app.state.session, db),
    )
    proof_target = block_summary["proof_target"]
    ctx = {
        "proof_target": proof_target,
        "total_solutions": total_solutions,
        "avg_reward": avg_reward,
        "sync_info": sync_info,
    }
    return ctx, {'Cache-Control': 'public, max-age=60'}


@htmx_template("incentive.jinja2")
async def incentive_route(request: Request):
    db: Database = request.app.state.db
    try:
        page = request.query_params.get("p")
        if page is None:
            page = 1
        else:
            page = int(page)
    except:
        raise HTTPException(status_code=400, detail="Invalid page")
    address_count = await db.get_incentive_address_count()
    total_pages = (address_count // 50) + 1
    if page < 1 or page > total_pages:
        raise HTTPException(status_code=400, detail="Invalid page")
    start = 50 * (page - 1)
    leaderboard_data = await db.get_incentive_addresses(start, start + 50)
    data: list[dict[str, Any]] = []
    for line in leaderboard_data:
        data.append({
            "address": line["address"],
            "total_rewards": line["reward"],
        })
    now = int(time.time())
    total_credit = await db.get_incentive_total_reward()
    ratio = (now - 1719849600) / (86400 * 14) * 100
    sync_info = await out_of_sync_check(request.app.state.session, db)
    ctx = {
        "leaderboard": data,
        "page": page,
        "total_pages": total_pages,
        "total_credit": total_credit,
        "now": now,
        "ratio": ratio,
        "sync_info": sync_info,
    }
    return ctx, {'Cache-Control': 'public, max-age=15'}


def _classify_participation(b: dict[str, int]) -> dict[str, Any]:
    total = b["total_blocks"]
    in_committee = b["in_committee"]
    signed = b["signed"]
    if total == 0:
        return {"cls": "empty", "tip": "no blocks produced"}
    if in_committee == 0:
        return {"cls": "absent", "tip": f"not in committee ({total} blocks)"}
    missed = in_committee - signed
    miss_rate = missed / in_committee
    if miss_rate > 0.50:
        cls = "miss"
    elif miss_rate > 0.05:
        cls = "warn"
    else:
        cls = "ok"
    return {"cls": cls, "tip": f"{missed}/{in_committee} missed ({miss_rate * 100:.2f}%)"}


@htmx_template("address.jinja2")
async def address_route(request: Request):
    db: Database = request.app.state.db
    address = request.query_params.get("a")
    if not address:
        raise HTTPException(status_code=400, detail="Missing address")
    try:
        Address.loads(address)
    except:
        raise HTTPException(status_code=400, detail="Invalid address format")
    solutions = await db.get_recent_solutions_by_address(address)
    programs = await db.get_recent_programs_by_address(address)
    transitions = await db.get_address_recent_transitions(address)
    address_key = LiteralPlaintext(
        literal=Literal(
            type_=Literal.Type.Address,
            primitive=Address.loads(address),
        )
    )
    address_key_bytes = address_key.dump()
    account_key_id = cached_get_key_id("credits.aleo", "account", address_key_bytes)
    bonded_key_id = cached_get_key_id("credits.aleo", "bonded", address_key_bytes)
    unbonding_key_id = cached_get_key_id("credits.aleo", "unbonding", address_key_bytes)
    committee_key_id = cached_get_key_id("credits.aleo", "committee", address_key_bytes)
    delegated_key_id = cached_get_key_id("credits.aleo", "delegated", address_key_bytes)
    withdraw_key_id = cached_get_key_id("credits.aleo", "withdraw", address_key_bytes)
    public_balance_bytes = await db.get_mapping_value("credits.aleo", "account", account_key_id)
    bond_state_bytes = await db.get_mapping_value("credits.aleo", "bonded", bonded_key_id)
    unbond_state_bytes = await db.get_mapping_value("credits.aleo", "unbonding", unbonding_key_id)
    committee_state_bytes = await db.get_mapping_value("credits.aleo", "committee", committee_key_id)
    delegated_bytes = await db.get_mapping_value("credits.aleo", "delegated", delegated_key_id)
    stake_reward = await db.get_address_stake_reward(address)
    transfer_in = await db.get_address_transfer_in(address)
    transfer_out = await db.get_address_transfer_out(address)
    fee = await db.get_address_total_fee(address)
    program_name = await db.get_program_name_from_address(address)

    # if (len(solutions) == 0
    #     and len(programs) == 0
    #     and len(transitions) == 0
    #     and public_balance_bytes is None
    #     and bond_state_bytes is None
    #     and unbond_state_bytes is None
    #     and committee_state_bytes is None
    #     and stake_reward is None
    #     and transfer_in is None
    #     and transfer_out is None
    #     and fee is None
    #     and program_name is None
    # ):
    #     raise HTTPException(status_code=404, detail="Address not found")
    if len(solutions) > 0:
        solution_count = await db.get_solution_count_by_address(address)
        total_rewards = await db.get_address_puzzle_reward(address)
        speed, interval = await db.get_address_speed(address)
    else:
        solution_count = 0
        total_rewards = 0
        speed = 0
        interval = 0
    program_count = await db.get_program_count_by_address(address)
    interval_text = {
        0: "never",
        900: "15 minutes",
        1800: "30 minutes",
        3600: "1 hour",
        14400: "4 hours",
        43200: "12 hours",
        86400: "1 day",
    }
    recent_solutions: list[dict[str, Any]] = []
    for solution in solutions:
        recent_solutions.append({
            "height": solution["height"],
            "timestamp": solution["timestamp"],
            "reward": solution["reward"],
            "counter": solution["counter"],
            "target": solution["target"],
            "target_sum": solution["target_sum"],
            "solution_id": solution["solution_id"],
        })
    recent_programs: list[dict[str, Any]] = []
    for program in programs:
        deploy_info = await db.get_deploy_info_by_program_id(program["program_id"], program["edition"])
        if deploy_info is None:
            raise HTTPException(status_code=550, detail="Deploy info not found")
        recent_programs.append({
            "program_id": program["program_id"],
            "edition": program["edition"],
            "height": deploy_info["height"],
            "timestamp": deploy_info["timestamp"],
            "transaction_id": deploy_info["transaction_id"],
        })
    if public_balance_bytes is None:
        public_balance = 0
    else:
        value = cast(PlaintextValue, Value.load(BytesIO(public_balance_bytes)))
        plaintext = cast(LiteralPlaintext, value.plaintext)
        public_balance = int(cast(Int, plaintext.literal.primitive))
    if bond_state_bytes is None:
        bond_state = None
        withdrawal_address = None
    else:
        value = cast(PlaintextValue, Value.load(BytesIO(bond_state_bytes)))
        plaintext = cast(StructPlaintext, value.plaintext)
        validator = cast(LiteralPlaintext, plaintext["validator"])
        amount = cast(LiteralPlaintext, plaintext["microcredits"])
        bond_state = {
            "validator": str(validator.literal.primitive),
            "amount": int(cast(Int, amount.literal.primitive)),
        }
        withdraw_bytes = await db.get_mapping_value("credits.aleo", "withdraw", withdraw_key_id)
        if withdraw_bytes is None:
            withdrawal_address = None
        else:
            value = cast(PlaintextValue, Value.load(BytesIO(withdraw_bytes)))
            plaintext = cast(LiteralPlaintext, value.plaintext)
            withdrawal_address = str(plaintext.literal.primitive)
    if unbond_state_bytes is None:
        unbond_state = None
    else:
        value = cast(PlaintextValue, Value.load(BytesIO(unbond_state_bytes)))
        plaintext = cast(StructPlaintext, value.plaintext)
        amount = cast(LiteralPlaintext, plaintext["microcredits"])
        height = cast(LiteralPlaintext, plaintext["height"])
        unbond_state = {
            "amount": int(cast(Int, amount.literal.primitive)),
            "height": int(cast(u64, height.literal.primitive)),
        }
    if committee_state_bytes is None:
        committee_state = None
        address_stakes: Optional[dict[str, int]] = None
        uptime_windows: Optional[dict[str, Optional[float]]] = None
        participation: Optional[list[dict[str, Any]]] = None
    else:
        value = cast(PlaintextValue, Value.load(BytesIO(committee_state_bytes)))
        plaintext = cast(StructPlaintext, value.plaintext)
        commission = cast(LiteralPlaintext, plaintext["commission"])
        is_open = cast(LiteralPlaintext, plaintext["is_open"])
        committee_state = {
            "commission": int(cast(Int, commission.literal.primitive)),
            "is_open": bool(is_open.literal.primitive),
        }
        bonded_mapping_task = db.get_bonded_mapping_unchecked()
        uptime_windows_task = db.get_validator_uptime_windows(address)
        participation_buckets_task = db.get_validator_participation_buckets(address)
        bonded_mapping_raw, uptime_windows, participation_buckets = await asyncio.gather(
            bonded_mapping_task, uptime_windows_task, participation_buckets_task,
        )
        bonded_mapping = sorted(bonded_mapping_raw.items(), key=lambda x: x[1][1], reverse=True)
        address_stakes = {}
        for staker_addr, (validator_addr, stake_amount) in bonded_mapping:
            if str(validator_addr) == address:
                address_stakes[str(staker_addr)] = int(stake_amount)
                if len(address_stakes) >= 50:
                    break
        participation = [_classify_participation(b) for b in participation_buckets]
    if delegated_bytes is None:
        delegated = None
    else:
        value = cast(PlaintextValue, Value.load(BytesIO(delegated_bytes)))
        plaintext = cast(LiteralPlaintext, value.plaintext)
        delegated = int(cast(Int, plaintext.literal.primitive))
    if stake_reward is None:
        stake_reward = 0
    if transfer_in is None:
        transfer_in = 0
    if transfer_out is None:
        transfer_out = 0
    if fee is None:
        fee = 0

    recent_transitions: list[dict[str, Any]] = []
    for transition_data in transitions:
        transition = await db.get_transition(transition_data["transition_id"])
        if transition is None:
            raise HTTPException(status_code=550, detail="Transition not found")
        recent_transitions.append({
            "transition_id": transition_data["transition_id"],
            "height": transition_data["height"],
            "timestamp": transition_data["timestamp"],
            "program_id": transition.program_id,
            "function_name": transition.function_name,
        })

    sync_info = await out_of_sync_check(request.app.state.session, db)
    ctx = {
        "address": await UIAddress(address).resolve(db),
        "raw_address": address,
        "address_trunc": address[:14] + "..." + address[-6:],
        "solutions": recent_solutions,
        "programs": recent_programs,
        "total_rewards": total_rewards,
        "total_solutions": solution_count,
        "total_programs": program_count,
        "speed": speed,
        "timespan": interval_text[interval],
        "public_balance": public_balance,
        "bond_state": bond_state,
        "unbond_state": unbond_state,
        "committee_state": committee_state,
        "address_stakes": address_stakes,
        "delegated": delegated,
        "withdrawal_address": withdrawal_address,
        "uptime_windows": uptime_windows,
        "participation": participation,
        "stake_reward": stake_reward,
        "transfer_in": transfer_in,
        "transfer_out": transfer_out,
        "fee": fee,
        "transitions": recent_transitions,
        "program_name": program_name,
        "sync_info": sync_info,
    }
    return ctx, {'Cache-Control': 'public, max-age=15'}


@htmx_template("address_solution.jinja2")
async def address_solution_route(request: Request):
    db: Database = request.app.state.db
    address = request.query_params.get("a")
    if address is None:
        raise HTTPException(status_code=400, detail="Missing address")
    try:
        page = request.query_params.get("p")
        if page is None:
            page = 1
        else:
            page = int(page)
    except:
        raise HTTPException(status_code=400, detail="Invalid page")
    solution_count = await db.get_solution_count_by_address(address)
    total_pages = (solution_count // 50) + 1
    if page < 1 or page > total_pages:
        raise HTTPException(status_code=400, detail="Invalid page")
    start = 50 * (page - 1)
    solutions = await db.get_solution_by_address(address, start, start + 50)
    data: list[dict[str, Any]] = []
    for solution in solutions:
        data.append({
            "height": solution["height"],
            "timestamp": solution["timestamp"],
            "reward": solution["reward"],
            "counter": solution["counter"],
            "target": solution["target"],
            "target_sum": solution["target_sum"],
            "solution_id": solution["solution_id"],
        })
    sync_info = await out_of_sync_check(request.app.state.session, db)
    ctx = {
        "address": address,
        "address_trunc": address[:14] + "..." + address[-6:],
        "solutions": data,
        "page": page,
        "total_pages": total_pages,
        "sync_info": sync_info,
    }
    return ctx, {'Cache-Control': 'public, max-age=15'}