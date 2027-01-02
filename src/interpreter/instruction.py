from functools import cache

from aleo_explorer_rust import RustExecuteError
from typing import TYPE_CHECKING

from aleo_types import *
from db import Database
from interpreter.environment import Registers
from interpreter.utils import load_active_program, load_plaintext_from_operand, store_plaintext_to_register, FinalizeState
from node import Network
from util.global_cache import get_program

IT = Instruction.Type
HT = HashInstruction.Type
CmT = CommitInstruction.Type
CsT = CastType.Type

if TYPE_CHECKING:
    from typing_extensions import TypeIs

_T = TypeVar("_T")


@cache
def _is_subclass(concrete: type, cls: type) -> bool:
    return issubclass(concrete, cls)


def _is_type(value: object, cls: type[_T]) -> "TypeIs[_T]":
    # Instruction specializations and method-only traits are determined by the class.
    return _is_subclass(type(value), cls)


async def execute_instruction(instruction: Instruction, program: Program, registers: Registers, finalize_state: FinalizeState,
                        db: Database):
    literals = instruction.literals
    if _is_type(literals, Literals):
        num_operands = literals.num_operands
        operands = literals.operands[:num_operands]
        destination = literals.destination
        await literal_ops[instruction.type](operands, destination, registers, finalize_state, db, program)
    elif _is_type(literals, CastInstruction):
        operands = literals.operands
        destination = literals.destination
        cast_type = literals.cast_type
        await cast_op(operands, destination, cast_type, program, registers, finalize_state, db,
                      lossy=instruction.type == IT.CastLossy)
    elif type(literals) is CallInstruction:
        raise NotImplementedError
    elif _is_type(literals, AssertInstruction):
        variant = literals.variant
        if variant == 0:
            await assert_eq(literals.operands, registers, finalize_state, db, program)
        elif variant == 1:
            await assert_neq(literals.operands, registers, finalize_state, db, program)
        else:
            raise NotImplementedError
    elif _is_type(literals, HashInstruction):
        type_ = literals.type
        await hash_op(literals.operands, literals.destination, literals.destination_type, registers, finalize_state, type_, db, program)
    elif _is_type(literals, CommitInstruction):
        type_ = literals.type
        await commit_op(literals.operands, literals.destination, literals.destination_type, registers, finalize_state, type_, db, program)
    elif _is_type(literals, DeserializeInstruction):
        variant = literals.variant
        await deserialize_op(literals.operand, literals.destination, literals.destination_type, registers, finalize_state, variant, db, program)
    elif _is_type(literals, SerializeInstruction):
        variant = literals.variant
        await serialize_op(literals.operand, literals.destination, literals.destination_type, registers, finalize_state, variant, db, program)
    elif _is_type(literals, ECDSAVerifyInstruction):
        variant = literals.variant
        await ecdsa_verify_ops(literals.operands, literals.destination, registers, finalize_state, variant, db, program)
    elif _is_type(literals, SignatureVerifyInstruction):
        await signature_verify_ops(literals, registers, finalize_state, db, program)
    elif _is_type(literals, SnarkVerifyInstruction):
        variant = literals.variant
        await snark_verify_ops(literals.operands, literals.destination, registers, finalize_state, variant, db, program)
    elif type(literals) is CallDynamicInstruction or type(literals) is GetRecordDynamicInstruction:
        raise NotImplementedError(f"{type(literals).__name__} is not supported in finalize")
    else:
        raise NotImplementedError


async def abs_(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    if type(op) is not LiteralPlaintext:
        raise TypeError("operand must be literal")
    if not _is_type(op.literal.primitive, Abs):
        raise TypeError("operand must be absolute")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op.literal.type,
            primitive=abs(op.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def abs_wrapped(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    if type(op) is not LiteralPlaintext:
        raise TypeError("operand must be literal")
    if not _is_type(op.literal.primitive, AbsWrapped):
        raise TypeError("operand must be absolute")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op.literal.type,
            primitive=op.literal.primitive.abs_wrapped(),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def add(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    op1_primitive = op1.literal.primitive
    op2_primitive = op2.literal.primitive
    if not _is_type(op1_primitive, Add):
        raise TypeError("operands must be addable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1_primitive + op2_primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def add_wrapped(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, AddWrapped):
        raise TypeError("operands must be addable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive.add_wrapped(op2.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def and_(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, And):
        raise TypeError("operands must be andable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive & op2.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def assert_eq(operands: tuple[Operand, Operand], registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if op1 != op2:
        raise AssertionError("assertion failed: {} != {}".format(op1, op2))

async def assert_neq(operands: tuple[Operand, Operand], registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if op1 == op2:
        raise AssertionError("assertion failed: {} == {}".format(op1, op2))

async def call_op(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    raise NotImplementedError

async def _resolve_struct(expected: StructPlaintextType | ExternalStructPlaintextType, owner: Program,
                          db: Database, state: FinalizeState, external_programs: dict[str, Program]) -> tuple[Program, Struct]:
    if isinstance(expected, ExternalStructPlaintextType):
        locator = expected.locator
        pid = str(locator.id)
        if locator.id == owner.id or not any(imp.program_id == locator.id for imp in owner.imports):
            raise RustExecuteError(f"External program '{pid}' is not imported")
        if pid not in external_programs:
            external_programs[pid] = await load_active_program(db, pid, state)
        owner = external_programs[pid]
        name = locator.resource
    else:
        name = expected.struct
    definition = owner.structs.get(name)
    if definition is None or definition.name != name:
        raise RustExecuteError(f"Struct '{name}' is not defined in '{owner.id}'")
    return owner, definition


async def verify_plaintext_type(value: Plaintext, expected: PlaintextType, owner: Program, db: Database,
                                state: FinalizeState, external_programs: dict[str, Program], depth: int = 0) -> None:
    if depth > 32:
        raise RustExecuteError("Plaintext exceeded maximum depth of 32")
    if isinstance(expected, LiteralPlaintextType):
        if type(value) is not LiteralPlaintext or value.literal.type.value != expected.literal_type.value:
            raise RustExecuteError(f"Expected '{expected}', found '{value}'")
    elif isinstance(expected, (StructPlaintextType, ExternalStructPlaintextType)):
        owner, definition = await _resolve_struct(expected, owner, db, state, external_programs)
        if type(value) is not StructPlaintext or not 1 <= len(value.members) <= 32 or len(value.members) != len(definition.members):
            raise RustExecuteError(f"Expected '{expected}', found '{value}'")
        for i, (name, member_type) in enumerate(definition.members):
            member_name, member_value = value.members[i]
            if member_name != name:
                raise RustExecuteError(f"Expected member '{name}', found '{member_name}'")
            await verify_plaintext_type(member_value, member_type, owner, db, state, external_programs, depth + 1)
    elif isinstance(expected, ArrayPlaintextType):
        if type(value) is not ArrayPlaintext or len(value.elements) != int(expected.array_type.length):
            raise RustExecuteError(f"Expected '{expected}', found '{value}'")
        for element in value.elements:
            await verify_plaintext_type(element, expected.array_type.element_type, owner, db, state, external_programs, depth + 1)
    else:
        raise RustExecuteError("invalid plaintext type")


async def cast_op(operands: list[Operand], destination: Register, cast_type: CastType, program: Program,
                  registers: Registers, finalize_state: FinalizeState, db: Database, *, lossy: bool = False):
    if lossy and (type(cast_type) is not PlaintextCastType or type(cast_type.plaintext_type) is not LiteralPlaintextType):
        raise RustExecuteError("cast.lossy is only supported for casting to a literal type")
    inputs = [await load_plaintext_from_operand(op, registers, finalize_state, db, program) for op in operands]
    if isinstance(cast_type, (GroupXCoordinateCastType, GroupYCoordinateCastType)):
        if len(inputs) != 1:
            raise RustExecuteError("Casting to a group coordinate requires exactly 1 operand")
        plaintext = inputs[0]
        if type(plaintext) is not LiteralPlaintext or type(plaintext.literal.primitive) is not Group:
            raise RustExecuteError("Casting to a group coordinate requires a group element")
        group = plaintext.literal.primitive
        coordinate = group.to_x_coordinate() if type(cast_type) is GroupXCoordinateCastType else group.to_y_coordinate()
        res = LiteralPlaintext(literal=Literal(type_=Literal.Type.Field, primitive=coordinate))
        store_plaintext_to_register(res, destination, registers)
        return
    if type(cast_type) is not PlaintextCastType:
        raise RustExecuteError("Cannot cast to a record in a finalize scope")
    plaintext_type = cast_type.plaintext_type
    external_programs: dict[str, Program] = {}
    if type(plaintext_type) is LiteralPlaintextType:
        if len(inputs) != 1:
            raise RustExecuteError("Casting to a literal requires exactly 1 operand")
        plaintext = inputs[0]
        if type(plaintext) is not LiteralPlaintext:
            raise RustExecuteError("Casting to a literal requires a literal")
        primitive = plaintext.literal.primitive
        if not _is_type(primitive, Cast):
            raise RustExecuteError(f"Cannot cast a {plaintext.literal.type.name.lower()} literal to another type.")
        literal_type = plaintext_type.literal_type
        res = LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type(literal_type.value),
                primitive=primitive.cast(literal_type, lossy=lossy),
            )
        )
        store_plaintext_to_register(res, destination, registers)
    elif type(plaintext_type) is StructPlaintextType or type(plaintext_type) is ExternalStructPlaintextType:
        if not 1 <= len(inputs) <= 32:
            raise RustExecuteError("Casting to a struct requires 1 to 32 operands")
        owner_program, struct_definition = await _resolve_struct(plaintext_type, program, db, finalize_state, external_programs)
        if len(struct_definition.members) != len(inputs):
            raise RustExecuteError(f"Casting to '{plaintext_type}' requires {len(struct_definition.members)} operands")
        members: list[Tuple[Identifier, Plaintext]] = []
        for i, (name, member_type) in enumerate(struct_definition.members):
            await verify_plaintext_type(inputs[i], member_type, owner_program, db, finalize_state, external_programs)
            members.append(Tuple[Identifier, Plaintext]((name, inputs[i])))
        struct_plaintext = StructPlaintext(members=Vec[Tuple[Identifier, Plaintext], u8](members))
        store_plaintext_to_register(struct_plaintext, destination, registers)
    elif type(plaintext_type) is ArrayPlaintextType:
        array_type = plaintext_type.array_type
        if not inputs or len(inputs) != int(array_type.length):
            raise RustExecuteError(f"Casting to '{plaintext_type}' requires {array_type.length} operands")
        for element in inputs:
            await verify_plaintext_type(element, array_type.element_type, program, db, finalize_state, external_programs)
        array_plaintext = ArrayPlaintext(elements=Vec[Plaintext, u32](inputs))
        store_plaintext_to_register(array_plaintext, destination, registers)
    else:
        raise NotImplementedError

async def commit_op(operands: tuple[Operand, Operand], destination: Register, destination_type: LiteralType, registers: Registers, finalize_state: FinalizeState, commit_type: int, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if type(op2) is not LiteralPlaintext:
        raise TypeError("operand must be literal")
    if op2.literal.type != Literal.Type.Scalar:
        raise TypeError("invalid operand types")
    value_type = destination_type.primitive_type
    value = value_type.load(BytesIO(aleo_explorer_rust.commit_ops(PlaintextValue(plaintext=op1).dump(), op2.literal.primitive, commit_ops[commit_type], destination_type)))

    res = LiteralPlaintext(
        literal=Literal(
            type_=Literal.Type(destination_type.value),
            primitive=value,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def deserialize_op(operand: Operand, destination: Register, destination_type: PlaintextType, registers: Registers, finalize_state: FinalizeState, variant: int, db: Database, program: Program):
    op = await load_plaintext_from_operand(operand, registers, finalize_state, db, program)

    imported_programs: list[bytes] = []
    for imp in program.imports:
        program_id = str(imp.program_id)
        edition = await db.get_program_latest_edition(program_id)
        if edition is None:
            raise RuntimeError(f"imported program '{program_id}' not found")
        imp_program = await get_program(db, program_id, edition)
        if imp_program is None:
            raise RuntimeError(f"imported program '{program_id}' not found")
        imported_programs.append(imp_program.dump())

    res = Plaintext.load(BytesIO(aleo_explorer_rust.deserialize_ops(variant, PlaintextValue(plaintext=op).dump(), destination_type.dump(), program.dump(), imported_programs)))

    store_plaintext_to_register(res, destination, registers)

async def div(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Div):
        raise TypeError("operands must be divs")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive // op2.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def div_wrapped(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, DivWrapped):
        raise TypeError("operands must be dividable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive.div_wrapped(op2.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def double(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    if type(op) is not LiteralPlaintext:
        raise TypeError("operand must be literal")
    if not _is_type(op.literal.primitive, Double):
        raise TypeError("operand must be doubleable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op.literal.type,
            primitive=op.literal.primitive.double(),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def ecdsa_verify_ops(operands: tuple[Operand, Operand, Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, variant: int, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    op3 = await load_plaintext_from_operand(operands[2], registers, finalize_state, db, program)
    try:
        hash_result = aleo_explorer_rust.ecdsa_verify_ops(
            variant,
            PlaintextValue(plaintext=op1).dump(),
            PlaintextValue(plaintext=op2).dump(),
            PlaintextValue(plaintext=op3).dump(),
            Network.network_id,
            finalize_state.block_height,
        )
    except ValueError as e:
        raise RustExecuteError(e)
    res = LiteralPlaintext(
        literal=Literal(
            type_=Literal.Type.Boolean,
            primitive=bool_(hash_result),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def signature_verify_ops(instruction: SignatureVerifyInstruction[Any], registers: Registers,
                               finalize_state: FinalizeState, db: Database, program: Program):
    operand_bytes: list[bytes] = []
    for operand in instruction.operands:
        op = await load_plaintext_from_operand(operand, registers, finalize_state, db, program)
        operand_bytes.append(PlaintextValue(plaintext=op).dump())
    try:
        result = aleo_explorer_rust.signature_verify_ops(int(instruction.variant), operand_bytes)
    except ValueError as e:
        raise RustExecuteError(e) from e
    res = LiteralPlaintext(literal=Literal(type_=Literal.Type.Boolean, primitive=bool_(result)))
    store_plaintext_to_register(res, instruction.destination, registers)

async def snark_verify_ops(operands: Vec[Operand, FixedSize[4]], destination: Register, registers: Registers, finalize_state: FinalizeState, variant: int, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    op3 = await load_plaintext_from_operand(operands[2], registers, finalize_state, db, program)
    op4 = await load_plaintext_from_operand(operands[3], registers, finalize_state, db, program)
    try:
        result = aleo_explorer_rust.snark_verify_ops(
            variant,
            PlaintextValue(plaintext=op1).dump(),
            PlaintextValue(plaintext=op2).dump(),
            PlaintextValue(plaintext=op3).dump(),
            PlaintextValue(plaintext=op4).dump(),
            Network.network_id,
            finalize_state.block_height,
        )
    except ValueError as e:
        raise RustExecuteError(e)
    res = LiteralPlaintext(
        literal=Literal(
            type_=Literal.Type.Boolean,
            primitive=bool_(result),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def greater_than(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if type(op1) is not LiteralPlaintext or type(op2) is not LiteralPlaintext:
        raise TypeError("operands must be literals")
    if op1 > op2:
        res = LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Boolean,
                primitive=bool_(True),
            )
        )
    else:
        res = LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Boolean,
                primitive=bool_(),
            )
        )
    store_plaintext_to_register(res, destination, registers)

async def greater_than_or_equal(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if type(op1) is not LiteralPlaintext or type(op2) is not LiteralPlaintext:
        raise TypeError("operands must be literals")
    if op1 >= op2:
        res = LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Boolean,
                primitive=bool_(True),
            )
        )
    else:
        res = LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Boolean,
                primitive=bool_(),
            )
        )
    store_plaintext_to_register(res, destination, registers)

async def hash_op(operands: tuple[Operand, Optional[Operand]], destination: Register, destination_type: PlaintextType, registers: Registers, finalize_state: FinalizeState, hash_type: int, db: Database, program: Program):
    op = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    res = Plaintext.load(BytesIO(aleo_explorer_rust.hash_ops(PlaintextValue(plaintext=op).dump(), hash_ops[hash_type], destination_type.dump())))
    store_plaintext_to_register(res, destination, registers)

async def hash_many_psd2(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    raise NotImplementedError

async def hash_many_psd4(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    raise NotImplementedError

async def hash_many_psd8(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    raise NotImplementedError

async def inv(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    if type(op) is not LiteralPlaintext:
        raise TypeError("operand must be literal")
    if not _is_type(op.literal.primitive, Inv):
        raise TypeError("operand must be invertible")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op.literal.type,
            primitive=op.literal.primitive.inv(),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def is_eq(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    # loosely check the types, we don't really expect to run into bad types here
    if op1.type != op2.type:
        raise TypeError("invalid operand types")
    res = LiteralPlaintext(
        literal=Literal(
            type_=Literal.Type.Boolean,
            primitive=bool_(op1 == op2),
        )
    )
    store_plaintext_to_register(res, destination, registers)


async def is_neq(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    # loosely check the types, we don't really expect to run into bad types here
    if op1.type != op2.type:
        raise TypeError("invalid operand types")
    res = LiteralPlaintext(
        literal=Literal(
            type_=Literal.Type.Boolean,
            primitive=bool_(op1 != op2),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def less_than(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if op1 < op2:
        res = LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Boolean,
                primitive=bool_(True),
            )
        )
    else:
        res = LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Boolean,
                primitive=bool_(False),
            )
        )
    store_plaintext_to_register(res, destination, registers)

async def less_than_or_equal(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if op1 <= op2:
        res = LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Boolean,
                primitive=bool_(True),
            )
        )
    else:
        res = LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Boolean,
                primitive=bool_(False),
            )
        )
    store_plaintext_to_register(res, destination, registers)
async def modulo(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not (_is_type(op1.literal.primitive, Mod) and _is_type(op2.literal.primitive, Mod)):
        raise TypeError("operands must be modulos")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive % op2.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def mul(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Mul):
        raise TypeError("operands must be multiplicative")
    if (op1.literal.type == Literal.Type.Group and op2.literal.type != Literal.Type.Scalar) or (op1.literal.type == Literal.Type.Scalar and op2.literal.type != Literal.Type.Group):
        raise TypeError("invalid operand types")
    # Scalar * Group produces Group
    if op1.literal.type == Literal.Type.Scalar and op2.literal.type == Literal.Type.Group:
        result_type = Literal.Type.Group
    else:
        result_type = op1.literal.type
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=result_type,
            primitive=op1.literal.primitive * op2.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def mul_wrapped(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, MulWrapped):
        raise TypeError("operands must be multiplicative")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive.mul_wrapped(op2.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def nand(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if type(op1) is not LiteralPlaintext or type(op2) is not LiteralPlaintext:
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Nand):
        raise TypeError("operands must be nandable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=Literal.Type.Boolean,
            primitive=op1.literal.primitive.nand(op2.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def neg(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    if type(op) is not LiteralPlaintext:
        raise TypeError("operand must be literal")
    if not _is_type(op.literal.primitive, Neg):
        raise TypeError("operand must be negatable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op.literal.type,
            primitive=-op.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def nor(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if type(op1) is not LiteralPlaintext or type(op2) is not LiteralPlaintext:
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Nor):
        raise TypeError("operands must be norable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive.nor(op2.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def not_(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    if type(op) is not LiteralPlaintext:
        raise TypeError("operand must be literal")
    if not _is_type(op.literal.primitive, Not):
        raise TypeError("operand must be invertable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op.literal.type,
            primitive=~op.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def or_(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Or):
        raise TypeError("operands must be bitwise or")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive | op2.literal.primitive
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def pow_(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Pow):
        raise TypeError("operands must be exponentiable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive ** op2.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def pow_wrapped(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, PowWrapped):
        raise TypeError("operands must be exponentiable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive.pow_wrapped(op2.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def rem(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Rem):
        raise TypeError("operands must be remainder")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive % op2.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def rem_wrapped(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, RemWrapped):
        raise TypeError("operands must be remainder")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive.rem_wrapped(op2.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def serialize_op(operand: Operand, destination: Register, destination_type: ArrayType, registers: Registers, finalize_state: FinalizeState, variant: int, db: Database, program: Program):
    op = await load_plaintext_from_operand(operand, registers, finalize_state, db, program)

    res = Value.load(BytesIO(aleo_explorer_rust.serialize_ops(variant, PlaintextValue(plaintext=op).dump(), destination_type.dump())))
    if type(res) is not PlaintextValue:
        raise TypeError("result should be plaintext value")

    store_plaintext_to_register(res.plaintext, destination, registers)

async def shl(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Shl):
        raise TypeError("operands must be shift left")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive << op2.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def shl_wrapped(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, ShlWrapped):
        raise TypeError("operands must be shift left")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive.shl_wrapped(op2.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def shr(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Shr):
        raise TypeError("operands must be shift right")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive >> op2.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def shr_wrapped(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, ShrWrapped):
        raise TypeError("operands must be shift right")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive.shr_wrapped(op2.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)


async def sign_verify(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    signature = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    address = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    message = await load_plaintext_from_operand(operands[2], registers, finalize_state, db, program)

    if type(signature) is not LiteralPlaintext:
        raise TypeError("signature must be a literal")
    if type(address) is not LiteralPlaintext:
        raise TypeError("address must be a literal")

    if signature.literal.type != Literal.Type.Signature:
        raise TypeError("signature must be signature")
    if address.literal.type != Literal.Type.Address:
        raise TypeError("address must be address")
    res = LiteralPlaintext(
        literal=Literal(
            type_=Literal.Type.Boolean,
            primitive=bool_(aleo_explorer_rust.sign_verify(
                signature=signature.literal.primitive.dump(),
                address=address.literal.primitive.dump(),
                message=PlaintextValue(plaintext=message).dump(),
            ))
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def square(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    if type(op) is not LiteralPlaintext:
        raise TypeError("operand must be literal")
    if not _is_type(op.literal.primitive, Square):
        raise TypeError("operand must be squareable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op.literal.type,
            primitive=op.literal.primitive.square(),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def square_root(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    if type(op) is not LiteralPlaintext:
        raise TypeError("operand must be literal")
    if not _is_type(op.literal.primitive, Sqrt):
        raise TypeError("operand must be square rootable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op.literal.type,
            primitive=op.literal.primitive.sqrt(),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def sub(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Sub):
        raise TypeError("operands must be subtractable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive - op2.literal.primitive
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def sub_wrapped(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if not (type(op1) is LiteralPlaintext and type(op2) is LiteralPlaintext):
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, SubWrapped):
        raise TypeError("operands must be subtractable")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive.sub_wrapped(op2.literal.primitive),
        )
    )
    store_plaintext_to_register(res, destination, registers)

async def ternary(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    op3 = await load_plaintext_from_operand(operands[2], registers, finalize_state, db, program)
    if type(op1) is not LiteralPlaintext:
        raise TypeError("condition must be a literal")
    if op1.literal.type != Literal.Type.Boolean:
        raise TypeError("condition must be a boolean")
    if op1.literal.primitive:
        store_plaintext_to_register(op2, destination, registers)
    else:
        store_plaintext_to_register(op3, destination, registers)

async def xor(operands: list[Operand], destination: Register, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program):
    op1 = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    op2 = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    if type(op1) is not LiteralPlaintext or type(op2) is not LiteralPlaintext:
        raise TypeError("operands must be literals")
    if not _is_type(op1.literal.primitive, Xor):
        raise TypeError("operands must be bitwise xor")
    # noinspection PyTypeChecker
    res = LiteralPlaintext(
        literal=Literal(
            type_=op1.literal.type,
            primitive=op1.literal.primitive ^ op2.literal.primitive,
        )
    )
    store_plaintext_to_register(res, destination, registers)



literal_ops = {
    IT.Abs: abs_,
    IT.AbsWrapped: abs_wrapped,
    IT.Add: add,
    IT.AddWrapped: add_wrapped,
    IT.And: and_,
    IT.Div: div,
    IT.DivWrapped: div_wrapped,
    IT.Double: double,
    IT.GreaterThan: greater_than,
    IT.GreaterThanOrEqual: greater_than_or_equal,
    IT.Inv: inv,
    IT.IsEq: is_eq,
    IT.IsNeq: is_neq,
    IT.LessThan: less_than,
    IT.LessThanOrEqual: less_than_or_equal,
    IT.Modulo: modulo,
    IT.Mul: mul,
    IT.MulWrapped: mul_wrapped,
    IT.Nand: nand,
    IT.Neg: neg,
    IT.Nor: nor,
    IT.Not: not_,
    IT.Or: or_,
    IT.Pow: pow_,
    IT.PowWrapped: pow_wrapped,
    IT.Rem: rem,
    IT.RemWrapped: rem_wrapped,
    IT.Shl: shl,
    IT.ShlWrapped: shl_wrapped,
    IT.Shr: shr,
    IT.ShrWrapped: shr_wrapped,
    IT.SignVerify: sign_verify,
    IT.Square: square,
    IT.SquareRoot: square_root,
    IT.Sub: sub,
    IT.SubWrapped: sub_wrapped,
    IT.Ternary: ternary,
    IT.Xor: xor,
}

hash_ops: dict[int, str] = {
    HT.HashBHP256: "bhp256",
    HT.HashBHP512: "bhp512",
    HT.HashBHP768: "bhp768",
    HT.HashBHP1024: "bhp1024",
    HT.HashKeccak256: "keccak256",
    HT.HashKeccak384: "keccak384",
    HT.HashKeccak512: "keccak512",
    HT.HashPED64: "ped64",
    HT.HashPED128: "ped128",
    HT.HashPSD2: "psd2",
    HT.HashPSD4: "psd4",
    HT.HashPSD8: "psd8",
    HT.HashSha3_256: "sha3_256",
    HT.HashSha3_384: "sha3_384",
    HT.HashSha3_512: "sha3_512",
    HT.HashBHP256Raw: "bhp256_raw",
    HT.HashBHP512Raw: "bhp512_raw",
    HT.HashBHP768Raw: "bhp768_raw",
    HT.HashBHP1024Raw: "bhp1024_raw",
    HT.HashKeccak256Raw: "keccak256_raw",
    HT.HashKeccak384Raw: "keccak384_raw",
    HT.HashKeccak512Raw: "keccak512_raw",
    HT.HashPED64Raw: "ped64_raw",
    HT.HashPED128Raw: "ped128_raw",
    HT.HashPSD2Raw: "psd2_raw",
    HT.HashPSD4Raw: "psd4_raw",
    HT.HashPSD8Raw: "psd8_raw",
    HT.HashSha3_256Raw: "sha3_256_raw",
    HT.HashSha3_384Raw: "sha3_384_raw",
    HT.HashSha3_512Raw: "sha3_512_raw",
    HT.HashKeccak256Native: "keccak256_native",
    HT.HashKeccak256NativeRaw: "keccak256_native_raw",
    HT.HashKeccak384Native: "keccak384_native",
    HT.HashKeccak384NativeRaw: "keccak384_native_raw",
    HT.HashKeccak512Native: "keccak512_native",
    HT.HashKeccak512NativeRaw: "keccak512_native_raw",
    HT.HashSha3_256Native: "sha3_256_native",
    HT.HashSha3_256NativeRaw: "sha3_256_native_raw",
    HT.HashSha3_384Native: "sha3_384_native",
    HT.HashSha3_384NativeRaw: "sha3_384_native_raw",
    HT.HashSha3_512Native: "sha3_512_native",
    HT.HashSha3_512NativeRaw: "sha3_512_native_raw",
}

commit_ops: dict[int, str] = {
    CmT.CommitBHP256: "bhp256",
    CmT.CommitBHP512: "bhp512",
    CmT.CommitBHP768: "bhp768",
    CmT.CommitBHP1024: "bhp1024",
    CmT.CommitPED64: "ped64",
    CmT.CommitPED128: "ped128",
    CmT.CommitBHP256Raw: "bhp256_raw",
    CmT.CommitBHP512Raw: "bhp512_raw",
    CmT.CommitBHP768Raw: "bhp768_raw",
    CmT.CommitBHP1024Raw: "bhp1024_raw",
    CmT.CommitPED64Raw: "ped64_raw",
    CmT.CommitPED128Raw: "ped128_raw",
}