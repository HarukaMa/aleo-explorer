from hashlib import sha3_256
from io import BytesIO

from aleo_types import *
from db import Database
from node import Network
from .environment import Registers

# These exports are missing from the extension's type stubs.
_aleo_g_powers: Callable[[], tuple[bytes, ...]] = vars(aleo_explorer_rust)["aleo_g_powers"]
_component_to_string: Callable[[bytes, str], str] = vars(aleo_explorer_rust)["component_to_string"]
_g_powers_cache: list[Group] | None = None

def _get_g_powers() -> list[Group]:
    global _g_powers_cache
    if _g_powers_cache is None:
        _g_powers_cache = [Group.load(BytesIO(b)) for b in _aleo_g_powers()]
    return _g_powers_cache


class FinalizeState:
    def __init__(self, block: Block):
        self.block_height = block.height
        if block.height > Network.consensus_v12_height:
            self.block_timestamp = block.header.metadata.timestamp
        else:
            self.block_timestamp = None
        self.random_seed = aleo_explorer_rust.finalize_random_seed(
            block.round,
            block.height,
            block.cumulative_weight,
            block.cumulative_proof_target,
            block.previous_hash.dump(),
            self.block_timestamp
        )
        if len(self.random_seed) != 32:
            raise RuntimeError("invalid random seed length")

async def load_plaintext_from_operand(operand: Operand, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program) -> Plaintext:
    if type(operand) is LiteralOperand:
        return LiteralPlaintext(literal=operand.literal)
    elif type(operand) is RegisterOperand:
        register = operand.register
        if type(register) is LocatorRegister:
            value = registers[int(register.locator)]
            if type(value) is not PlaintextValue:
                raise TypeError("register is not plaintext")
            return value.plaintext
        elif type(register) is AccessRegister:
            value = registers[int(register.locator)]
            if type(value) is PlaintextValue:
                plaintext = value.plaintext
                for access in register.accesses:
                    if type(access) is MemberAccess:
                        if type(plaintext) is not StructPlaintext:
                            raise TypeError("register is not struct")
                        plaintext = plaintext.get_member(access.identifier)
                    elif type(access) is IndexAccess:
                        if type(plaintext) is not ArrayPlaintext:
                            raise TypeError("register is not array")
                        plaintext = plaintext[access.index]
                return plaintext
            elif type(value) is FutureValue:
                next_value: Plaintext | Future = value.future
                for access in register.accesses:
                    if type(access) is MemberAccess:
                        if type(next_value) is not StructPlaintext:
                            raise TypeError("register is not struct")
                        next_value = next_value.get_member(access.identifier)
                    elif type(access) is IndexAccess:
                        if type(next_value) is Future:
                            argument = next_value.arguments[access.index]
                            if type(argument) is FutureArgument:
                                next_value = argument.future
                            elif type(argument) is PlaintextArgument:
                                next_value = argument.plaintext
                        if type(next_value) is ArrayPlaintext:
                            next_value = next_value[access.index]
                if not isinstance(next_value, Plaintext):
                    raise TypeError("register is not plaintext")
                return next_value
            else:
                raise NotImplementedError
        else:
            raise NotImplementedError
    elif type(operand) is BlockHeightOperand:
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.U32,
                primitive=finalize_state.block_height
            )
        )
    elif type(operand) is ProgramIDOperand:
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Address,
                primitive=Address.loads(aleo_explorer_rust.program_id_to_address(str(operand.program_id)))
            )
        )
    elif type(operand) is NetworkIDOperand:
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.U16,
                primitive=Network.network_id
            )
        )
    elif type(operand) is ChecksumOperand:
        if operand.program_id.value is not None:
            program_id = str(operand.program_id.value)
            latest_edition = await db.get_program_latest_edition(program_id)
            if latest_edition is None:
                raise RuntimeError("program not found")
            program_bytes = await db.get_program(program_id, latest_edition)
            if program_bytes is None:
                raise RuntimeError("program not found")
        else:
            program_bytes = program.dump()
        program_string = aleo_explorer_rust.program_to_string(program_bytes)
        checksum = sha3_256(program_string.encode("utf-8")).digest()
        return ArrayPlaintext(
            elements=Vec[Plaintext, u32]([
                LiteralPlaintext(
                    literal=Literal(
                        type_=Literal.Type.U8,
                        primitive=u8(checksum[i])
                    )
                ) for i in range(32)
            ])
        )
    elif type(operand) is ComponentChecksumOperand:
        if operand.program_id.value is not None:
            program_id = str(operand.program_id.value)
            latest_edition = await db.get_program_latest_edition(program_id)
            if latest_edition is None:
                raise RuntimeError("program not found")
            program_bytes = await db.get_program(program_id, latest_edition)
            if program_bytes is None:
                raise RuntimeError("program not found")
        else:
            program_bytes = program.dump()
        component_string = _component_to_string(program_bytes, str(operand.name))
        checksum = sha3_256(component_string.encode("utf-8")).digest()
        return ArrayPlaintext(
            elements=Vec[Plaintext, u32]([
                LiteralPlaintext(
                    literal=Literal(
                        type_=Literal.Type.U8,
                        primitive=u8(checksum[i])
                    )
                ) for i in range(32)
            ])
        )
    elif type(operand) is EditionOperand:
        if operand.program_id.value is not None:
            program_id = str(operand.program_id.value)
            current_edition = await db.get_program_latest_edition(program_id)
            if current_edition is None:
                raise RuntimeError("program not found")
        else:
            program_id = str(program.id)
            latest_edition = await db.get_program_latest_edition(program_id)
            if latest_edition is None:
                current_edition = 0
            else:
                current_edition = latest_edition + 1
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.U16,
                primitive=u16(current_edition)
            )
        )
    elif type(operand) is ProgramOwnerOperand:
        if operand.program_id.value is not None:
            program_id = str(operand.program_id.value)
            latest_edition = await db.get_program_latest_edition(program_id)
            if latest_edition is None:
                raise RuntimeError("program not found")
            program_owner = await db.get_program_owner(program_id, latest_edition)
            if program_owner is None:
                raise AssertionError("program owner is not available")
        else:
            program_owner = registers.owner
            if program_owner is None:
                # from normal finalize
                latest_edition = await db.get_program_latest_edition(str(program.id))
                if latest_edition is None:
                    raise RuntimeError("program not found")
                program_owner = await db.get_program_owner(str(program.id), latest_edition)
                if program_owner is None:
                    raise AssertionError("program owner is not available")
            else:
                program_owner = str(program_owner)
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Address,
                primitive=Address.loads(program_owner)
            )
        )
    elif type(operand) is BlockTimestampOperand:
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.I64,
                primitive=cast(i64, finalize_state.block_timestamp)
            )
        )
    elif type(operand) is AleoGeneratorOperand:
        g_powers = _get_g_powers()
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Group,
                primitive=g_powers[0]
            )
        )
    elif type(operand) is AleoGeneratorPowersOperand:
        g_powers = _get_g_powers()
        if operand.index.value is not None:
            return LiteralPlaintext(
                literal=Literal(
                    type_=Literal.Type.Group,
                    primitive=g_powers[int(operand.index.value)]
                )
            )
        else:
            return ArrayPlaintext(
                elements=Vec[Plaintext, u32]([
                    LiteralPlaintext(
                        literal=Literal(
                            type_=Literal.Type.Group,
                            primitive=g
                        )
                    ) for g in g_powers
                ])
            )
    else:
        raise NotImplementedError

def identifier_from_field(field: Field) -> Identifier:
    """Decode a field element to an Identifier (reverse of Identifier::to_field)."""
    field_bytes = field.dump()
    # Field LE bytes encode the ASCII identifier, terminated by zero bytes
    name_bytes = field_bytes.rstrip(b"\x00")
    if len(name_bytes) == 0:
        raise ValueError("empty identifier")
    return Identifier(value=name_bytes.decode("ascii"))


async def resolve_dynamic_program_mapping(
    operands: list[Operand], registers: Registers, finalize_state: FinalizeState, db: Database, program: Program
) -> tuple[ProgramID, Identifier]:
    """Resolve program_name, program_network, mapping_name operands to (ProgramID, mapping Identifier)."""
    program_name_plaintext = await load_plaintext_from_operand(operands[0], registers, finalize_state, db, program)
    program_network_plaintext = await load_plaintext_from_operand(operands[1], registers, finalize_state, db, program)
    mapping_name_plaintext = await load_plaintext_from_operand(operands[2], registers, finalize_state, db, program)

    if type(program_name_plaintext) is not LiteralPlaintext or type(program_network_plaintext) is not LiteralPlaintext or type(mapping_name_plaintext) is not LiteralPlaintext:
        raise TypeError("dynamic operands must be literals")

    program_name = identifier_from_field(cast(Field, program_name_plaintext.literal.primitive))
    program_network = identifier_from_field(cast(Field, program_network_plaintext.literal.primitive))
    mapping_name = identifier_from_field(cast(Field, mapping_name_plaintext.literal.primitive))

    program_id = ProgramID(name=program_name, network=program_network)
    return program_id, mapping_name


def load_future_from_operand(operand: Operand, registers: Registers, finalize_state: FinalizeState) -> Future:
    if type(operand) is not RegisterOperand:
        raise ValueError("operand is not register")
    register = operand.register
    return load_future_from_register(register, registers, finalize_state)

def load_future_from_register(register: Register, registers: Registers, finalize_state: FinalizeState) -> Future:
    if type(register) is not LocatorRegister:
        raise ValueError("register is not locator")
    value = registers[int(register.locator)]
    if type(value) is not FutureValue:
        raise TypeError("register is not future")
    return value.future

def store_plaintext_to_register(plaintext: Plaintext, register: Register, registers: Registers):
    if type(register) is LocatorRegister:
        registers[int(register.locator)] = PlaintextValue(plaintext=plaintext)
    # elif isinstance(register, AccessRegister):
    #     struct_ = registers[int(register.locator)]
    #     if not isinstance(struct_, StructPlaintext):
    #         raise TypeError("register is not struct")
    #     for i, identifier in enumerate(register.identifiers):
    #         if i == len(register.identifiers) - 1:
    #             struct_.set_member(identifier, plaintext)
    #         else:
    #             struct_ = struct_.get_member(identifier)
    #             if not isinstance(struct_, StructPlaintext):
    #                 raise TypeError("register is not struct")
    else:
        raise NotImplementedError