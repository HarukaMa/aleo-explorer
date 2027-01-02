import os
from io import BytesIO

from aleo_types import Block, Field, u16, u32
from ..param import NetworkBase, load_program


class Testnet(NetworkBase):
    edition = u16()
    network_id = u16(1)
    version = u32(36)

    genesis_block = Block.load(BytesIO(open(os.path.join(os.path.dirname(__file__), "block.genesis"), "rb").read()))
    dev_genesis_block = Block.load(BytesIO(open(os.path.join(os.path.dirname(__file__), "dev.genesis"), "rb").read()))

    ans_registry = "aleo_name_service_registry_v2.aleo"

    restrictions_id = Field(7562506206353711030068167991213732850758501012603348777370400520506564970105)

    consensus_v2_height = 2_950_000
    consensus_v3_height = 4_800_000
    consensus_v4_height = 6_625_000
    consensus_v8_height = 9_173_000
    consensus_v9_height = 9_800_000
    consensus_v12_height = 12_669_000
    consensus_v13_height = 14_906_000
    consensus_v24_height = 22_366_000
    consensus_v25_height = 23_441_000

    builtin_programs = [
        (load_program("credits.aleo"), 0, 0),
        (load_program("credits_v1.aleo"), 1, consensus_v8_height),
        (load_program("aleo_protocol_controls.aleo"), 0, consensus_v24_height),
    ]