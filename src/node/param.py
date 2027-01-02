from __future__ import annotations

import os
from io import BytesIO
from typing import ClassVar

import aleo_explorer_rust

from aleo_types import Block, Field, Program, u16, u32


def load_program(filename: str) -> Program:
    path = os.path.join(os.path.dirname(__file__), filename)
    return Program.load(BytesIO(aleo_explorer_rust.parse_program(open(path).read())))


class NetworkBase:
    edition: ClassVar[u16]
    network_id: ClassVar[u16]
    version: ClassVar[u32]

    genesis_block: ClassVar[Block]
    dev_genesis_block: ClassVar[Block]

    # (program, edition, activation_height); None means unscheduled on this network
    builtin_programs: ClassVar[list[tuple[Program, int, int | None]]]

    block_locator_num_recents: ClassVar[int] = 100
    block_locator_recent_interval: ClassVar[int] = 1
    block_locator_checkpoint_interval: ClassVar[int] = 10000

    deployment_fee_multiplier: ClassVar[int] = 1000
    synthesis_fee_multiplier: ClassVar[int] = 25

    ans_registry: ClassVar[str]
    restrictions_id: ClassVar[Field]

    consensus_v2_height: ClassVar[int]
    consensus_v3_height: ClassVar[int]
    consensus_v4_height: ClassVar[int]
    consensus_v8_height: ClassVar[int]
    consensus_v9_height: ClassVar[int]
    consensus_v12_height: ClassVar[int]
    consensus_v13_height: ClassVar[int]
    consensus_v24_height: ClassVar[int | None]
    consensus_v25_height: ClassVar[int | None]

    @classmethod
    def is_builtin_program(cls, program_id: str) -> bool:
        return any(str(program.id) == program_id for program, _, _ in cls.builtin_programs)

    @classmethod
    def get_builtin_program_at(cls, program_id: str, height: int) -> tuple[Program, int] | None:
        matched: tuple[Program, int, int] | None = None
        for program, edition, activation in cls.builtin_programs:
            if str(program.id) != program_id or activation is None or height < activation:
                continue
            if matched is None or activation >= matched[2]:
                matched = (program, edition, activation)
        return None if matched is None else (matched[0], matched[1])

    @classmethod
    def get_builtin_edition_bounds(cls, program_id: str, edition: int) -> tuple[tuple[int, int], tuple[int, int] | None] | None:
        entries = sorted(
            (
                (ed, activation)
                for program, ed, activation in cls.builtin_programs
                if str(program.id) == program_id and activation is not None
            ),
            key=lambda item: item[0],
        )
        for index, (ed, activation) in enumerate(entries):
            if ed == edition:
                upper = None if index + 1 >= len(entries) else (entries[index + 1][1], -1)
                return (activation, -1), upper
        return None

    @classmethod
    def get_builtin_programs_activated_at(cls, height: int) -> list[tuple[Program, int]]:
        return [
            (program, edition)
            for program, edition, activation in cls.builtin_programs
            if activation == height
        ]

    @classmethod
    def get_builtin_programs_introduced_between(cls, low_exclusive: int, high_inclusive: int) -> list[Program]:
        earliest: dict[str, tuple[Program, int]] = {}
        for program, _, activation in cls.builtin_programs:
            if activation is None:
                continue
            pid = str(program.id)
            if pid not in earliest or activation < earliest[pid][1]:
                earliest[pid] = (program, activation)
        return [
            program
            for program, activation in earliest.values()
            if low_exclusive < activation <= high_inclusive
        ]

    @classmethod
    def builtin_mapping_exists_at(cls, program_id: str, mapping_name: str, height: int) -> bool:
        entry = cls.get_builtin_program_at(program_id, height)
        if entry is None:
            return False
        return any(str(name) == mapping_name for name in entry[0].mappings)
