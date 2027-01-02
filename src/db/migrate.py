from __future__ import annotations

from typing import Awaitable, LiteralString

import psycopg
import psycopg.sql
from psycopg.rows import DictRow

from aleo_types import *
from explorer.types import Message as ExplorerMessage
from .base import DatabaseBase


class DatabaseMigrate(DatabaseBase):

    # migration methods
    async def migrate(self):
        migrations: list[tuple[int, Callable[[psycopg.AsyncConnection[DictRow]], Awaitable[None]]]] = [
            (1, self.migration_1_remove_value_id_column),
            (2, self.migration_2_remove_serial_id_column),
            (3, self.migration_3_remove_serial_id_column_bonded_value),
            (4, self.migration_4_recalculate_function_call_count),
            (5, self.migration_5_add_output_record_sender_ciphertext),
            (6, self.migration_6_add_program_edition),
            (7, self.migration_7_add_program_checksum),
            (8, self.migration_8_recalculate_function_call_count),
            (9, self.migration_9_deploy_function_select_program_id),
            (10, self.migration_10_add_dynamic_future_argument_type),
            (11, self.migration_11_add_dynamic_transition_types),
            (12, self.migration_12_add_solution_puzzle_solution_id_index),
            (13, self.migration_13_add_chm_address_committee_id_index),
            (14, self.migration_14_recalculate_function_call_count_by_edition),
            (15, self.migration_15_drop_unused_indexes),
            (16, self.migration_16_add_address_history_address_id_indexes),
            (17, self.migration_17_consolidate_indexes),
            (18, self.migration_18_add_block_fetch_indexes),
            (19, self.migration_19_transition_program_id_id_index),
            (20, self.migration_20_add_unconfirmed_transaction_index),
            (21, self.migration_21_v25_schema),
        ]

        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    for migrated_id, method in migrations:
                        await cur.execute("SELECT COUNT(*) FROM _migration WHERE migrated_id = %s", (migrated_id,))
                        res = await cur.fetchone()
                        if res is None or res['count'] == 0:
                            print(f"DB migrating {migrated_id}")
                            async with conn.transaction():
                                await method(conn)
                                await cur.execute("INSERT INTO _migration (migrated_id) VALUES (%s)", (migrated_id,))
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    @staticmethod
    async def migration_1_remove_value_id_column(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute("ALTER TABLE mapping_value DROP COLUMN value_id")

    @staticmethod
    async def migration_2_remove_serial_id_column(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute("alter table address_stake_reward drop constraint address_stake_reward_pk")
        await conn.execute("alter table address_stake_reward drop constraint address_stake_reward_pk_2")
        await conn.execute("alter table address_stake_reward drop column id")
        await conn.execute("alter table address_stake_reward add primary key (address)")

    @staticmethod
    async def migration_3_remove_serial_id_column_bonded_value(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute("alter table mapping_bonded_value drop constraint mapping_bonded_value_pk")
        await conn.execute("drop index mapping_bonded_value_key_id_uindex")
        await conn.execute("alter table mapping_bonded_value drop column id")
        await conn.execute("alter table mapping_bonded_value add primary key (key_id)")

    @staticmethod
    async def migration_4_recalculate_function_call_count(conn: psycopg.AsyncConnection[DictRow]):
        async with conn.cursor() as cur:
            await cur.execute("""
    SELECT
        COUNT(*),
        ts.program_id,
        function_name,
        p.id as program_db_id
    FROM
        transition ts
        JOIN transaction_execute txe ON ts.transaction_execute_id = txe.id
        JOIN transaction tx ON txe.transaction_id = tx.id
        JOIN program p ON ts.program_id = p.program_id
    WHERE
        tx.confirmed_transaction_id IS NOT NULL
    GROUP BY
        ts.program_id,
        p.id,
        ts.function_name
        """)
            result = await cur.fetchall()
            await cur.executemany(
                "UPDATE program_function SET called = %s WHERE program_id = %s AND name = %s",
                [(row["count"], row["program_db_id"], row["function_name"]) for row in result],
            )

    @staticmethod
    async def migration_5_add_output_record_sender_ciphertext(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute(cast(LiteralString, open("db/migrate_5.sql").read()))

    @staticmethod
    async def migration_6_add_program_edition(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute("alter table program add edition integer default 0 not null")
        await conn.execute("alter table program drop constraint program_pk2")
        await conn.execute("alter table program add constraint program_pk2 unique (program_id, edition)")

    @staticmethod
    async def migration_7_add_program_checksum(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute("alter table program add checksum bytea")

    @staticmethod
    async def migration_8_recalculate_function_call_count(conn: psycopg.AsyncConnection[DictRow]):
        async with conn.cursor() as cur:
            await cur.execute("UPDATE program_function SET called = 0")

            # Count from transaction_execute transitions
            await cur.execute("""
                SELECT COUNT(*) as count, p.id as program_db_id, ts.function_name
                FROM transition ts
                JOIN transaction_execute txe ON ts.transaction_execute_id = txe.id
                JOIN transaction tx ON txe.transaction_id = tx.id
                JOIN program p ON ts.program_id = p.program_id
                WHERE tx.confirmed_transaction_id IS NOT NULL
                GROUP BY p.id, ts.function_name
            """)
            result = await cur.fetchall()
            await cur.executemany(
                "UPDATE program_function SET called = called + %s WHERE program_id = %s AND name = %s",
                [(row["count"], row["program_db_id"], row["function_name"]) for row in result],
            )

            # Count from fee transitions
            await cur.execute("""
                SELECT COUNT(*) as count, p.id as program_db_id, ts.function_name
                FROM transition ts
                JOIN fee f ON ts.fee_id = f.id
                JOIN transaction tx ON f.transaction_id = tx.id
                JOIN program p ON ts.program_id = p.program_id
                WHERE tx.confirmed_transaction_id IS NOT NULL
                GROUP BY p.id, ts.function_name
            """)
            result = await cur.fetchall()
            await cur.executemany(
                "UPDATE program_function SET called = called + %s WHERE program_id = %s AND name = %s",
                [(row["count"], row["program_db_id"], row["function_name"]) for row in result],
            )

    @staticmethod
    async def migration_9_deploy_function_select_program_id(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute(cast(LiteralString, open("db/migrate_9.sql").read()))

    @staticmethod
    async def migration_10_add_dynamic_future_argument_type(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute("ALTER TYPE argument_type ADD VALUE 'DynamicFuture'")
        await conn.execute("ALTER TABLE future_argument RENAME COLUMN plaintext TO data")

    @staticmethod
    async def migration_11_add_dynamic_transition_types(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute(cast(LiteralString, open("db/migrate_11.sql").read()))

    @staticmethod
    async def migration_12_add_solution_puzzle_solution_id_index(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute(
            "ALTER INDEX IF EXISTS solution_puzzle_solution_id_index "
            "RENAME TO solution_solution_id_index"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS solution_puzzle_solution_id_index "
            "ON solution (puzzle_solution_id)"
        )

    @staticmethod
    async def migration_13_add_chm_address_committee_id_index(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS committee_history_member_address_committee_id_index "
            "ON committee_history_member (address, committee_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS block_validator_validator_block_id_index "
            "ON block_validator (validator, block_id)"
        )

    @staticmethod
    async def migration_14_recalculate_function_call_count_by_edition(conn: psycopg.AsyncConnection[DictRow]):
        from node import Network

        await conn.execute("""
            WITH starts AS (
                SELECT p.id, p.program_id, p.edition,
                       CASE WHEN p.program_id = 'credits.aleo'
                            THEN CASE WHEN p.edition = 0 THEN 0 ELSE %s END
                            ELSE b.height END AS height,
                       CASE WHEN p.program_id = 'credits.aleo' THEN -1 ELSE ct.index END AS tx_index
                FROM program p
                LEFT JOIN transaction_deploy td ON td.id = p.transaction_deploy_id
                LEFT JOIN transaction t ON t.id = td.transaction_id
                LEFT JOIN confirmed_transaction ct ON ct.id = t.confirmed_transaction_id
                LEFT JOIN block b ON b.id = ct.block_id
                WHERE p.program_id = 'credits.aleo' OR ct.id IS NOT NULL
            ), bounds AS (
                SELECT *,
                       LEAD(height) OVER editions AS end_height,
                       LEAD(tx_index) OVER editions AS end_index
                FROM starts
                WINDOW editions AS (PARTITION BY program_id ORDER BY edition)
            ), counts AS (
                SELECT p.id AS program_id, ts.function_name, COUNT(*) AS called
                FROM transition ts
                LEFT JOIN transaction_execute te ON te.id = ts.transaction_execute_id
                LEFT JOIN fee f ON f.id = ts.fee_id
                JOIN transaction t ON t.id = COALESCE(te.transaction_id, f.transaction_id)
                JOIN confirmed_transaction ct ON ct.id = t.confirmed_transaction_id
                JOIN block b ON b.id = ct.block_id
                JOIN bounds p ON p.program_id = ts.program_id
                    AND (b.height, ct.index) > (p.height, p.tx_index)
                    AND (p.end_height IS NULL OR (b.height, ct.index) < (p.end_height, p.end_index))
                GROUP BY p.id, ts.function_name
            )
            UPDATE program_function pf SET called = COALESCE(c.called, 0)
            FROM program_function target
            LEFT JOIN counts c ON c.program_id = target.program_id AND c.function_name = target.name
            WHERE pf.id = target.id
        """, (Network.consensus_v8_height,))

    @staticmethod
    async def migration_15_drop_unused_indexes(conn: psycopg.AsyncConnection[DictRow]):
        # content GINs: every snapshot holds nearly every key, so containment never narrows
        await conn.execute("DROP INDEX IF EXISTS mapping_delegated_history_content_index")
        await conn.execute("DROP INDEX IF EXISTS mapping_committee_history_content_index")
        # blocks HOT updates on the per-block reward upsert
        await conn.execute("DROP INDEX IF EXISTS address_stake_reward_stake_reward_index")

    @staticmethod
    async def migration_16_add_address_history_address_id_indexes(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS address_fee_history_address_id_index "
            "ON address_fee_history (address, id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS address_transfer_in_history_address_id_index "
            "ON address_transfer_in_history (address, id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS address_transfer_out_history_address_id_index "
            "ON address_transfer_out_history (address, id)"
        )

    @staticmethod
    async def migration_17_consolidate_indexes(conn: psycopg.AsyncConnection[DictRow]):
        # applied concurrently on live databases before this migration was recorded
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS mapping_value_mapping_id_id_index "
            "ON mapping_value USING btree (mapping_id, id)"
        )
        await conn.execute("DROP INDEX IF EXISTS mapping_value_mapping_id_index")
        await conn.execute("DROP INDEX IF EXISTS mapping_value_key_id_index")
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS program_owner_id_index "
            "ON program USING btree (owner text_pattern_ops, id DESC)"
        )
        await conn.execute("DROP INDEX IF EXISTS program_owner_index")
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS block_aborted_transaction_id_transaction_id_index "
            "ON block_aborted_transaction_id USING btree (transaction_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS solution_address_puzzle_solution_id_index "
            "ON solution USING btree (address text_pattern_ops, puzzle_solution_id DESC)"
        )
        await conn.execute("DROP INDEX IF EXISTS solution_address_index")
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS address_puzzle_reward_history_address_id_index "
            "ON address_puzzle_reward_history USING btree (address text_pattern_ops, id)"
        )
        await conn.execute("DROP INDEX IF EXISTS address_puzzle_reward_history_address_index")
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS address_transition_address_transition_id_index "
            "ON address_transition USING btree (address text_pattern_ops, transition_id DESC)"
        )
        await conn.execute("DROP INDEX IF EXISTS address_transition_address_index")
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS mapping_history_mapping_id_key_id_id_index "
            "ON mapping_history USING btree (mapping_id, key_id, id)"
        )
        await conn.execute("DROP INDEX IF EXISTS mapping_history_mapping_id_index")
        await conn.execute("DROP INDEX IF EXISTS mapping_history_key_id_index")

    @staticmethod
    async def migration_18_add_block_fetch_indexes(conn: psycopg.AsyncConnection[DictRow]):
        # applied concurrently on live databases before this migration was recorded
        # re-apply get_confirmed_transactions with ordered transaction index
        await conn.execute(cast(LiteralString, open("db/migrate_9.sql").read()))
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS transition_input_dynamic_record_transition_input_id_index "
            "ON transition_input_dynamic_record (transition_input_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS transition_input_record_with_dynamic_id_transition_input_id_index "
            "ON transition_input_record_with_dynamic_id (transition_input_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS transition_input_external_record_with_dynamic_id_transition_input_id_index "
            "ON transition_input_external_record_with_dynamic_id (transition_input_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS transition_output_dynamic_record_transition_output_id_index "
            "ON transition_output_dynamic_record (transition_output_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS transition_output_record_with_dynamic_id_transition_output_id_index "
            "ON transition_output_record_with_dynamic_id (transition_output_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS transition_output_external_record_with_dynamic_id_transition_output_id_index "
            "ON transition_output_external_record_with_dynamic_id (transition_output_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS confirmed_transaction_block_id_idx "
            "ON confirmed_transaction (block_id, \"index\")"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS solution_puzzle_solution_id_idx "
            "ON solution (puzzle_solution_id, id)"
        )
        await conn.execute("DROP INDEX IF EXISTS confirmed_transaction_block_id_index")
        await conn.execute("DROP INDEX IF EXISTS solution_puzzle_solution_id_index")
        await conn.execute("DROP INDEX IF EXISTS committee_history_member_address_index")

    @staticmethod
    async def migration_19_transition_program_id_id_index(conn: psycopg.AsyncConnection[DictRow]):
        # applied concurrently on live databases before this migration was recorded
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS transition_program_id_id_index "
            "ON transition USING btree (program_id, id)"
        )
        await conn.execute("DROP INDEX IF EXISTS transition_program_id_index")

    @staticmethod
    async def migration_20_add_unconfirmed_transaction_index(conn: psycopg.AsyncConnection[DictRow]):
        # applied concurrently on live databases before this migration was recorded
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS transaction_unconfirmed_first_seen_id_index "
            "ON transaction USING btree (first_seen DESC, id DESC) "
            "WHERE confirmed_transaction_id IS NULL AND aborted = FALSE"
        )

    @staticmethod
    async def migration_21_v25_schema(conn: psycopg.AsyncConnection[DictRow]):
        await conn.execute("ALTER TABLE block ADD COLUMN commitments_root text")
        await conn.execute("ALTER TABLE transaction_execute ADD COLUMN commitments_root text")
        await conn.execute("ALTER TABLE transaction_execute ALTER COLUMN global_state_root DROP NOT NULL")
        await conn.execute("ALTER TABLE fee ADD COLUMN commitments_root text")
        await conn.execute("ALTER TABLE fee ADD COLUMN signature text")
        await conn.execute("ALTER TABLE fee ADD COLUMN tvk text")
        await conn.execute("ALTER TABLE fee ALTER COLUMN global_state_root DROP NOT NULL")
        # NOT VALID skips the full scan: existing rows all have a state root and none of the new columns
        await conn.execute(
            "ALTER TABLE transaction_execute ADD CONSTRAINT transaction_execute_inclusion_root_check "
            "CHECK ((global_state_root IS NULL) <> (commitments_root IS NULL)) NOT VALID"
        )
        await conn.execute(
            "ALTER TABLE fee ADD CONSTRAINT fee_inclusion_root_check "
            "CHECK ((global_state_root IS NULL) <> (commitments_root IS NULL)) NOT VALID"
        )
        await conn.execute(
            "ALTER TABLE fee ADD CONSTRAINT fee_authorization_check "
            "CHECK ((proof IS NOT NULL)::int + (signature IS NOT NULL)::int <= 1 "
            "AND (signature IS NULL) = (tvk IS NULL)) NOT VALID"
        )
        # new enum values stay unusable until this transaction commits, so no DML here
        await conn.execute("ALTER TYPE transaction_type ADD VALUE IF NOT EXISTS 'Builtin'")
        await conn.execute("ALTER TYPE transaction_type ADD VALUE IF NOT EXISTS 'SignedExecution'")
        await conn.execute("ALTER TYPE confirmed_transaction_type ADD VALUE IF NOT EXISTS 'AcceptedBuiltin'")
        await conn.execute("ALTER TYPE confirmed_transaction_type ADD VALUE IF NOT EXISTS 'RejectedBuiltin'")
        await conn.execute("ALTER TYPE confirmed_transaction_type ADD VALUE IF NOT EXISTS 'AcceptedSignedExecution'")
        await conn.execute("ALTER TYPE confirmed_transaction_type ADD VALUE IF NOT EXISTS 'RejectedSignedExecution'")
        # body is IntentHeader.dump_body(payload) and authorization is IntentAuthorization.dump(),
        # the remaining columns are decoded copies for queries
        await conn.execute("""
            CREATE TABLE transaction_signed_execution (
                id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                transaction_id integer NOT NULL REFERENCES transaction(id) ON DELETE CASCADE,
                network integer NOT NULL,
                genesis text NOT NULL,
                state_root text NOT NULL,
                expires_at bigint NOT NULL,
                base_fee bigint NOT NULL,
                priority_fee bigint NOT NULL,
                salt bytea NOT NULL,
                signer text NOT NULL,
                program_id text NOT NULL,
                edition integer NOT NULL,
                function_name text NOT NULL,
                body bytea NOT NULL,
                "authorization" bytea NOT NULL,
                signature text
            )
        """)
        await conn.execute(
            "CREATE UNIQUE INDEX transaction_signed_execution_transaction_id_uindex "
            "ON transaction_signed_execution (transaction_id)"
        )
        await conn.execute(
            "CREATE INDEX transaction_signed_execution_signer_id_index "
            "ON transaction_signed_execution (signer, id)"
        )
        await conn.execute("""
            CREATE TABLE transaction_builtin (
                id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                transaction_id integer NOT NULL REFERENCES transaction(id) ON DELETE CASCADE,
                network integer NOT NULL,
                genesis text NOT NULL,
                state_root text NOT NULL,
                expires_at bigint NOT NULL,
                base_fee bigint NOT NULL,
                priority_fee bigint NOT NULL,
                salt bytea NOT NULL,
                signer text NOT NULL,
                function_name text NOT NULL,
                control_key smallint NOT NULL,
                vote_kind text NOT NULL,
                vote_network_id smallint NOT NULL,
                vote_action smallint NOT NULL,
                vote_duration bigint,
                vote_nonce bigint NOT NULL,
                vote_expires bigint NOT NULL,
                vote_system text,
                entries jsonb NOT NULL,
                body bytea NOT NULL,
                "authorization" bytea NOT NULL,
                signature text
            )
        """)
        await conn.execute(
            "CREATE UNIQUE INDEX transaction_builtin_transaction_id_uindex "
            "ON transaction_builtin (transaction_id)"
        )
        await conn.execute(
            "CREATE INDEX transaction_builtin_signer_id_index "
            "ON transaction_builtin (signer, id)"
        )
