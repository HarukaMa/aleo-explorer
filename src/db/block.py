from __future__ import annotations

from collections import defaultdict

import psycopg
import psycopg.sql
from psycopg.rows import DictRow

from aleo_types import *
from explorer.types import Message as ExplorerMessage
from node import Network
from .base import DatabaseBase, profile  # pyright: ignore [reportAttributeAccessIssue, reportUnknownVariableType]


class DatabaseBlock(DatabaseBase):

    @staticmethod
    def _get_block_header(block: dict[str, Any]):
        return BlockHeader(
            previous_state_root=StateRoot.loads(block["previous_state_root"]),
            transactions_root=Field.loads(block["transactions_root"]),
            finalize_root=Field.loads(block["finalize_root"]),
            ratifications_root=Field.loads(block["ratifications_root"]),
            solutions_root=Field.loads(block["solutions_root"]),
            subdag_root=Field.loads(block["subdag_root"]),
            metadata=BlockHeaderMetadata(
                network=Network.network_id,
                round_=u64(block["round"]),
                height=u32(block["height"]),
                cumulative_weight=u128(block["cumulative_weight"]),
                cumulative_proof_target=u128(block["cumulative_proof_target"]),
                coinbase_target=u64(block["coinbase_target"]),
                proof_target=u64(block["proof_target"]),
                last_coinbase_target=u64(block["last_coinbase_target"]),
                last_coinbase_timestamp=i64(block["last_coinbase_timestamp"]),
                timestamp=i64(block["timestamp"]),
            ),
            commitments_root=CommitmentsRoot.loads(block["commitments_root"]) if block["commitments_root"] is not None else None,
        )

    @staticmethod
    def _load_proof(proof: Optional[str]) -> Option[Proof]:
        return Option[Proof](Proof.loads(proof) if proof is not None else None)

    @staticmethod
    def _load_execution(row: dict[str, Any], transitions: list[Transition]) -> Execution:
        return Execution(
            transitions=Vec[Transition, u8](transitions),
            global_state_root=StateRoot.loads(row["global_state_root"]) if row["global_state_root"] is not None else None,
            commitments_root=CommitmentsRoot.loads(row["commitments_root"]) if row["commitments_root"] is not None else None,
            proof=DatabaseBlock._load_proof(row["proof"]),
        )

    @staticmethod
    def _load_fee(row: dict[str, Any], transition: Transition, prefix: str = "") -> Fee:
        global_state_root = row[prefix + "global_state_root"]
        commitments_root = row[prefix + "commitments_root"]
        signature = row[prefix + "signature"]
        tvk = row[prefix + "tvk"]
        return Fee(
            transition=transition,
            global_state_root=StateRoot.loads(global_state_root) if global_state_root is not None else None,
            commitments_root=CommitmentsRoot.loads(commitments_root) if commitments_root is not None else None,
            proof=DatabaseBlock._load_proof(row[prefix + "proof"]),
            signature=Signature.loads(signature) if signature is not None else None,
            tvk=Field.loads(tvk) if tvk is not None else None,
        )

    @staticmethod
    def _load_intent_transaction(builtin: bool, transaction_id: str, body: bytes, authorization: bytes
                                 ) -> BuiltinTransaction | SignedExecutionTransaction:
        tx_type = BuiltinTransaction if builtin else SignedExecutionTransaction
        header, payload = IntentHeader.load_body(BytesIO(body), tx_type.payload_type)
        return tx_type(
            id_=TransactionID.loads(transaction_id),
            header=header,
            payload=payload,
            authorization=IntentAuthorization.load(BytesIO(authorization)),
        )

    @staticmethod
    @profile  # pyright: ignore [reportUntypedFunctionDecorator]
    async def _load_future(conn: psycopg.AsyncConnection[DictRow], transition_output_db_id: Optional[int],
                           future_argument_db_id: Optional[int],
                           preloaded: Optional[dict[str, Any]] = None) -> Optional[Future]:
        if preloaded is not None:
            if transition_output_db_id is not None:
                future_row = preloaded["futures_output"].get(transition_output_db_id)
                if future_row is None:
                    return None
            elif future_argument_db_id is not None:
                future_row = preloaded["futures_arg"].get(future_argument_db_id)
                if future_row is None:
                    raise RuntimeError("failed to insert row into database")
            else:
                raise ValueError("transition_output_db_id or future_argument_db_id must be set")
            argument_rows = preloaded["future_arguments"].get(future_row["id"], [])
        else:
            async with conn.cursor() as cur:
                if transition_output_db_id:
                    await cur.execute(
                        "SELECT id, program_id, function_name FROM future WHERE type = 'Output' AND "
                        "transition_output_future_id = %s",
                        (transition_output_db_id,)
                    )
                elif future_argument_db_id:
                    await cur.execute(
                        "SELECT id, program_id, function_name FROM future WHERE type = 'Argument' AND "
                        "future_argument_id = %s",
                        (future_argument_db_id,)
                    )
                else:
                    raise ValueError("transition_output_db_id or future_argument_db_id must be set")
                if (future_row := await cur.fetchone()) is None:
                    if transition_output_db_id:
                        return None
                    raise RuntimeError("failed to insert row into database")
                await cur.execute(
                    "SELECT id, type, data FROM future_argument WHERE future_id = %s ORDER BY id",
                    (future_row["id"],)
                )
                argument_rows = await cur.fetchall()
        program_id = future_row["program_id"]
        function_name = future_row["function_name"]
        arguments: list[Argument] = []
        for res in argument_rows:
            if res["type"] == "Plaintext":
                arguments.append(PlaintextArgument(
                    plaintext=Plaintext.load(BytesIO(res["data"]))
                ))
            elif res["type"] == "Future":
                arguments.append(FutureArgument(
                    future=await DatabaseBlock._load_future(conn, None, res["id"], preloaded=preloaded) # type: ignore
                ))
            elif res["type"] == "DynamicFuture":
                arguments.append(DynamicFutureArgument(
                    dynamic_future=DynamicFuture.load(BytesIO(res["data"]))
                ))
            else:
                raise NotImplementedError
        return Future(
            program_id=ProgramID.loads(program_id),
            function_name=Identifier.loads(function_name),
            arguments=Vec[Argument, u8](arguments)
        )

    @staticmethod
    @profile  # pyright: ignore [reportUntypedFunctionDecorator]
    async def _get_transition_from_dict(transition: dict[str, Any], conn: psycopg.AsyncConnection[DictRow],
                                        preloaded: Optional[dict[str, Any]] = None):
        async with conn.cursor() as cur:
            if preloaded is None:
                await cur.execute("SELECT * FROM get_transition_inputs(%s)", (transition["id"],))
                transition_inputs = await cur.fetchall()
            else:
                transition_inputs = preloaded["transition_inputs"].get(transition["id"], [])
            tis: list[tuple[TransitionInput, int]] = []
            for transition_input in transition_inputs:
                if transition_input["type"] == TransitionInput.Type.Public.name:
                    if transition_input["plaintext"] is None:
                        plaintext = None
                    else:
                        plaintext = Plaintext.load(BytesIO(transition_input["plaintext"]))
                    tis.append((PublicTransitionInput(
                        plaintext_hash=Field.loads(transition_input["plaintext_hash"]),
                        plaintext=Option[Plaintext](plaintext)
                    ), transition_input["index"]))
                elif transition_input["type"] == TransitionInput.Type.Private.name:
                    if transition_input["ciphertext"] is None:
                        ciphertext = None
                    else:
                        ciphertext = Ciphertext.loads(transition_input["ciphertext"])
                    tis.append((PrivateTransitionInput(
                        ciphertext_hash=Field.loads(transition_input["ciphertext_hash"]),
                        ciphertext=Option[Ciphertext](ciphertext)
                    ), transition_input["index"]))
                elif transition_input["type"] == TransitionInput.Type.Record.name:
                    tis.append((RecordTransitionInput(
                        serial_number=Field.loads(transition_input["serial_number"]),
                        tag=Field.loads(transition_input["tag"])
                    ), transition_input["index"]))
                elif transition_input["type"] == TransitionInput.Type.ExternalRecord.name:
                    tis.append((ExternalRecordTransitionInput(
                        input_commitment=Field.loads(transition_input["commitment"]),
                    ), transition_input["index"]))
                elif transition_input["type"] == TransitionInput.Type.DynamicRecord.name:
                    tis.append((DynamicRecordTransitionInput(
                        input_hash=Field.loads(transition_input["input_hash"])
                    ), transition_input["index"]))
                elif transition_input["type"] == TransitionInput.Type.RecordWithDynamicID.name:
                    tis.append((RecordWithDynamicIDTransitionInput(
                        serial_number=Field.loads(transition_input["serial_number"]),
                        tag=Field.loads(transition_input["tag"]),
                        dynamic_id=Field.loads(transition_input["dynamic_id"])
                    ), transition_input["index"]))
                elif transition_input["type"] == TransitionInput.Type.ExternalRecordWithDynamicID.name:
                    tis.append((ExternalRecordWithDynamicIDTransitionInput(
                        external_hash=Field.loads(transition_input["external_hash"]),
                        dynamic_id=Field.loads(transition_input["dynamic_id"])
                    ), transition_input["index"]))
                else:
                    raise NotImplementedError
            tis.sort(key=lambda x: x[1])
            transition_inputs = [x[0] for x in tis]

            if preloaded is None:
                await cur.execute("SELECT * FROM get_transition_outputs(%s)", (transition["id"],))
                transition_outputs = await cur.fetchall()
            else:
                transition_outputs = preloaded["transition_outputs"].get(transition["id"], [])
            tos: list[tuple[TransitionOutput, int]] = []
            for transition_output in transition_outputs:
                if transition_output["type"] == TransitionOutput.Type.Public.name:
                    if transition_output["plaintext"] is None:
                        plaintext = None
                    else:
                        plaintext = Plaintext.load(BytesIO(transition_output["plaintext"]))
                    tos.append((PublicTransitionOutput(
                        plaintext_hash=Field.loads(transition_output["plaintext_hash"]),
                        plaintext=Option[Plaintext](plaintext)
                    ), transition_output["index"]))
                elif transition_output["type"] == TransitionOutput.Type.Private.name:
                    if transition_output["ciphertext"] is None:
                        ciphertext = None
                    else:
                        ciphertext = Ciphertext.loads(transition_output["ciphertext"])
                    tos.append((PrivateTransitionOutput(
                        ciphertext_hash=Field.loads(transition_output["ciphertext_hash"]),
                        ciphertext=Option[Ciphertext](ciphertext)
                    ), transition_output["index"]))
                elif transition_output["type"] == TransitionOutput.Type.Record.name:
                    if transition_output["record_ciphertext"] is None:
                        record_ciphertext = None
                    else:
                        record_ciphertext = Record[Ciphertext].loads(transition_output["record_ciphertext"])
                    if transition_output["sender_ciphertext"] is None:
                        sender_ciphertext = None
                    else:
                        sender_ciphertext = Field.loads(transition_output["sender_ciphertext"])
                    tos.append((RecordTransitionOutput(
                        commitment=Field.loads(transition_output["record_commitment"]),
                        checksum=Field.loads(transition_output["checksum"]),
                        record_ciphertext=Option[Record[Ciphertext]](record_ciphertext),
                        sender_ciphertext=Option[Field](sender_ciphertext)
                    ), transition_output["index"]))
                elif transition_output["type"] == TransitionOutput.Type.ExternalRecord.name:
                    tos.append((ExternalRecordTransitionOutput(
                        commitment=Field.loads(transition_output["external_record_commitment"]),
                    ), transition_output["index"]))
                elif transition_output["type"] == TransitionOutput.Type.Future.name:
                    future = await DatabaseBlock._load_future(conn, transition_output["future_id"], None, preloaded=preloaded)
                    tos.append((FutureTransitionOutput(
                        future_hash=Field.loads(transition_output["future_hash"]),
                        future=Option[Future](future)
                    ), transition_output["index"]))
                elif transition_output["type"] == TransitionOutput.Type.DynamicRecord.name:
                    tos.append((DynamicRecordTransitionOutput(
                        commitment=Field.loads(transition_output["dynamic_commitment"])
                    ), transition_output["index"]))
                elif transition_output["type"] == TransitionOutput.Type.RecordWithDynamicID.name:
                    if transition_output["dynamic_record_ciphertext"] is None:
                        record_ciphertext = None
                    else:
                        record_ciphertext = Record[Ciphertext].loads(transition_output["dynamic_record_ciphertext"])
                    if transition_output["dynamic_record_sender_ciphertext"] is None:
                        sender_ciphertext = None
                    else:
                        sender_ciphertext = Field.loads(transition_output["dynamic_record_sender_ciphertext"])
                    tos.append((RecordWithDynamicIDTransitionOutput(
                        commitment=Field.loads(transition_output["dynamic_record_commitment"]),
                        checksum=Field.loads(transition_output["dynamic_record_checksum"]),
                        record_ciphertext=Option[Record[Ciphertext]](record_ciphertext),
                        sender_ciphertext=Option[Field](sender_ciphertext),
                        dynamic_id=Field.loads(transition_output["dynamic_record_dynamic_id"])
                    ), transition_output["index"]))
                elif transition_output["type"] == TransitionOutput.Type.ExternalRecordWithDynamicID.name:
                    tos.append((ExternalRecordWithDynamicIDTransitionOutput(
                        external_hash=Field.loads(transition_output["external_dynamic_hash"]),
                        dynamic_id=Field.loads(transition_output["external_dynamic_id"])
                    ), transition_output["index"]))
                else:
                    raise NotImplementedError
            tos.sort(key=lambda x: x[1])
            transition_outputs = [x[0] for x in tos]

            return Transition(
                id_=TransitionID.loads(transition["transition_id"]),
                program_id=ProgramID.loads(transition["program_id"]),
                function_name=Identifier.loads(transition["function_name"]),
                inputs=Vec[TransitionInput, u8](transition_inputs),
                outputs=Vec[TransitionOutput, u8](transition_outputs),
                tpk=Group.loads(transition["tpk"]),
                tcm=Field.loads(transition["tcm"]),
                scm=Field.loads(transition["scm"]),
            )

    async def get_transaction_reject_reason(self, transaction_id: TransactionID | str) -> Optional[str]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT reject_reason FROM confirmed_transaction ct "
                        "JOIN transaction t on ct.id = t.confirmed_transaction_id "
                        "WHERE t.transaction_id = %s",
                        (str(transaction_id),)
                    )
                    if (res := await cur.fetchone()) is None:
                        return None
                    return res["reject_reason"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_from_transaction_id(self, transaction_id: TransactionID | str) -> Block | None:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT b.* FROM block b "
                        "JOIN confirmed_transaction ct ON b.id = ct.block_id "
                        "JOIN transaction t ON ct.id = t.confirmed_transaction_id WHERE t.transaction_id = %s",
                        (str(transaction_id),)
                    )
                    block = await cur.fetchone()
                    if block is None:
                        return None
                    return await self._get_full_block(block, conn)
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_info_by_transaction_id(self, transaction_id: TransactionID | str) -> Optional[dict[str, Any]]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT b.height, b.timestamp, b.confirm_timestamp FROM block b "
                        "JOIN confirmed_transaction ct ON b.id = ct.block_id "
                        "JOIN transaction t ON ct.id = t.confirmed_transaction_id WHERE t.transaction_id = %s",
                        (str(transaction_id),)
                    )
                    if (res := await cur.fetchone()) is None:
                        return None
                    return res
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_from_timestamp(self, timestamp: int) -> Block | None:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT * FROM block WHERE timestamp < %s ORDER BY timestamp DESC LIMIT 1",
                        (timestamp,)
                    )
                    block = await cur.fetchone()
                    if block is None:
                        return None
                    return await self._get_full_block(block, conn)
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_confirm_time(self, height: int) -> Optional[int]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT confirm_timestamp FROM block WHERE height = %s",
                        (height,)
                    )
                    res = await cur.fetchone()
                    if not res:
                        return None
                    return res["confirm_timestamp"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_info_by_height(self, height: int) -> Optional[dict[str, Any]]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT height, timestamp, confirm_timestamp FROM block WHERE height = %s",
                        (height,)
                    )
                    if (res := await cur.fetchone()) is None:
                        return None
                    return res
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_transition(self, transition_id: str) -> Optional[Transition]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT * FROM transition WHERE transition_id = %s", (transition_id,))
                    transition = await cur.fetchone()
                    if transition is None:
                        return None
                    return await DatabaseBlock._get_transition_from_dict(transition, conn)
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_updated_transaction_id(self, transaction_id: str) -> str:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT transaction_id FROM transaction WHERE original_transaction_id = %s",
                        (transaction_id,)
                    )
                    res = await cur.fetchone()
                    if res is None:
                        return transaction_id
                    return res["transaction_id"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def is_transaction_confirmed(self, transaction_id: str) -> Optional[bool]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT confirmed_transaction_id FROM transaction WHERE transaction_id = %s",
                        (transaction_id,)
                    )
                    res = await cur.fetchone()
                    if res is None:
                        return None
                    return res["confirmed_transaction_id"] is not None
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def is_transaction_aborted(self, transaction_id: str) -> Optional[bool]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT aborted FROM transaction WHERE transaction_id = %s",
                        (transaction_id,)
                    )
                    res = await cur.fetchone()
                    if res is None:
                        return None
                    return res["aborted"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_unconfirmed_transaction(self, transaction_id: str) -> Optional[Transaction]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT id, transaction_id, type, confirmed_transaction_id FROM transaction "
                        "WHERE transaction_id = %s",
                        (transaction_id,)
                    )
                    transaction = await cur.fetchone()
                    if transaction is None:
                        return None
                    if transaction["confirmed_transaction_id"] is not None:
                        raise ValueError("transaction is confirmed")
                    if transaction["type"] == Transaction.Type.Deploy.name:
                        await cur.execute(
                            "SELECT id, edition, verifying_keys, program_id, owner FROM transaction_deploy WHERE transaction_id = %s",
                            (transaction["id"],)
                        )
                        deploy = await cur.fetchone()
                        if deploy is None:
                            raise RuntimeError("database inconsistent")
                        await cur.execute(
                            "SELECT id, global_state_root, commitments_root, proof, signature, tvk FROM fee WHERE transaction_id = %s",
                            (transaction["id"],)
                        )
                        fee = await cur.fetchone()
                        if fee is None:
                            raise RuntimeError("database inconsistent")
                        await cur.execute("SELECT * FROM transition WHERE fee_id = %s", (fee["id"],))
                        fee_transition = await cur.fetchone()
                        if fee_transition is None:
                            raise ValueError("fee transition not found")
                        tx = DeployTransaction(
                            id_=TransactionID.loads(transaction["transaction_id"]),
                            deployment=DeploymentV1(
                                edition=u16(),
                                program=Program(
                                    id_=ProgramID.loads("placeholder.aleo"),
                                    imports=Vec[Import, u8]([]),
                                    constructor=Option[Constructor](None),
                                    mappings={},
                                    structs={},
                                    records={},
                                    closures={},
                                    functions={},
                                    views={},
                                    identifiers={},
                                ),
                                verifying_keys=Vec[Tuple[Identifier, VerifyingKey, Certificate], u16].load(BytesIO(deploy["verifying_keys"])),
                            ),
                            fee=self._load_fee(fee, await self._get_transition_from_dict(fee_transition, conn)),
                            owner=ProgramOwner(
                                address=Address.loads("aleo1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq3ljyzc"),
                                signature=Signature(
                                    challenge=Scalar(0),
                                    response=Scalar(0),
                                    compute_key=ComputeKey(
                                        pk_sig=Group(0),
                                        pr_sig=Group(0),
                                    )
                                )
                            )
                        )
                    elif transaction["type"] == Transaction.Type.Execute.name:
                        await cur.execute(
                            "SELECT id, global_state_root, commitments_root, proof FROM transaction_execute WHERE transaction_id = %s",
                            (transaction["id"],)
                        )
                        execute = await cur.fetchone()
                        if execute is None:
                            raise RuntimeError("database inconsistent")
                        await cur.execute(
                            "SELECT * FROM transition WHERE transaction_execute_id = %s",
                            (execute["id"],)
                        )
                        transitions = await cur.fetchall()
                        tss: list[Transition] = []
                        for transition in transitions:
                            tss.append(await self._get_transition_from_dict(transition, conn))
                        await cur.execute(
                            "SELECT id, global_state_root, commitments_root, proof, signature, tvk FROM fee WHERE transaction_id = %s",
                            (transaction["id"],)
                        )
                        fee = await cur.fetchone()
                        if fee is not None:
                            await cur.execute("SELECT * FROM transition WHERE fee_id = %s", (fee["id"],))
                            fee_transition = await cur.fetchone()
                            if fee_transition is None:
                                raise ValueError("fee transition not found")
                            fee = self._load_fee(fee, await self._get_transition_from_dict(fee_transition, conn))
                        tx = ExecuteTransaction(
                            id_=TransactionID.loads(transaction["transaction_id"]),
                            execution=self._load_execution(execute, tss),
                            fee=Option[Fee](fee),
                        )
                    elif transaction["type"] in (Transaction.Type.Builtin.name, Transaction.Type.SignedExecution.name):
                        builtin = transaction["type"] == Transaction.Type.Builtin.name
                        table = "transaction_builtin" if builtin else "transaction_signed_execution"
                        await cur.execute(
                            psycopg.sql.SQL('SELECT body, "authorization" FROM {} WHERE transaction_id = %s').format(
                                psycopg.sql.Identifier(table)
                            ),
                            (transaction["id"],)
                        )
                        intent = await cur.fetchone()
                        if intent is None:
                            raise RuntimeError("database inconsistent")
                        tx = self._load_intent_transaction(
                            builtin, transaction["transaction_id"], intent["body"], intent["authorization"]
                        )
                    elif transaction["type"] == Transaction.Type.Fee.name:
                        raise ValueError("transaction is confirmed")
                    else:
                        raise NotImplementedError
                    return tx
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_rejected_transaction_original_id(self, transaction_id: str) -> Optional[str]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT original_transaction_id FROM transaction WHERE transaction_id = %s",
                        (transaction_id,)
                    )
                    res = await cur.fetchone()
                    if res is None:
                        return None
                    return res["original_transaction_id"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_deploy_transaction_program_info(self, transaction_id: str) -> Optional[dict[str, Any]]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT program_id, edition, owner FROM transaction_deploy td "
                        "JOIN transaction t ON td.transaction_id = t.id "
                        "WHERE t.transaction_id = %s",
                        (transaction_id,)
                    )
                    deploy = await cur.fetchone()
                    if deploy is None:
                        return None
                    return deploy
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_transaction_first_seen(self, transaction_id: str) -> Optional[int]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT first_seen FROM transaction WHERE transaction_id = %s",
                        (transaction_id,)
                    )
                    res = await cur.fetchone()
                    if res is None:
                        return None
                    return res["first_seen"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    @staticmethod
    def _transaction_list_fee(fee_inputs: Optional[list[bytes]]) -> int:
        if fee_inputs is None:
            return 0
        if len(fee_inputs) != 2:
            raise RuntimeError("malformed fee transition")
        fee = 0
        for fee_input in fee_inputs:
            plaintext = Plaintext.load(BytesIO(fee_input))
            if not isinstance(plaintext, LiteralPlaintext) or not isinstance(plaintext.literal.primitive, int):
                raise RuntimeError("malformed fee transition")
            fee += int(plaintext.literal.primitive)
        return fee

    async def get_confirmed_transaction_count(self) -> int:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT COUNT(*) FROM confirmed_transaction")
                    res = await cur.fetchone()
                    if res is None:
                        raise RuntimeError("database inconsistent")
                    return res["count"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_confirmed_transactions_range(self, offset: int, limit: int) -> list[dict[str, Any]]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    # Confirmed IDs preserve block and transaction insertion order, so page before joining details.
                    await cur.execute(
                        """
                        WITH page AS MATERIALIZED (
                            SELECT id, block_id, index, type
                            FROM confirmed_transaction
                            ORDER BY id DESC
                            LIMIT %s OFFSET %s
                        )
                        SELECT
                            tx.transaction_id,
                            b.timestamp,
                            b.height,
                            (
                                SELECT COUNT(*)
                                FROM transaction_execute te
                                JOIN transition ts ON ts.transaction_execute_id = te.id
                                WHERE te.transaction_id = tx.id
                            ) + (
                                SELECT COUNT(*)
                                FROM fee f
                                JOIN transition ts ON ts.fee_id = f.id
                                WHERE f.transaction_id = tx.id
                            ) AS transitions,
                            (
                                SELECT array_agg(tip.plaintext ORDER BY ti.index)
                                FROM fee f
                                JOIN transition fee_transition ON fee_transition.fee_id = f.id
                                JOIN transition_input ti ON ti.transition_id = fee_transition.id
                                JOIN transition_input_public tip ON tip.transition_input_id = ti.id
                                WHERE f.transaction_id = tx.id
                                  AND tip.plaintext IS NOT NULL
                                  AND (
                                      (fee_transition.function_name = 'fee_public' AND ti.index IN (0, 1))
                                      OR (fee_transition.function_name = 'fee_private' AND ti.index IN (1, 2))
                                  )
                            ) AS fee_inputs,
                            (
                                SELECT base_fee + priority_fee FROM transaction_builtin WHERE transaction_id = tx.id
                                UNION ALL
                                SELECT base_fee + priority_fee FROM transaction_signed_execution WHERE transaction_id = tx.id
                            ) AS intent_fee,
                            CASE
                                WHEN ct.type IN ('AcceptedDeploy', 'RejectedDeploy') THEN 'Deploy'
                                WHEN ct.type IN ('AcceptedBuiltin', 'RejectedBuiltin') THEN 'Builtin'
                                WHEN ct.type IN ('AcceptedSignedExecution', 'RejectedSignedExecution') THEN 'SignedExecution'
                                ELSE 'Execute'
                            END AS type,
                            CASE
                                WHEN ct.type IN ('AcceptedDeploy', 'AcceptedExecute', 'AcceptedBuiltin',
                                                 'AcceptedSignedExecution') THEN 'Accepted'
                                ELSE 'Rejected'
                            END AS status,
                            CASE WHEN ct.type = 'AcceptedExecute' THEN (
                                SELECT COUNT(*)
                                FROM transaction_execute te
                                JOIN transition ts ON ts.transaction_execute_id = te.id
                                WHERE te.transaction_id = tx.id
                                  AND ts.program_id = 'credits.aleo'
                                  AND ts.function_name = 'split'
                            ) ELSE 0 END AS split_count
                        FROM page ct
                        JOIN transaction tx ON ct.id = tx.confirmed_transaction_id
                        JOIN block b ON b.id = ct.block_id
                        ORDER BY b.height DESC, ct.index DESC
                        """,
                        (limit, offset),
                    )
                    transactions = await cur.fetchall()
                    for transaction in transactions:
                        fee_inputs = transaction.pop("fee_inputs")
                        split_count = transaction.pop("split_count")
                        intent_fee = transaction.pop("intent_fee")
                        if intent_fee is not None:
                            transaction["fee"] = intent_fee
                        else:
                            transaction["fee"] = self._transaction_list_fee(fee_inputs) + split_count * 10_000
                    return transactions
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_unconfirmed_transactions_range_fast(self, offset: int, limit: int) -> list[dict[str, Any]]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        """
                        SELECT
                            tx.transaction_id,
                            tx.first_seen AS timestamp,
                            NULL::bigint AS height,
                            (
                                SELECT COUNT(*)
                                FROM transaction_execute te
                                JOIN transition ts ON ts.transaction_execute_id = te.id
                                WHERE te.transaction_id = tx.id
                            ) + (
                                SELECT COUNT(*)
                                FROM fee f
                                JOIN transition ts ON ts.fee_id = f.id
                                WHERE f.transaction_id = tx.id
                            ) AS transitions,
                            (
                                SELECT array_agg(tip.plaintext ORDER BY ti.index)
                                FROM fee f
                                JOIN transition fee_transition ON fee_transition.fee_id = f.id
                                JOIN transition_input ti ON ti.transition_id = fee_transition.id
                                JOIN transition_input_public tip ON tip.transition_input_id = ti.id
                                WHERE f.transaction_id = tx.id
                                  AND tip.plaintext IS NOT NULL
                                  AND (
                                      (fee_transition.function_name = 'fee_public' AND ti.index IN (0, 1))
                                      OR (fee_transition.function_name = 'fee_private' AND ti.index IN (1, 2))
                                  )
                            ) AS fee_inputs,
                            (
                                SELECT base_fee + priority_fee FROM transaction_builtin WHERE transaction_id = tx.id
                                UNION ALL
                                SELECT base_fee + priority_fee FROM transaction_signed_execution WHERE transaction_id = tx.id
                            ) AS intent_fee,
                            tx.type::text AS type,
                            'Unconfirmed' AS status
                        FROM transaction tx
                        WHERE tx.confirmed_transaction_id IS NULL AND tx.aborted = FALSE
                        ORDER BY tx.first_seen DESC, tx.id DESC
                        LIMIT %s OFFSET %s
                        """,
                        (limit, offset),
                    )
                    transactions = await cur.fetchall()
                    for transaction in transactions:
                        intent_fee = transaction.pop("intent_fee")
                        fee_inputs = transaction.pop("fee_inputs")
                        transaction["fee"] = intent_fee if intent_fee is not None else self._transaction_list_fee(fee_inputs)
                    return transactions
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_unconfirmed_transaction_count(self) -> int:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT COUNT(*) FROM transaction WHERE confirmed_transaction_id IS NULL AND aborted = FALSE"
                    )
                    res = await cur.fetchone()
                    if res is None:
                        raise RuntimeError("database inconsistent")
                    return res["count"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    @staticmethod
    async def get_confirmed_transaction_from_dict(conn: psycopg.AsyncConnection[DictRow], confirmed_transaction: dict[str, Any],
                                                  preloaded: Optional[dict[str, Any]] = None) -> ConfirmedTransaction:
        async with conn.cursor() as cur:
            if preloaded is None:
                await cur.execute("SELECT * FROM get_finalize_operations(%s)", (confirmed_transaction["confirmed_transaction_id"],))
                finalize_operations = await cur.fetchall()
            else:
                finalize_operations = preloaded["finalize_operations"].get(confirmed_transaction["confirmed_transaction_id"], [])
            f: list[FinalizeOperation] = []
            for finalize_operation in finalize_operations:
                if finalize_operation["type"] == FinalizeOperation.Type.InitializeMapping.name:
                    f.append(InitializeMapping(mapping_id=Field.loads(finalize_operation["mapping_id"])))
                elif finalize_operation["type"] == FinalizeOperation.Type.InsertKeyValue.name:
                    f.append(InsertKeyValue(
                        mapping_id=Field.loads(finalize_operation["mapping_id"]),
                        key_id=Field.loads(finalize_operation["key_id"]),
                        value_id=Field.loads(finalize_operation["value_id"]),
                    ))
                elif finalize_operation["type"] == FinalizeOperation.Type.UpdateKeyValue.name:
                    f.append(UpdateKeyValue(
                        mapping_id=Field.loads(finalize_operation["mapping_id"]),
                        key_id=Field.loads(finalize_operation["key_id"]),
                        value_id=Field.loads(finalize_operation["value_id"]),
                    ))
                elif finalize_operation["type"] == FinalizeOperation.Type.RemoveKeyValue.name:
                    f.append(RemoveKeyValue(
                        mapping_id=Field.loads(finalize_operation["mapping_id"]),
                        key_id=Field.loads(finalize_operation["key_id"]),
                    ))
                elif finalize_operation["type"] == FinalizeOperation.Type.ReplaceMapping.name:
                    f.append(ReplaceMapping(mapping_id=Field.loads(finalize_operation["mapping_id"])))
                elif finalize_operation["type"] == FinalizeOperation.Type.RemoveMapping.name:
                    f.append(RemoveMapping(mapping_id=Field.loads(finalize_operation["mapping_id"])))
                else:
                    raise NotImplementedError

            transaction = confirmed_transaction
            # TODO: store full program on rejected deploy so we dont need dummy data - should we?
            match confirmed_transaction["confirmed_transaction_type"]:
                case ConfirmedTransaction.Type.AcceptedDeploy.name | ConfirmedTransaction.Type.RejectedDeploy.name:
                    deploy_transaction = transaction
                    if preloaded is None:
                        await cur.execute(
                            "SELECT raw_data, owner, signature, checksum FROM program "
                            "WHERE transaction_deploy_id = %s AND edition = %s",
                            (deploy_transaction["transaction_deploy_id"], deploy_transaction["edition"])
                        )
                        program_data = await cur.fetchone()
                    else:
                        program_data = preloaded["programs_by_deploy"].get(
                            (deploy_transaction["transaction_deploy_id"], deploy_transaction["edition"])
                        )
                    is_v3_amendment = False
                    if program_data is None:
                        # V3 amendment: program row points to the original deploy, not this one
                        is_v3_amendment = True
                        if preloaded is None:
                            await cur.execute(
                                "SELECT raw_data, owner, signature, checksum FROM program "
                                "WHERE program_id = %s AND edition = %s",
                                (deploy_transaction["program_id"], deploy_transaction["edition"])
                            )
                            program_data = await cur.fetchone()
                        else:
                            program_data = preloaded["programs_by_program"].get(
                                (deploy_transaction["program_id"], deploy_transaction["edition"])
                            )
                    if confirmed_transaction["confirmed_transaction_type"] == ConfirmedTransaction.Type.AcceptedDeploy.name:
                        if program_data is None:
                            raise RuntimeError("database inconsistent")
                        program = program_data["raw_data"]
                        edition = u16(deploy_transaction["edition"])
                        program = Program.load(BytesIO(program))
                        verifying_keys = Vec[Tuple[Identifier, VerifyingKey, Certificate], u16].load(BytesIO(deploy_transaction["verifying_keys"]))
                        if is_v3_amendment:
                            deployment = DeploymentV3(
                                edition=edition,
                                program=program,
                                verifying_keys=verifying_keys,
                                program_checksum=Vec[u8, FixedSize[32]].load(BytesIO(program_data["checksum"])),
                            )
                        elif program_data["checksum"] is None:
                            deployment = DeploymentV1(
                                edition=edition,
                                program=program,
                                verifying_keys=verifying_keys
                            )
                        else:
                            deployment = DeploymentV2(
                                edition=edition,
                                program=program,
                                verifying_keys=verifying_keys,
                                program_checksum=Vec[u8, FixedSize[32]].load(BytesIO(program_data["checksum"])),
                                program_owner=Address.loads(program_data["owner"]),
                            )

                    else:
                        if program_data is not None:
                            program = Program.load(BytesIO(program_data["raw_data"]))
                            program_id = program.id
                        else:
                            program_id = ProgramID.loads(deploy_transaction["program_id"])
                        deployment = DeploymentV1(
                            edition=u16(deploy_transaction["edition"]),
                            program=Program(
                                id_=program_id,
                                imports=Vec[Import, u8]([]),
                                constructor=Option[Constructor](None),
                                mappings={},
                                structs={},
                                records={},
                                closures={},
                                functions={},
                                views={},
                                identifiers={},
                            ),
                            verifying_keys=Vec[Tuple[Identifier, VerifyingKey, Certificate], u16]([])
                        )
                        program_data = None
                    fee_dict = transaction
                    if not fee_dict:
                        raise RuntimeError("database inconsistent")
                    if preloaded is None:
                        await cur.execute(
                            "SELECT * FROM transition WHERE fee_id = %s",
                            (fee_dict["fee_id"],)
                        )
                        fee_transition = await cur.fetchone()
                    else:
                        fee_transition = preloaded["transitions_by_fee"].get(fee_dict["fee_id"])
                    if fee_transition is None:
                        raise ValueError("fee transition not found")
                    fee = DatabaseBlock._load_fee(
                        fee_dict,
                        await DatabaseBlock._get_transition_from_dict(fee_transition, conn, preloaded=preloaded),
                        "fee_",
                    )
                    if confirmed_transaction["confirmed_transaction_type"] == ConfirmedTransaction.Type.AcceptedDeploy.name:
                        program_data = cast(dict[str, Any], program_data)
                        tx = DeployTransaction(
                            id_=TransactionID.loads(transaction["transaction_id"]),
                            deployment=deployment,
                            fee=fee,
                            owner=ProgramOwner(
                                address=Address.loads(program_data["owner"]),
                                signature=Signature.loads(program_data["signature"])
                            )
                        )
                        ctx = AcceptedDeploy(
                            index=u32(confirmed_transaction["index"]),
                            transaction=tx,
                            finalize=Vec[FinalizeOperation, u16](f),
                        )
                    else:
                        tx = FeeTransaction(
                            id_=TransactionID.loads(transaction["transaction_id"]),
                            fee=fee,
                        )
                        ctx = RejectedDeploy(
                            index=u32(confirmed_transaction["index"]),
                            transaction=tx,
                            finalize=Vec[FinalizeOperation, u16](f),
                            rejected=RejectedDeployment(
                                program_owner=ProgramOwner(
                                    address=Address.loads(deploy_transaction["owner"]),
                                    signature=Signature(
                                        challenge=Scalar(0),
                                        response=Scalar(0),
                                        compute_key=ComputeKey(
                                            pk_sig=Group(0),
                                            pr_sig=Group(0),
                                        )
                                    )
                                ),
                                deploy = deployment,
                            )
                        )
                case ConfirmedTransaction.Type.AcceptedExecute.name | ConfirmedTransaction.Type.RejectedExecute.name:
                    execute_transaction = transaction
                    if preloaded is None:
                        await cur.execute(
                            "SELECT * FROM transition WHERE transaction_execute_id = %s ORDER BY id",
                            (execute_transaction["transaction_execute_id"],)
                        )
                        transitions = await cur.fetchall()
                    else:
                        transitions = preloaded["transitions_by_execute"].get(execute_transaction["transaction_execute_id"], [])
                    tss: list[Transition] = []
                    for transition in transitions:
                        tss.append(await DatabaseBlock._get_transition_from_dict(transition, conn, preloaded=preloaded))
                    fee = transaction
                    if fee["fee_id"] is None:
                        fee = None
                    else:
                        if preloaded is None:
                            await cur.execute(
                                "SELECT * FROM transition WHERE fee_id = %s",
                                (fee["fee_id"],)
                            )
                            fee_transition = await cur.fetchone()
                        else:
                            fee_transition = preloaded["transitions_by_fee"].get(fee["fee_id"])
                        if fee_transition is None:
                            print(transaction)
                            raise ValueError("fee transition not found")
                        fee = DatabaseBlock._load_fee(
                            fee,
                            await DatabaseBlock._get_transition_from_dict(fee_transition, conn, preloaded=preloaded),
                            "fee_",
                        )
                    if confirmed_transaction["confirmed_transaction_type"] == ConfirmedTransaction.Type.AcceptedExecute.name:
                        ctx = AcceptedExecute(
                            index=u32(confirmed_transaction["index"]),
                            transaction=ExecuteTransaction(
                                id_=TransactionID.loads(transaction["transaction_id"]),
                                execution=DatabaseBlock._load_execution(execute_transaction, tss),
                                fee=Option[Fee](fee),
                            ),
                            finalize=Vec[FinalizeOperation, u16](f),
                        )
                    else:
                        if fee is None:
                            raise ValueError("fee is None")
                        ctx = RejectedExecute(
                            index=u32(confirmed_transaction["index"]),
                            transaction=FeeTransaction(
                                id_=TransactionID.loads(transaction["transaction_id"]),
                                fee=fee,
                            ),
                            rejected=RejectedExecution(
                                execution=DatabaseBlock._load_execution(execute_transaction, tss),
                            ),
                            finalize=Vec[FinalizeOperation, u16](f),
                        )
                case (ConfirmedTransaction.Type.AcceptedBuiltin.name | ConfirmedTransaction.Type.RejectedBuiltin.name
                      | ConfirmedTransaction.Type.AcceptedSignedExecution.name
                      | ConfirmedTransaction.Type.RejectedSignedExecution.name):
                    intent_types = {
                        ConfirmedTransaction.Type.AcceptedBuiltin.name: AcceptedBuiltin,
                        ConfirmedTransaction.Type.RejectedBuiltin.name: RejectedBuiltin,
                        ConfirmedTransaction.Type.AcceptedSignedExecution.name: AcceptedSignedExecution,
                        ConfirmedTransaction.Type.RejectedSignedExecution.name: RejectedSignedExecution,
                    }
                    intent_type = intent_types[confirmed_transaction["confirmed_transaction_type"]]
                    ctx = intent_type(
                        index=u32(confirmed_transaction["index"]),
                        transaction=DatabaseBlock._load_intent_transaction(
                            intent_type in (AcceptedBuiltin, RejectedBuiltin), transaction["transaction_id"],
                            transaction["intent_body"], transaction["intent_authorization"],
                        ),
                        finalize=Vec[FinalizeOperation, u16](f),
                    )
                case _:
                    raise NotImplementedError
            return ctx

    async def get_confirmed_transaction(self, transaction_id: str) -> Optional[ConfirmedTransaction]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT t.id as transaction_db_id,  t.transaction_id, t.type as transaction_type, "
                        "ct.id as confirmed_transaction_id, ct.type as confirmed_transaction_type, ct.index, ct.reject_reason "
                        "FROM transaction t "
                        "JOIN confirmed_transaction ct ON t.confirmed_transaction_id = ct.id "
                        "WHERE transaction_id = %s", (transaction_id,))
                    confirmed_transaction = await cur.fetchone()
                    if confirmed_transaction is None:
                        return None
                    confirmed_transaction_type = confirmed_transaction["confirmed_transaction_type"]
                    if confirmed_transaction_type == ConfirmedTransaction.Type.AcceptedDeploy.name or \
                        confirmed_transaction_type == ConfirmedTransaction.Type.RejectedDeploy.name:
                        if confirmed_transaction_type == ConfirmedTransaction.Type.RejectedDeploy.name:
                            await cur.execute(
                                "SELECT id as transaction_deploy_id, edition, verifying_keys, program_id, owner "
                                "FROM transaction_deploy WHERE transaction_id = %s",
                                (confirmed_transaction["transaction_db_id"],)
                            )
                        else:
                            await cur.execute(
                                "SELECT id as transaction_deploy_id, edition, verifying_keys, program_id FROM transaction_deploy WHERE transaction_id = %s",
                                (confirmed_transaction["transaction_db_id"],)
                            )
                        deploy = await cur.fetchone()
                        if deploy is None:
                            raise RuntimeError("database inconsistent")
                        confirmed_transaction.update(deploy)
                    elif confirmed_transaction_type == ConfirmedTransaction.Type.AcceptedExecute.name or \
                        confirmed_transaction_type == ConfirmedTransaction.Type.RejectedExecute.name:
                        await cur.execute(
                            "SELECT id as transaction_execute_id, global_state_root, commitments_root, proof "
                            "FROM transaction_execute WHERE transaction_id = %s",
                            (confirmed_transaction["transaction_db_id"],)
                        )
                        execute = await cur.fetchone()
                        if execute is None:
                            raise RuntimeError("database inconsistent")
                        confirmed_transaction.update(execute)
                    elif confirmed_transaction_type in (ConfirmedTransaction.Type.AcceptedBuiltin.name,
                                                        ConfirmedTransaction.Type.RejectedBuiltin.name,
                                                        ConfirmedTransaction.Type.AcceptedSignedExecution.name,
                                                        ConfirmedTransaction.Type.RejectedSignedExecution.name):
                        table = "transaction_builtin" if "Builtin" in confirmed_transaction_type else "transaction_signed_execution"
                        await cur.execute(
                            psycopg.sql.SQL(
                                'SELECT body as intent_body, "authorization" as intent_authorization '
                                "FROM {} WHERE transaction_id = %s"
                            ).format(psycopg.sql.Identifier(table)),
                            (confirmed_transaction["transaction_db_id"],)
                        )
                        intent = await cur.fetchone()
                        if intent is None:
                            raise RuntimeError("database inconsistent")
                        confirmed_transaction.update(intent)
                    else:
                        raise NotImplementedError
                    await cur.execute(
                        "SELECT id as fee_id, global_state_root as fee_global_state_root, "
                        "commitments_root as fee_commitments_root, proof as fee_proof, "
                        "signature as fee_signature, tvk as fee_tvk "
                        "FROM fee WHERE transaction_id = %s",
                        (confirmed_transaction["transaction_db_id"],)
                    )
                    fee = await cur.fetchone()
                    if fee is None:
                        confirmed_transaction.update({"fee_id": None, "fee_global_state_root": None, "fee_proof": None})
                    else:
                        confirmed_transaction.update(fee)
                    return await DatabaseBlock.get_confirmed_transaction_from_dict(conn, confirmed_transaction)
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    @staticmethod
    @profile  # pyright: ignore [reportUntypedFunctionDecorator]
    async def _load_block_transaction_context(conn: psycopg.AsyncConnection[DictRow], block_id: int,
                                              confirmed_transactions: list[dict[str, Any]]) -> dict[str, Any]:
        context: dict[str, Any] = {
            "finalize_operations": {},
            "programs_by_deploy": {},
            "programs_by_program": {},
            "transitions_by_execute": {},
            "transitions_by_fee": {},
            "transition_inputs": {},
            "transition_outputs": {},
            "futures_output": {},
            "futures_arg": {},
            "future_arguments": {},
        }
        ct_ids = [row["confirmed_transaction_id"] for row in confirmed_transactions]
        deploy_pairs = sorted({
            (row["transaction_deploy_id"], row["edition"])
            for row in confirmed_transactions
            if row["transaction_deploy_id"] is not None and row["edition"] is not None
        })
        program_pairs = sorted({
            (row["program_id"], row["edition"])
            for row in confirmed_transactions
            if row["program_id"] is not None and row["edition"] is not None
        })
        execute_ids = sorted({
            row["transaction_execute_id"]
            for row in confirmed_transactions
            if row["transaction_execute_id"] is not None
        })
        fee_ids = sorted({
            row["fee_id"]
            for row in confirmed_transactions
            if row["fee_id"] is not None
        })
        async with conn.cursor() as cur:
            if ct_ids:
                await cur.execute(
                    """
                    SELECT fo.confirmed_transaction_id AS confirmed_transaction_id,
                           fo.type::text AS type,
                           fo."index" AS "index",
                           COALESCE(fim.mapping_id, fikv.mapping_id, fukv.mapping_id,
                                    frkv.mapping_id, frm.mapping_id, frp.mapping_id) AS mapping_id,
                           COALESCE(fikv.key_id, fukv.key_id, frkv.key_id) AS key_id,
                           COALESCE(fikv.value_id, fukv.value_id) AS value_id
                    FROM finalize_operation fo
                    JOIN confirmed_transaction ct ON ct.id = fo.confirmed_transaction_id
                    LEFT JOIN finalize_operation_initialize_mapping fim ON fim.finalize_operation_id = fo.id
                    LEFT JOIN finalize_operation_insert_kv fikv ON fikv.finalize_operation_id = fo.id
                    LEFT JOIN finalize_operation_update_kv fukv ON fukv.finalize_operation_id = fo.id
                    LEFT JOIN finalize_operation_remove_kv frkv ON frkv.finalize_operation_id = fo.id
                    LEFT JOIN finalize_operation_remove_mapping frm ON frm.finalize_operation_id = fo.id
                    LEFT JOIN finalize_operation_replace_mapping frp ON frp.finalize_operation_id = fo.id
                    WHERE ct.block_id = %s
                    ORDER BY fo.id
                    """,
                    (block_id,)
                )
                for row in await cur.fetchall():
                    context["finalize_operations"].setdefault(row["confirmed_transaction_id"], []).append(row)

            if deploy_pairs or program_pairs:
                await cur.execute(
                    """
                    SELECT transaction_deploy_id, edition, program_id, raw_data, owner, signature, checksum
                    FROM program
                    WHERE (transaction_deploy_id, edition) IN (SELECT * FROM unnest(%s::int[], %s::int[]))
                       OR (program_id, edition) IN (SELECT * FROM unnest(%s::text[], %s::int[]))
                    ORDER BY id
                    """,
                    (
                        [pair[0] for pair in deploy_pairs],
                        [pair[1] for pair in deploy_pairs],
                        [pair[0] for pair in program_pairs],
                        [pair[1] for pair in program_pairs],
                    )
                )
                for row in await cur.fetchall():
                    if row["transaction_deploy_id"] is not None:
                        context["programs_by_deploy"].setdefault((row["transaction_deploy_id"], row["edition"]), row)
                    context["programs_by_program"].setdefault((row["program_id"], row["edition"]), row)

            if execute_ids:
                await cur.execute(
                    "SELECT * FROM transition WHERE transaction_execute_id = ANY(%s) ORDER BY id",
                    (execute_ids,)
                )
                for row in await cur.fetchall():
                    context["transitions_by_execute"].setdefault(row["transaction_execute_id"], []).append(row)

            if fee_ids:
                await cur.execute(
                    "SELECT * FROM transition WHERE fee_id = ANY(%s) ORDER BY id",
                    (fee_ids,)
                )
                for row in await cur.fetchall():
                    if row["fee_id"] not in context["transitions_by_fee"]:
                        context["transitions_by_fee"][row["fee_id"]] = row

            transition_ids = sorted({
                row["id"]
                for rows in context["transitions_by_execute"].values()
                for row in rows
            } | {row["id"] for row in context["transitions_by_fee"].values()})

            if transition_ids:
                await cur.execute(
                    """
                    SELECT ti.transition_id AS transition_id,
                           ti.type::text AS type,
                           ti."index" AS "index",
                           tipub.plaintext_hash AS plaintext_hash,
                           tipub.plaintext AS plaintext,
                           tipriv.ciphertext_hash AS ciphertext_hash,
                           tipriv.ciphertext AS ciphertext,
                           COALESCE(tir.serial_number, tirwd.serial_number) AS serial_number,
                           COALESCE(tir.tag, tirwd.tag) AS tag,
                           tier.commitment AS commitment,
                           tidr.input_hash AS input_hash,
                           COALESCE(tirwd.dynamic_id, tierwd.dynamic_id) AS dynamic_id,
                           tierwd.external_hash AS external_hash
                    FROM transition_input ti
                    LEFT JOIN transition_input_public tipub ON tipub.transition_input_id = ti.id
                    LEFT JOIN transition_input_private tipriv ON tipriv.transition_input_id = ti.id
                    LEFT JOIN transition_input_record tir ON tir.transition_input_id = ti.id
                    LEFT JOIN transition_input_external_record tier ON tier.transition_input_id = ti.id
                    LEFT JOIN transition_input_dynamic_record tidr ON tidr.transition_input_id = ti.id
                    LEFT JOIN transition_input_record_with_dynamic_id tirwd ON tirwd.transition_input_id = ti.id
                    LEFT JOIN transition_input_external_record_with_dynamic_id tierwd ON tierwd.transition_input_id = ti.id
                    WHERE ti.transition_id = ANY(%s)
                    ORDER BY ti.transition_id, ti.id
                    """,
                    (transition_ids,)
                )
                for row in await cur.fetchall():
                    context["transition_inputs"].setdefault(row["transition_id"], []).append(row)

                await cur.execute(
                    """
                    SELECT tout.transition_id AS transition_id,
                           tout.type::text AS type,
                           tout."index" AS "index",
                           topub.plaintext_hash AS plaintext_hash,
                           topub.plaintext AS plaintext,
                           topriv.ciphertext_hash AS ciphertext_hash,
                           topriv.ciphertext AS ciphertext,
                           tor.commitment AS record_commitment,
                           tor.checksum AS checksum,
                           tor.record_ciphertext AS record_ciphertext,
                           tor.sender_ciphertext AS sender_ciphertext,
                           toer.commitment AS external_record_commitment,
                           tof.id AS future_id,
                           tof.future_hash AS future_hash,
                           todr.commitment AS dynamic_commitment,
                           torwd.commitment AS dynamic_record_commitment,
                           torwd.checksum AS dynamic_record_checksum,
                           torwd.record_ciphertext AS dynamic_record_ciphertext,
                           torwd.sender_ciphertext AS dynamic_record_sender_ciphertext,
                           torwd.dynamic_id AS dynamic_record_dynamic_id,
                           toerwd.external_hash AS external_dynamic_hash,
                           toerwd.dynamic_id AS external_dynamic_id
                    FROM transition_output tout
                    LEFT JOIN transition_output_public topub ON topub.transition_output_id = tout.id
                    LEFT JOIN transition_output_private topriv ON topriv.transition_output_id = tout.id
                    LEFT JOIN transition_output_record tor ON tor.transition_output_id = tout.id
                    LEFT JOIN transition_output_external_record toer ON toer.transition_output_id = tout.id
                    LEFT JOIN transition_output_future tof ON tof.transition_output_id = tout.id
                    LEFT JOIN transition_output_dynamic_record todr ON todr.transition_output_id = tout.id
                    LEFT JOIN transition_output_record_with_dynamic_id torwd ON torwd.transition_output_id = tout.id
                    LEFT JOIN transition_output_external_record_with_dynamic_id toerwd ON toerwd.transition_output_id = tout.id
                    WHERE tout.transition_id = ANY(%s)
                    ORDER BY tout.transition_id, tout.id
                    """,
                    (transition_ids,)
                )
                for row in await cur.fetchall():
                    context["transition_outputs"].setdefault(row["transition_id"], []).append(row)

            output_future_ids = sorted({
                output["future_id"]
                for outputs in context["transition_outputs"].values()
                for output in outputs
                if output["type"] == TransitionOutput.Type.Future.name and output["future_id"] is not None
            })

            if output_future_ids:
                await cur.execute(
                    "SELECT id, type::text AS type, transition_output_future_id, future_argument_id, "
                    "program_id, function_name FROM future WHERE type = 'Output' AND "
                    "transition_output_future_id = ANY(%s) ORDER BY id",
                    (output_future_ids,)
                )
                output_futures = await cur.fetchall()
                for row in output_futures:
                    if row["transition_output_future_id"] not in context["futures_output"]:
                        context["futures_output"][row["transition_output_future_id"]] = row
                processed_future_ids: set[int] = set()
                pending_future_ids = [row["id"] for row in output_futures if row["id"] not in processed_future_ids]
                while pending_future_ids:
                    processed_future_ids.update(pending_future_ids)
                    await cur.execute(
                        "SELECT id, future_id, type::text AS type, data FROM future_argument "
                        "WHERE future_id = ANY(%s) ORDER BY id",
                        (pending_future_ids,)
                    )
                    argument_rows = await cur.fetchall()
                    argument_future_ids: set[int] = set()
                    for row in argument_rows:
                        context["future_arguments"].setdefault(row["future_id"], []).append(row)
                        if row["type"] == "Future":
                            argument_future_ids.add(row["id"])
                    if not argument_future_ids:
                        break
                    await cur.execute(
                        "SELECT id, type::text AS type, transition_output_future_id, future_argument_id, "
                        "program_id, function_name FROM future WHERE type = 'Argument' AND "
                        "future_argument_id = ANY(%s) ORDER BY id",
                        (sorted(argument_future_ids),)
                    )
                    next_futures = await cur.fetchall()
                    for row in next_futures:
                        if row["future_argument_id"] not in context["futures_arg"]:
                            context["futures_arg"][row["future_argument_id"]] = row
                    pending_future_ids = [
                        row["id"] for row in next_futures if row["id"] not in processed_future_ids
                    ]
        return context

    @staticmethod
    @profile  # pyright: ignore [reportUntypedFunctionDecorator]
    async def _get_full_block(block: dict[str, Any], conn: psycopg.AsyncConnection[DictRow]):
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT ct.id AS confirmed_transaction_id,
                       ct.type::text AS confirmed_transaction_type,
                       ct."index" AS "index",
                       ct.reject_reason AS reject_reason,
                       t.transaction_id AS transaction_id,
                       t.type::text AS transaction_type,
                       td.id AS transaction_deploy_id,
                       td.edition AS edition,
                       td.verifying_keys AS verifying_keys,
                       td.program_id AS program_id,
                       td.owner AS owner,
                       te.id AS transaction_execute_id,
                       te.global_state_root AS global_state_root,
                       te.commitments_root AS commitments_root,
                       te.proof AS proof,
                       f.id AS fee_id,
                       f.global_state_root AS fee_global_state_root,
                       f.commitments_root AS fee_commitments_root,
                       f.proof AS fee_proof,
                       f.signature AS fee_signature,
                       f.tvk AS fee_tvk,
                       ti.body AS intent_body,
                       ti."authorization" AS intent_authorization
                FROM confirmed_transaction ct
                JOIN transaction t ON t.confirmed_transaction_id = ct.id
                LEFT JOIN LATERAL (
                    SELECT id, edition, verifying_keys, program_id, owner
                    FROM transaction_deploy
                    WHERE transaction_id = t.id
                    ORDER BY id LIMIT 1
                ) td ON TRUE
                LEFT JOIN LATERAL (
                    SELECT id, global_state_root, commitments_root, proof
                    FROM transaction_execute
                    WHERE transaction_id = t.id
                    ORDER BY id LIMIT 1
                ) te ON TRUE
                LEFT JOIN LATERAL (
                    SELECT id, global_state_root, commitments_root, proof, signature, tvk
                    FROM fee
                    WHERE transaction_id = t.id
                    ORDER BY id LIMIT 1
                ) f ON TRUE
                LEFT JOIN LATERAL (
                    SELECT body, "authorization" FROM transaction_builtin WHERE transaction_id = t.id
                    UNION ALL
                    SELECT body, "authorization" FROM transaction_signed_execution WHERE transaction_id = t.id
                ) ti ON TRUE
                WHERE ct.block_id = %s
                ORDER BY ct."index"
                """,
                (block["id"],)
            )
            confirmed_transactions = await cur.fetchall()
            preloaded = await DatabaseBlock._load_block_transaction_context(conn, block["id"], confirmed_transactions)
            ctxs: list[ConfirmedTransaction] = []
            for confirmed_transaction in confirmed_transactions:
                ctxs.append(await DatabaseBlock.get_confirmed_transaction_from_dict(conn, confirmed_transaction, preloaded=preloaded))
            await cur.execute("SELECT * FROM ratification WHERE block_id = %s ORDER BY index", (block["id"],))
            ratifications = await cur.fetchall()
            rs: list[Ratify] = []
            for ratification in ratifications:
                match ratification["type"]:
                    case Ratify.Type.Genesis.name:
                        await cur.execute("SELECT * FROM committee_history WHERE height = %s", (0,))
                        committee_history = await cur.fetchone()
                        if committee_history is None:
                            raise RuntimeError("database inconsistent")
                        await cur.execute("SELECT * FROM committee_history_member WHERE committee_id = %s", (committee_history["id"],))
                        committee_history_members = await cur.fetchall()
                        members: list[Tuple[Address, u64, bool_, u8]] = []
                        for committee_history_member in committee_history_members:
                            members.append(Tuple[Address, u64, bool_, u8]((
                                Address.loads(committee_history_member["address"]),
                                u64(committee_history_member["stake"]),
                                bool_(committee_history_member["is_open"]),
                                u8(committee_history_member["commission"]),
                            )))
                        committee = Committee(
                            id_=Field.loads(committee_history["committee_id"]),
                            starting_round=u64(committee_history["starting_round"]),
                            members=Vec[Tuple[Address, u64, bool_, u8], u16](members),
                            total_stake=u64(committee_history["total_stake"]),
                        )
                        await cur.execute("SELECT * FROM ratification_genesis_balance")
                        public_balances = await cur.fetchall()
                        balances: list[Tuple[Address, u64]] = []
                        for public_balance in public_balances:
                            balances.append(Tuple[Address, u64]((Address.loads(public_balance["address"]), u64(public_balance["amount"]))))
                        await cur.execute("SELECT * FROM ratification_genesis_bonded")
                        bonded_balances = await cur.fetchall()
                        bonded: list[Tuple[Address, Address, Address, u64]] = []
                        for bonded_balance in bonded_balances:
                            bonded.append(
                                Tuple[Address, Address, Address, u64]((
                                    Address.loads(bonded_balance["staker"]),
                                    Address.loads(bonded_balance["validator"]),
                                    Address.loads(bonded_balance["withdrawal"]),
                                    u64(bonded_balance["amount"])
                                ))
                            )
                        rs.append(GenesisRatify(
                            committee=committee,
                            public_balances=Vec[Tuple[Address, u64], u16](balances),
                            bonded_balances=Vec[Tuple[Address, Address, Address, u64], u16](bonded),
                        ))
                    case Ratify.Type.BlockReward.name:
                        rs.append(BlockRewardRatify(
                            amount=u64(ratification["amount"]),
                        ))
                    case Ratify.Type.PuzzleReward.name:
                        rs.append(PuzzleRewardRatify(
                            amount=u64(ratification["amount"]),
                        ))
                    case _:
                        raise NotImplementedError

            await cur.execute("SELECT * FROM puzzle_solution WHERE block_id = %s", (block["id"],))
            puzzle_solution = await cur.fetchone()
            if puzzle_solution is not None:
                await cur.execute(
                    "SELECT * FROM solution WHERE puzzle_solution_id = %s ORDER BY id",
                    (puzzle_solution["id"],)
                )
                solutions = await cur.fetchall()
                ss: list[Solution] = []
                for solution in solutions:
                    ss.append(Solution(
                        partial_solution=PartialSolution(
                            solution_id=SolutionID.load(BytesIO(aleo_explorer_rust.solution_to_id(str(solution["epoch_hash"]), str(solution["address"]), int(solution["counter"])))),
                            epoch_hash=BlockHash.loads(solution["epoch_hash"]),
                            address=Address.loads(solution["address"]),
                            counter=u64(solution["counter"]),
                        ),
                        target=u64(solution["target"]),
                    ))
                puzzle_solution = PuzzleSolutions(solutions=Vec[Solution, u8](ss))
            else:
                puzzle_solution = None

            await cur.execute("SELECT * FROM authority WHERE block_id = %s", (block["id"],))
            authority = await cur.fetchone()
            if authority is None:
                raise RuntimeError("database inconsistent")
            if authority["type"] == Authority.Type.Beacon.name:
                auth = BeaconAuthority(
                    signature=Signature.loads(authority["signature"]),
                )
            elif authority["type"] == Authority.Type.Quorum.name:
                await cur.execute(
                    "SELECT * FROM dag_vertex WHERE authority_id = %s ORDER BY index",
                    (authority["id"],)
                )
                dag_vertices = await cur.fetchall()
                certificates: list[BatchCertificate] = []
                for dag_vertex in dag_vertices:
                    # await cur.execute(
                    #     "SELECT * FROM dag_vertex_signature WHERE vertex_id = %s ORDER BY index",
                    #     (dag_vertex["id"],)
                    # )
                    # dag_vertex_signatures = await cur.fetchall()

                    signatures: list[Signature] = []
                    # for signature in dag_vertex_signatures:
                    #     signatures.append(Signature.loads(signature["signature"]))

                    # await cur.execute(
                    #     "SELECT previous_vertex_id FROM dag_vertex_adjacency WHERE vertex_id = %s ORDER BY index",
                    #     (dag_vertex["id"],)
                    # )
                    # previous_ids = [x["previous_vertex_id"] for x in await cur.fetchall()]

                    # TODO: use batch id after next reset - do we still want to keep this? would be way too expensive
                    # await cur.execute(
                    #     "SELECT batch_certificate_id FROM dag_vertex v "
                    #     "JOIN UNNEST(%s) WITH ORDINALITY q(id, ord) ON q.id = v.id "
                    #     "ORDER BY ord",
                    #     (previous_ids,)
                    # )
                    # previous_cert_ids = [x["batch_certificate_id"] for x in await cur.fetchall()]
                    previous_cert_ids: list[str] = []

                    await cur.execute(
                        "SELECT * FROM dag_vertex_transmission_id WHERE vertex_id = %s ORDER BY index",
                        (dag_vertex["id"],)
                    )
                    tids: list[TransmissionID] = []
                    for tid in await cur.fetchall():
                        if tid["type"] == TransmissionID.Type.Ratification:
                            tids.append(RatificationTransmissionID())
                        elif tid["type"] == TransmissionID.Type.Solution:
                            tids.append(SolutionTransmissionID(id_=SolutionID.loads(tid["commitment"]), checksum=u128()))
                        elif tid["type"] == TransmissionID.Type.Transaction:
                            tids.append(TransactionTransmissionID(id_=TransactionID.loads(tid["transaction_id"]), checksum=u128()))

                    certificates.append(
                        BatchCertificate(
                            batch_header=BatchHeader(
                                batch_id=Field.loads(dag_vertex["batch_id"]),
                                author=Address.loads(dag_vertex["author"]),
                                round_=u64(dag_vertex["round"]),
                                timestamp=i64(dag_vertex["timestamp"]),
                                committee_id=Field.loads(dag_vertex["committee_id"]),
                                transmission_ids=Vec[TransmissionID, u32](tids),
                                previous_certificate_ids=Vec[Field, u16]([Field.loads(x) for x in previous_cert_ids]),
                                signature=Signature.loads(dag_vertex["author_signature"]),
                            ),
                            signatures=Vec[Signature, u16](signatures),
                        )
                    )
                subdags: dict[u64, Vec[BatchCertificate, u16]] = defaultdict(lambda: Vec[BatchCertificate, u16]([]))
                for certificate in certificates:
                    subdags[certificate.batch_header.round].append(certificate)
                subdag = Subdag(
                    subdag=subdags
                )
                auth = QuorumAuthority(subdag=subdag)
            else:
                raise NotImplementedError

            await cur.execute("SELECT * FROM block_aborted_solution_id WHERE block_id = %s", (block["id"],))
            aborted_solution_ids = await cur.fetchall()
            aborted_solution_ids = [SolutionID.loads(x["solution_id"]) for x in aborted_solution_ids]

            await cur.execute("SELECT * FROM block_aborted_transaction_id WHERE block_id = %s", (block["id"],))
            aborted_transaction_ids = await cur.fetchall()
            aborted_transaction_ids = [TransactionID.loads(x["transaction_id"]) for x in aborted_transaction_ids]

            return Block(
                block_hash=BlockHash.loads(block["block_hash"]),
                previous_hash=BlockHash.loads(block["previous_hash"]),
                header=DatabaseBlock._get_block_header(block),
                authority=auth,
                transactions=Transactions(
                    transactions=Vec[ConfirmedTransaction, u32](ctxs),
                ),
                ratifications=Ratifications(ratifications=Vec[Ratify, u32](rs)),
                solutions=Solutions(solutions=Option[PuzzleSolutions](puzzle_solution)),
                aborted_solution_ids=Vec[SolutionID, u32](aborted_solution_ids),
                aborted_transaction_ids=Vec[TransactionID, u32](aborted_transaction_ids),
            )

    @staticmethod
    async def get_full_block_range(start: int, end: int, conn: psycopg.AsyncConnection[DictRow]):
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT * FROM block WHERE height <= %s AND height > %s ORDER BY height DESC",
                (start, end)
            )
            blocks = await cur.fetchall()
            return [await DatabaseBlock._get_full_block(block, conn) for block in blocks]

    _FAST_BLOCK_COUNT_COLUMNS = (
        "(SELECT COUNT(*) FROM confirmed_transaction ct WHERE ct.block_id = b.id) AS transaction_count, "
        "(SELECT COUNT(*) FROM solution s WHERE s.puzzle_solution_id = "
        "(SELECT ps.id FROM puzzle_solution ps WHERE ps.block_id = b.id LIMIT 1)) AS partial_solution_count"
    )

    @staticmethod
    async def _get_fast_block_range(start: int, end: int, conn: psycopg.AsyncConnection[DictRow]) -> list[dict[str, Any]]:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT b.*, " + DatabaseBlock._FAST_BLOCK_COUNT_COLUMNS +
                " FROM block b WHERE b.height <= %s AND b.height > %s ORDER BY b.height DESC",
                (start, end)
            )
            return await cur.fetchall()

    async def get_latest_height(self) -> Optional[int]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT height FROM block ORDER BY height DESC LIMIT 1")
                    result = await cur.fetchone()
                    if result is None:
                        return None
                    return result["height"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_latest_block_timestamp(self) -> int:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT timestamp FROM block ORDER BY height DESC LIMIT 1")
                    result = await cur.fetchone()
                    if result is None:
                        raise RuntimeError("no blocks in database")
                    return result["timestamp"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise


    async def get_latest_block(self) -> Block:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT * FROM block ORDER BY height DESC LIMIT 1")
                    block = await cur.fetchone()
                    if block is None:
                        raise RuntimeError("no blocks in database")
                    return await self._get_full_block(block, conn)
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_latest_block_summary(self) -> dict[str, Any]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT height, timestamp, proof_target, coinbase_target FROM block ORDER BY height DESC LIMIT 1")
                    result = await cur.fetchone()
                    if result is None:
                        raise RuntimeError("no blocks in database")
                    return result
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_latest_coinbase_target(self) -> int:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT coinbase_target FROM block ORDER BY height DESC LIMIT 1")
                    result = await cur.fetchone()
                    if result is None:
                        raise RuntimeError("no blocks in database")
                    return result["coinbase_target"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_latest_cumulative_proof_target(self) -> int:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT cumulative_proof_target FROM block ORDER BY height DESC LIMIT 1")
                    result = await cur.fetchone()
                    if result is None:
                        raise RuntimeError("no blocks in database")
                    return result["cumulative_proof_target"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_timestamp_by_height(self, height: int) -> Optional[int]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT timestamp FROM block WHERE height = %s", (height,))
                    result = await cur.fetchone()
                    if result is None:
                        return None
                    return result["timestamp"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_by_height(self, height: int) -> Block | None:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT * FROM block WHERE height = %s", (height,))
                    block = await cur.fetchone()
                    if block is None:
                        return None
                    return await self._get_full_block(block, conn)
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_before_timestamp(self, timestamp: int) -> Optional[tuple[int, int]]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT height, timestamp FROM block WHERE timestamp < %s ORDER BY timestamp DESC LIMIT 1",
                        (timestamp,)
                    )
                    result = await cur.fetchone()
                    if result is None:
                        return None
                    return result["height"], result["timestamp"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_hash_by_height(self, height: int):
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT * FROM block WHERE height = %s", (height,))
                    block = await cur.fetchone()
                    if block is None:
                        return None
                    return BlockHash.loads(block["block_hash"])
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_header_by_height(self, height: int):
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT * FROM block WHERE height = %s", (height,))
                    block = await cur.fetchone()
                    if block is None:
                        return None
                    return self._get_block_header(block)
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_by_hash(self, block_hash: BlockHash | str) -> Block | None:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT * FROM block WHERE block_hash = %s", (str(block_hash),))
                    block = await cur.fetchone()
                    if block is None:
                        return None
                    return await self._get_full_block(block, conn)
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_header_by_hash(self, block_hash: BlockHash) -> BlockHeader | None:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute("SELECT * FROM block WHERE block_hash = %s", (str(block_hash),))
                    block = await cur.fetchone()
                    if block is None:
                        return None
                    return self._get_block_header(block)
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_recent_blocks_fast(self, limit: int = 30) -> list[dict[str, Any]]:
        async with self.pool.connection() as conn:
            try:
                async with conn.cursor() as cur:
                    await cur.execute(
                        "WITH latest AS (SELECT height FROM block ORDER BY height DESC LIMIT 1) "
                        "SELECT b.*, " + DatabaseBlock._FAST_BLOCK_COUNT_COLUMNS +
                        " FROM block b, latest WHERE b.height <= latest.height AND b.height > latest.height - %s "
                        "ORDER BY b.height DESC",
                        (limit,)
                    )
                    blocks = await cur.fetchall()
                    if blocks:
                        return blocks
                    if limit > 0:
                        raise RuntimeError("no blocks in database")
                    await cur.execute("SELECT height FROM block ORDER BY height DESC LIMIT 1")
                    if await cur.fetchone() is None:
                        raise RuntimeError("no blocks in database")
                    return []
            except Exception as e:
                await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                raise

    async def get_blocks_range(self, start: int, end: int):
        async with self.pool.connection() as conn:
            try:
                return await DatabaseBlock.get_full_block_range(start, end, conn)
            except Exception as e:
                await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                raise

    async def get_blocks_range_fast(self, start: int, end: int):
        async with self.pool.connection() as conn:
            try:
                return await DatabaseBlock._get_fast_block_range(start, end, conn)
            except Exception as e:
                await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                raise

    async def get_block_coinbase_reward_by_height(self, height: int) -> Optional[int]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT coinbase_reward FROM block WHERE height = %s", (height,)
                    )
                    if (res := await cur.fetchone()) is None:
                        return None
                    return res["coinbase_reward"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_block_target_sum_by_height(self, height: int) -> int:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT target_sum FROM puzzle_solution ps "
                        "JOIN block b on ps.block_id = b.id "
                        "WHERE height = %s ",
                        (height,)
                    )
                    if (res := await cur.fetchone()) is None:
                        return 0
                    return res["target_sum"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_total_supply_at_height(self, height: int) -> int:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT total_supply FROM block WHERE height = %s", (height,)
                    )
                    if (res := await cur.fetchone()) is None:
                        return 0
                    return res["total_supply"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_transaction_aborted_height(self, transaction_id: str) -> Optional[int]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT height FROM block_aborted_transaction_id bt "
                        "JOIN block b on bt.block_id = b.id "
                        "WHERE transaction_id = %s",
                        (transaction_id,)
                    )
                    if (res := await cur.fetchone()) is None:
                        return None
                    return res["height"]
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise

    async def get_transaction_context_from_transition_id(self, transition_id: str) -> Optional[dict[str, Any]]:
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "SELECT t.transaction_id, b.height, ct.index FROM transition ts "
                        "JOIN transaction_execute te on ts.transaction_execute_id = te.id "
                        "JOIN transaction t on te.transaction_id = t.id "
                        "LEFT JOIN confirmed_transaction ct on t.confirmed_transaction_id = ct.id "
                        "LEFT JOIN block b on ct.block_id = b.id "
                        "WHERE ts.transition_id = %s",
                        (transition_id,)
                    )
                    if (res := await cur.fetchone()) is None:
                        await cur.execute(
                            "SELECT t.transaction_id, b.height, ct.index FROM transition ts "
                            "JOIN fee f on ts.fee_id = f.id "
                            "JOIN transaction t on f.transaction_id = t.id "
                            "LEFT JOIN confirmed_transaction ct on t.confirmed_transaction_id = ct.id "
                            "LEFT JOIN block b on ct.block_id = b.id "
                            "WHERE ts.transition_id = %s",
                            (transition_id,)
                        )
                        if (res := await cur.fetchone()) is None:
                            return None
                    return res
                except Exception as e:
                    await self.message_callback(ExplorerMessage(ExplorerMessage.Type.DatabaseError, e))
                    raise