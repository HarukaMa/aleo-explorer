import re
from io import BytesIO
from typing import Optional

from starlette.requests import Request
from starlette.responses import JSONResponse

from aleo_types import Program, Value, LiteralPlaintextType, LiteralPlaintext, \
    Identifier, Literal, StructPlaintextType, StructPlaintext
from aleo_types.cached import cached_get_key_id
from api.utils import async_check_sync, use_program_cache, parse_history_params
from db import Database
from util.cache import Cache


@async_check_sync
@use_program_cache
async def mapping_route(request: Request, program_cache: dict[str, dict[int, Program]]):
    db: Database = request.app.state.db
    version = request.path_params["version"]
    program_id = request.path_params["program_id"]
    mapping = request.path_params["mapping"]
    key = request.path_params["key"]
    height = request.query_params.get("height")
    time_str = request.query_params.get("time")

    if (height or time_str) and version < 3:
        return JSONResponse({"error": "This endpoint does not support height or time parameter in this version"}, status_code=400)

    latest_edition = await db.get_program_latest_edition(program_id)
    if latest_edition is None:
        return JSONResponse({"error": "Program not found"}, status_code=404)
    try:
        program = program_cache[program_id][latest_edition]
    except KeyError:
        program = await db.get_program(program_id, latest_edition)
        if not program:
            return JSONResponse({"error": "Program not found"}, status_code=404)
        program = Program.load(BytesIO(program))
        if program_id in program_cache:
            program_cache[program_id][latest_edition] = program
        else:
            program_cache[program_id] = {latest_edition: program}
    if mapping not in program.mappings:
        return JSONResponse({"error": "Mapping not found"}, status_code=404)
    map_key_type = program.mappings[mapping].key.plaintext_type
    if isinstance(map_key_type, LiteralPlaintextType):
        primitive_type = map_key_type.literal_type.primitive_type
        if primitive_type is Identifier:
            if key.startswith("'") and key.endswith("'"):
                key = key[1:-1]
            if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,30}", key):
                return JSONResponse({"error": "Invalid key"}, status_code=400)
        try:
            key = primitive_type.loads(key)
        except Exception:
            return JSONResponse({"error": "Invalid key"}, status_code=400)
        key = LiteralPlaintext(literal=Literal(type_=Literal.reverse_primitive_type_map[primitive_type], primitive=key))
    elif isinstance(map_key_type, StructPlaintextType):
        structs = program.structs
        struct_type = structs[map_key_type.struct]
        try:
            value = StructPlaintext.loads(key, struct_type, structs)
        except Exception as e:
            return JSONResponse({"error": f"Invalid struct key: {e} (experimental feature, if you believe this is an error please submit a feedback)"}, status_code=400)
        key = value
    else:
        return JSONResponse({"error": "Unknown key type"}, status_code=500)
    try:
        key_id = cached_get_key_id(program_id, mapping, key.dump())
    except (ValueError, OverflowError):
        return JSONResponse({"error": "Invalid key"}, status_code=400)


    if height or time_str:
        parse_result = await parse_history_params(db, height, time_str)
        if isinstance(parse_result, JSONResponse):
            return parse_result
        height, block_timestamp = parse_result
        value_bytes, data_height = await db.get_mapping_value_at_height(program_id, mapping, key_id, height)

    else:
        value_bytes = await db.get_mapping_value(program_id, mapping, key_id)
        height = await db.get_latest_height()
        block_timestamp = await db.get_latest_block_timestamp()
        data_height = height

    if value_bytes is None:
        value = None
    else:
        value = Value.load(BytesIO(value_bytes))

    if version < 3:
        return JSONResponse(str(value))

    if data_height is not None and data_height != height:
        block_timestamp = await db.get_block_timestamp_by_height(data_height)
        if block_timestamp is None:
            return JSONResponse({"error": "Internal error: block missing"}, status_code=500)
        height = data_height
    return JSONResponse({
        "height": height,
        "timestamp": block_timestamp,
        "value": None if value is None else str(value),
    })

@async_check_sync
@use_program_cache
async def mapping_list_route(request: Request, program_cache: dict[str, dict[int, Program]]):
    db: Database = request.app.state.db
    _ = request.path_params["version"]
    program_id = request.path_params["program_id"]
    latest_edition = await db.get_program_latest_edition(program_id)
    if latest_edition is None:
        return JSONResponse({"error": "Program not found"}, status_code=404)
    try:
        program = program_cache[program_id][latest_edition]
    except KeyError:
        program = await db.get_program(program_id, latest_edition)
        if not program:
            return JSONResponse({"error": "Program not found"}, status_code=404)
        program = Program.load(BytesIO(program))
        if program_id in program_cache:
            program_cache[program_id][latest_edition] = program
        else:
            program_cache[program_id] = {latest_edition: program}
    mappings = program.mappings
    return JSONResponse(list(map(str, mappings.keys())))

@async_check_sync
@use_program_cache
async def mapping_value_list_route(request: Request, program_cache: dict[str, dict[int, Program]]):
    db: Database = request.app.state.db
    version = request.path_params["version"]
    program_id = request.path_params["program_id"]
    mapping = request.path_params["mapping"]
    latest_edition = await db.get_program_latest_edition(program_id)
    if latest_edition is None:
        return JSONResponse({"error": "Program not found"}, status_code=404)
    try:
        program = program_cache[program_id][latest_edition]
    except KeyError:
        program = await db.get_program(program_id, latest_edition)
        if not program:
            return JSONResponse({"error": "Program not found"}, status_code=404)
        program = Program.load(BytesIO(program))
        if program_id in program_cache:
            program_cache[program_id][latest_edition] = program
        else:
            program_cache[program_id] = {latest_edition: program}
    mappings = program.mappings
    if mapping not in mappings:
        return JSONResponse({"error": "Mapping not found"}, status_code=404)

    if version <= 1:
        mapping_data = await db.get_mapping_key_value(program_id, mapping, 101, 0)
        if len(mapping_data[0]) > 100:
            return JSONResponse(
                {"error": "Mapping has more than 100 values, use version 2 or newer for pagination"},
                status_code=400,
            )
        res_0: dict[str, dict[str, str]] = {}
        for key_id, item in mapping_data[0].items():
            res_0[str(key_id)] = {
                "key": str(item["key"]),
                "value": str(item["value"]),
            }
        return JSONResponse(res_0)

    elif version >= 3:
        count = int(request.query_params.get("count", 50))
        if count > 100:
            count = 100
        height_param = request.query_params.get("height")
        time_param = request.query_params.get("time")
        cursor_param = request.query_params.get("cursor", "")
        cursor_key: Optional[str] = None
        if cursor_param and cursor_param != "0":
            parts = cursor_param.split(":", 1)
            if len(parts) != 2:
                return JSONResponse({"error": "Invalid cursor"}, status_code=400)
            try:
                cursor_height = int(parts[0])
            except ValueError:
                return JSONResponse({"error": "Invalid cursor"}, status_code=400)
            if not parts[1]:
                return JSONResponse({"error": "Invalid cursor"}, status_code=400)
            cursor_key = parts[1]
            if height_param is not None or time_param is not None:
                parse_result = await parse_history_params(db, height_param, time_param)
                if isinstance(parse_result, JSONResponse):
                    return parse_result
                height, block_timestamp = parse_result
                if height != cursor_height:
                    return JSONResponse({"error": "Cursor does not match requested height"}, status_code=400)
            else:
                height = cursor_height
                block_timestamp = await db.get_block_timestamp_by_height(height)
                if block_timestamp is None:
                    return JSONResponse({"error": "Invalid cursor"}, status_code=400)
        else:
            parse_result = await parse_history_params(db, height_param, time_param)
            if isinstance(parse_result, JSONResponse):
                return parse_result
            height, block_timestamp = parse_result

        view_height = height
        mapping_data = await db.get_mapping_key_value_at_height(program_id, mapping, view_height, count, cursor_key)
        if mapping_data[2] is not None and mapping_data[2] != height:
            block_timestamp = await db.get_block_timestamp_by_height(mapping_data[2])
            if block_timestamp is None:
                return JSONResponse({"error": "Internal error: block missing"}, status_code=500)
            height = mapping_data[2]
        res: list[dict[str, str]] = []
        for key_id, item in mapping_data[0].items():
            res.append({
                "key": str(item["key"]),
                "value": str(item["value"]),
            })
        return JSONResponse({
            "result": res,
            "cursor": f"{view_height}:{mapping_data[1]}" if mapping_data[1] else 0,
            "height": height,
            "timestamp": block_timestamp,
        })

    else:
        count = int(request.query_params.get("count", 50))
        if count > 100:
            count = 100
        cursor = int(request.query_params.get("cursor", 0))
        mapping_data = await db.get_mapping_key_value(program_id, mapping, count, cursor)
        res: list[dict[str, str]] = []
        for key_id, item in mapping_data[0].items():
            res.append({
                "key": str(item["key"]),
                "value": str(item["value"]),
            })

        return JSONResponse({"result": res, "cursor": mapping_data[1]})

@async_check_sync
@use_program_cache
async def mapping_key_count_route(request: Request, program_cache: dict[str, dict[int, Program]]):
    db: Database = request.app.state.db
    version = request.path_params["version"]
    if version <= 1:
        return JSONResponse({"error": "This endpoint is not supported in this version"}, status_code=400)
    program_id = request.path_params["program_id"]
    mapping = request.path_params["mapping"]
    latest_edition = await db.get_program_latest_edition(program_id)
    if latest_edition is None:
        return JSONResponse({"error": "Program not found"}, status_code=404)
    try:
        program = program_cache[program_id][latest_edition]
    except KeyError:
        program = await db.get_program(program_id, latest_edition)
        if not program:
            return JSONResponse({"error": "Program not found"}, status_code=404)
        program = Program.load(BytesIO(program))
        if program_id in program_cache:
            program_cache[program_id][latest_edition] = program
        else:
            program_cache[program_id] = {latest_edition: program}
    mappings = program.mappings
    if mapping not in mappings:
        return JSONResponse({"error": "Mapping not found"}, status_code=404)
    cache: Cache[tuple[str, str], int] = request.app.state.mapping_key_count_cache
    cache_key = (program_id, mapping)
    try:
        key_count = cache[cache_key]
    except KeyError:
        key_count = await db.get_mapping_key_count(program_id, mapping)
        cache[cache_key] = key_count
    return JSONResponse(key_count)