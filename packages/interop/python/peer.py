"""Reads and writes the cases of serialization_others.ts with Apache's library.

Each line of the input is a case as JSON. Each line of the output has what went
wrong with reading it, or null, and files that have its values.
"""

import base64
import io
import json
import struct
import sys

import avro.datafile
import avro.errors
import avro.io
import avro.schema


def is_same(schema, expected, value, names):
    """Whether a value is the one that generate.ts describes."""
    if isinstance(schema, str) and schema in names:
        schema = names[schema]
    if isinstance(schema, list):
        index, inner = expected
        return is_same(schema[index], inner, value, names)
    kind = schema if isinstance(schema, str) else schema["type"]
    if kind == "null":
        return value is None
    if kind == "boolean":
        return value is expected
    if kind in ("int", "long"):
        return type(value) is int and value == int(expected)
    if kind in ("float", "double"):
        if value != value:
            return expected in ("7fc00000", "7ff8000000000000")
        pattern = ">f" if kind == "float" else ">d"
        return struct.pack(pattern, value).hex() == expected
    if kind in ("bytes", "fixed"):
        return value.hex() == expected
    if kind == "array":
        return len(value) == len(expected) and all(
            is_same(schema["items"], a, b, names) for a, b in zip(expected, value)
        )
    if kind == "map":
        return len(value) == len(expected) and all(
            key in value and is_same(schema["values"], item, value[key], names)
            for key, item in expected
        )
    if kind == "record":
        return all(
            is_same(field["type"], item, value[field["name"]], names)
            for field, item in zip(schema["fields"], expected)
        )
    return value == expected


def check(case, values):
    """Raises an error if these are not the values of the case."""
    if len(values) != len(case["values"]):
        raise ValueError(f"{len(values)} values")
    for expected, value in zip(case["values"], values):
        if not is_same(case["schema"], expected, value, case["names"]):
            raise ValueError(f"another value: {value!r}"[:300])


def read_value(schema, data):
    stream = io.BytesIO(bytes.fromhex(data))
    value = avro.io.DatumReader(schema).read(avro.io.BinaryDecoder(stream))
    if stream.read():
        raise ValueError("data after the value")
    return value


def write_value(schema, value):
    stream = io.BytesIO()
    avro.io.DatumWriter(schema).write(value, avro.io.BinaryEncoder(stream))
    return stream.getvalue().hex()


def read_file(data):
    with avro.datafile.DataFileReader(io.BytesIO(data), avro.io.DatumReader()) as file:
        return list(file)


def write_file(schema, values, codec):
    stream = io.BytesIO()
    writer = avro.datafile.DataFileWriter(stream, avro.io.DatumWriter(), schema, codec)
    for value in values:
        writer.append(value)
    writer.flush()
    return stream.getvalue()


def attempt(action):
    """Returns the error of an action, or None."""
    try:
        action()
    except Exception as error:
        return f"{type(error).__name__}: {error}"[:300]
    return None


def has_union(schema):
    if isinstance(schema, dict):
        parts = [schema.get(key) for key in ("type", "items", "values")]
        parts += [field["type"] for field in schema.get("fields", [])]
        return any(has_union(part) for part in parts)
    return isinstance(schema, list)


def can_write(schema, values, encoded):
    """Whether it writes the same bytes.

    For a union it takes the first branch that a value seems to fit. That can be
    another one than it was, or one that it then cannot write, such as float for
    a large double.
    """
    try:
        return [write_value(schema, value) for value in values] == encoded
    except (avro.errors.AvroTypeException, OverflowError):
        return False


def run(case):
    schema = avro.schema.parse(json.dumps(case["schema"]))
    values = []

    def read():
        values.extend(read_value(schema, data) for data in case["encoded"])
        check(case, values)

    result = {"values": attempt(read), "files": {}, "writes": {}, "written": {}}
    if has_union(case["schema"]) and not can_write(schema, values, case["encoded"]):
        result["written"] = None
    for codec in ("null", "deflate"):
        data = base64.b64decode(case["files"][codec])
        result["files"][codec] = attempt(lambda: check(case, read_file(data)))
        if result["written"] is None:
            continue

        def write():
            written = write_file(schema, values, codec)
            result["written"][codec] = base64.b64encode(written).decode()

        result["writes"][codec] = attempt(write)
    return result


for line in sys.stdin:
    try:
        output = run(json.loads(line))
    except Exception as error:
        output = {"error": f"{type(error).__name__}: {error}"[:300]}
    print(json.dumps(output), flush=True)
