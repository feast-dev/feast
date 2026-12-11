import struct
import warnings
from typing import Iterator, List, Sequence, Tuple, Union

from google.protobuf.internal.containers import RepeatedScalarFieldContainer

from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.protos.feast.types.Value_pb2 import ValueType


def _serialize_val(
    value_type, v: ValueProto, entity_key_serialization_version=3
) -> Tuple[bytes, int]:
    if value_type == "string_val":
        return v.string_val.encode("utf8"), ValueType.STRING
    elif value_type == "bytes_val":
        return v.bytes_val, ValueType.BYTES
    elif value_type == "int32_val":
        return struct.pack("<i", v.int32_val), ValueType.INT32
    elif value_type == "int64_val":
        if 0 <= entity_key_serialization_version <= 1:
            return struct.pack("<l", v.int64_val), ValueType.INT64
        return struct.pack("<q", v.int64_val), ValueType.INT64
    elif value_type == "unix_timestamp_val":
        return struct.pack("<q", v.unix_timestamp_val), ValueType.UNIX_TIMESTAMP
    elif value_type == "uuid_val":
        return v.uuid_val.encode("utf8"), ValueType.UUID
    elif value_type == "time_uuid_val":
        return v.time_uuid_val.encode("utf8"), ValueType.TIME_UUID
    else:
        raise ValueError(f"Value type not supported for feast feature store: {v}")


def _deserialize_value(value_type, value_bytes) -> ValueProto:
    if value_type == ValueType.INT64:
        value = struct.unpack("<q", value_bytes)[0]
        return ValueProto(int64_val=value)
    if value_type == ValueType.INT32:
        value = struct.unpack("<i", value_bytes)[0]
        return ValueProto(int32_val=value)
    elif value_type == ValueType.STRING:
        value = value_bytes.decode("utf-8")
        return ValueProto(string_val=value)
    elif value_type == ValueType.BYTES:
        return ValueProto(bytes_val=value_bytes)
    elif value_type == ValueType.UNIX_TIMESTAMP:
        value = struct.unpack("<q", value_bytes)[0]
        return ValueProto(unix_timestamp_val=value)
    elif value_type == ValueType.UUID:
        return ValueProto(uuid_val=value_bytes.decode("utf-8"))
    elif value_type == ValueType.TIME_UUID:
        return ValueProto(time_uuid_val=value_bytes.decode("utf-8"))
    else:
        raise ValueError(f"Unsupported value type: {value_type}")


def serialize_entity_key_prefix(
    entity_keys: List[str], entity_key_serialization_version: int = 3
) -> bytes:
    """
    Serialize keys to a bytestring, so it can be used to prefix-scan through items stored in the online store
    using serialize_entity_key.

    This encoding is a partial implementation of serialize_entity_key, only operating on the keys of entities,
    and not the values.
    """
    # Fast path optimization for single entity
    if len(entity_keys) == 1:
        sorted_keys = [entity_keys[0]]
    else:
        sorted_keys = sorted(entity_keys)
    output: List[bytes] = []
    if entity_key_serialization_version > 2:
        output.append(struct.pack("<I", len(sorted_keys)))
    for k in sorted_keys:
        k_encoded = k.encode("utf8")
        output.append(struct.pack("<I", ValueType.STRING))
        if entity_key_serialization_version > 2:
            output.append(struct.pack("<I", len(k_encoded)))
        output.append(k_encoded)
    return b"".join(output)


def _parse_v2_values(
    data: bytes, offset: int, num_values: int
) -> Union[List[ValueProto], None]:
    """Parse the value section of a version 2 entity key, or return None if it is not one."""
    values: List[ValueProto] = []
    while offset < len(data):
        if offset + 8 > len(data):
            return None
        value_type, value_length = struct.unpack_from("<II", data, offset)
        offset += 8
        if offset + value_length > len(data):
            return None
        try:
            values.append(
                _deserialize_value(value_type, data[offset : offset + value_length])
            )
        except (ValueError, struct.error):
            return None
        offset += value_length
    return values if len(values) == num_values else None


def _split_entity_key_v2(
    data: bytes,
    offset: int = 0,
    keys: Union[List[str], None] = None,
    expected_keys: Union[Sequence[str], None] = None,
) -> Iterator[Tuple[List[str], List[ValueProto]]]:
    """
    Yield every way a version 2 serialized entity key splits into join keys and values.

    Version 2 stores each join key as a string type tag followed by the raw key bytes
    without a length prefix, so where a key ends can only be told by checking that the
    rest of the buffer parses as that many (type, length, value) triples.

    The v2 bytes can be ambiguous: a one-character join key name followed by the type
    of the next value can itself look like the start of a (type, length) header, so the
    same buffer can be a valid entity key with several join keys and a valid one with
    fewer. When expected_keys (the entity's join keys) is given, only the split with
    exactly those keys is produced.
    """
    keys = keys or []
    if data[offset : offset + 4] != struct.pack("<I", ValueType.STRING):
        return
    start = offset + 4
    for end in range(start, len(data) + 1):
        try:
            key = data[start:end].decode("utf-8")
        except UnicodeDecodeError:
            continue
        if "\x00" in key:
            # join key names never contain NUL, so this is not a version 2 key
            break
        if keys and key < keys[-1]:
            # version 2 writes the keys sorted
            continue
        if expected_keys is not None and (
            len(keys) >= len(expected_keys) or key != expected_keys[len(keys)]
        ):
            continue
        yield from _split_entity_key_v2(data, end, keys + [key], expected_keys)
        if expected_keys is not None and len(keys) + 1 != len(expected_keys):
            continue
        values = _parse_v2_values(data, end, len(keys) + 1)
        if values is not None:
            yield keys + [key], values


def reserialize_entity_v2_key_to_v3(
    serialized_key_v2: bytes,
    join_keys: Union[Sequence[str], None] = None,
) -> bytes:
    """
    Deserialize version 2 entity key and reserialize it to version 3.

    Version 2 has no length prefix on join key names, so some buffers are valid for
    more than one set of join keys (for example one entity with a single key `a`, and
    another with keys `a` and `b`). Pass the entity's join keys to pick the right
    reading; without them, an ambiguous buffer raises instead of guessing.

    Args:
        serialized_key_v2: serialized entity key of version 2
        join_keys: join keys of the entity the key belongs to, in any order

    Returns: bytes of the serialized entity key in version 3

    Raises:
        ValueError: if the bytes are not a version 2 entity key (with these join
            keys), or if they are ambiguous and join_keys was not given
    """
    expected = sorted(join_keys) if join_keys is not None else None
    splits = list(_split_entity_key_v2(serialized_key_v2, expected_keys=expected))
    if not splits:
        raise ValueError("Invalid serialized entity key of version 2")
    if len(splits) > 1:
        raise ValueError(
            "Ambiguous serialized entity key of version 2: it is valid for join keys "
            + " or ".join(str(keys) for keys, _ in splits)
            + ". Pass join_keys to choose."
        )
    keys, values = splits[0]

    return serialize_entity_key(
        EntityKeyProto(join_keys=keys, entity_values=values),
        entity_key_serialization_version=3,
    )


def serialize_entity_key(
    entity_key: EntityKeyProto, entity_key_serialization_version=3
) -> bytes:
    """
    Serialize entity key to a bytestring so it can be used as a lookup key in a hash table.

    We need this encoding to be stable; therefore we cannot just use protobuf serialization
    here since it does not guarantee that two proto messages containing the same data will
    serialize to the same byte string[1].

    [1] https://developers.google.com/protocol-buffers/docs/encoding

    Args:
        entity_key_serialization_version: version of the entity key serialization
        Versions:
        version 3: entity_key size is added to the serialization for deserialization purposes
        entity_key: EntityKeyProto

    Returns: bytes of the serialized entity key
    """
    if entity_key_serialization_version < 3:
        # Not raising the error, keeping it in warning state for reserialization purpose
        # We should remove this after few releases
        warnings.warn(
            "Serialization of entity key with version < 3 is removed. Please use version 3 by setting entity_key_serialization_version=3."
            "To reserializa your online store featrues refer -  https://github.com/feast-dev/feast/blob/master/docs/how-to-guides/entity-reserialization-of-from-v2-to-v3.md"
        )

    sorted_keys: List[str]
    sorted_values: List[ValueProto]
    if not entity_key.join_keys:
        sorted_keys = []
        sorted_values = []
    elif len(entity_key.join_keys) == 1:
        # Fast path: single entity, no sorting needed
        sorted_keys = [entity_key.join_keys[0]]
        sorted_values = [entity_key.entity_values[0]]
    else:
        # Multi-entity: use sorting
        pairs = sorted(zip(entity_key.join_keys, entity_key.entity_values))
        sorted_keys = [k for k, _ in pairs]
        sorted_values = [v for _, v in pairs]

    output: List[bytes] = []

    if entity_key_serialization_version > 2:
        output.append(struct.pack("<I", len(sorted_keys)))

    # Optimize key encoding by pre-encoding all strings
    if sorted_keys:
        encoded_keys = [k.encode("utf8") for k in sorted_keys]
        for i, k_encoded in enumerate(encoded_keys):
            output.append(struct.pack("<I", ValueType.STRING))
            if entity_key_serialization_version > 2:
                output.append(struct.pack("<I", len(k_encoded)))
            output.append(k_encoded)

    for v in sorted_values:
        val_bytes, value_type = _serialize_val(
            v.WhichOneof("val"),
            v,
            entity_key_serialization_version=entity_key_serialization_version,
        )
        output.append(struct.pack("<I", value_type))
        output.append(struct.pack("<I", len(val_bytes)))
        output.append(val_bytes)

    return b"".join(output)


def deserialize_entity_key(
    serialized_entity_key: bytes, entity_key_serialization_version=3
) -> EntityKeyProto:
    """
    Deserialize entity key from a bytestring. This function can only be used with entity_key_serialization_version > 2.
    Args:
        entity_key_serialization_version: version of the entity key serialization
        serialized_entity_key: serialized entity key bytes

    Returns: EntityKeyProto

    """
    if entity_key_serialization_version < 3:
        # Not raising the error, keeping it in warning state for reserialization purpose
        # We should remove this after few releases
        warnings.warn(
            "Deserialization of entity key with version < 3 is removed. Please use version 3 by setting entity_key_serialization_version=3."
            "To reserializa your online store featrues refer -  https://github.com/feast-dev/feast/blob/master/docs/how-to-guides/entity-reserialization-of-from-v2-to-v3.md"
        )
    # Optimized deserialization using memoryview for zero-copy slicing
    buffer = memoryview(serialized_entity_key)
    pos = 0
    keys = []
    values = []

    # Read number of keys
    if len(buffer) < pos + 4:
        raise ValueError(
            "Invalid serialized entity key: insufficient data for key count"
        )
    num_keys = struct.unpack("<I", buffer[pos : pos + 4])[0]
    pos += 4

    # Process all keys uniformly
    for _ in range(num_keys):
        if len(buffer) < pos + 8:  # Need at least 8 bytes for type + length
            raise ValueError(
                "Invalid serialized entity key: insufficient data for key metadata"
            )

        key_type, key_length = struct.unpack("<2I", buffer[pos : pos + 8])
        pos += 8

        if key_type == ValueType.STRING:
            if len(buffer) < pos + key_length:
                raise ValueError(
                    "Invalid serialized entity key: insufficient data for key"
                )
            key = struct.unpack(f"<{key_length}s", buffer[pos : pos + key_length])[0]
            keys.append(key.decode("utf-8").rstrip("\x00"))
            pos += key_length
        else:
            raise ValueError(f"Unsupported key type: {key_type}")

    # Process values with bounds checking
    while pos < len(buffer):
        if len(buffer) < pos + 8:  # Need at least 8 bytes for type + length
            raise ValueError(
                "Invalid serialized entity key: insufficient data for value metadata"
            )

        value_type, value_length = struct.unpack("<2I", buffer[pos : pos + 8])
        pos += 8

        if len(buffer) < pos + value_length:
            raise ValueError(
                "Invalid serialized entity key: insufficient data for value"
            )

        # Zero-copy slice for value bytes
        value_bytes = buffer[pos : pos + value_length].tobytes()
        value = _deserialize_value(value_type, value_bytes)
        values.append(value)
        pos += value_length

    return EntityKeyProto(join_keys=keys, entity_values=values)


def get_list_val_str(val):
    accept_value_types = [
        "float_list_val",
        "double_list_val",
        "int32_list_val",
        "int64_list_val",
    ]
    for accept_type in accept_value_types:
        if val.HasField(accept_type):
            return str(getattr(val, accept_type).val)
    return None


def serialize_f32(
    vector: Union[RepeatedScalarFieldContainer[float], List[float]], vector_length: int
) -> bytes:
    """serializes a list of floats into a compact "raw bytes" format"""
    return struct.pack(f"{vector_length}f", *vector)


def deserialize_f32(byte_vector: bytes, vector_length: int) -> List[float]:
    """deserializes a list of floats from a compact "raw bytes" format"""
    num_floats = vector_length // 4  # 4 bytes per float
    return list(struct.unpack(f"{num_floats}f", byte_vector))
