import difflib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, Iterator, List, Optional

from google.protobuf import text_format
from google.protobuf.descriptor import FieldDescriptor
from google.protobuf.duration_pb2 import Duration
from google.protobuf.message import Message
from google.protobuf.timestamp_pb2 import Timestamp

# Fields that identify an element of a repeated message field, in order of preference.
_KEY_FIELDS = ("name", "feature_view_name")


@dataclass
class PropertyDiff:
    property_name: str
    val_existing: str
    val_declared: str
    # Describes the protobuf field the values come from, used to print enum names.
    field_descriptor: Optional[FieldDescriptor] = None


class TransitionType(Enum):
    UNKNOWN = 0
    CREATE = 1
    DELETE = 2
    UPDATE = 3
    UNCHANGED = 4


@dataclass
class _Change:
    """A single changed value. `old` is None if it was added, `new` is None if it was removed."""

    path: str
    old: Optional[str]
    new: Optional[str]
    # Line by line diff, set instead of `old` and `new` for multiline text
    lines: Optional[List[str]] = None


def property_diff_to_string(property_diff: PropertyDiff) -> str:
    """
    Returns a readable description of a property diff, with one entry per changed value.

    Nested messages, maps and lists are compared element by element, so values that did
    not change are left out. Added values are marked with "+", removed ones with "-" and
    updated ones with "~".
    """
    from colorama import Fore, Style

    def colored(color: str, text: str) -> str:
        return f"{Style.BRIGHT + color}{text}{Style.RESET_ALL}"

    changes = list(
        _diff_values(
            property_diff.property_name,
            property_diff.val_existing,
            property_diff.val_declared,
            property_diff.field_descriptor,
        )
    )
    if not changes:
        # The values are equal, so the field went from unset to its defaults or back
        return f"\t~ {property_diff.property_name}: changed between unset and default values\n"

    log_string = ""
    for change in changes:
        if change.lines is not None:
            log_string += f"\t~ {change.path}:\n"
            for line in change.lines:
                color = {"+": Fore.LIGHTGREEN_EX, "-": Fore.RED}.get(line[0])
                log_string += f"\t\t{colored(color, line) if color else line}\n"
        elif change.old is None:
            log_string += (
                f"\t+ {change.path}: {colored(Fore.LIGHTGREEN_EX, str(change.new))}\n"
            )
        elif change.new is None:
            log_string += f"\t- {change.path}: {colored(Fore.RED, change.old)}\n"
        else:
            log_string += f"\t~ {change.path}: {colored(Fore.YELLOW, change.old)} -> {colored(Fore.LIGHTGREEN_EX, change.new)}\n"
    return log_string


def _is_multiline(value: str) -> bool:
    return "\n" in value.strip("\n")


def _diff_lines(old: str, new: str) -> List[str]:
    lines = list(
        difflib.unified_diff(old.splitlines(), new.splitlines(), lineterm="", n=2)
    )[2:]  # Skip the file name header
    # Only the trailing newline or the line endings differ
    return lines or [f"-{json.dumps(old)}", f"+{json.dumps(new)}"]


def _diff_values(
    path: str, old: Any, new: Any, field: Optional[FieldDescriptor]
) -> Iterator[_Change]:
    if isinstance(old, Message) and isinstance(new, Message):
        yield from _diff_messages(path, old, new)
    elif isinstance(old, Mapping) and isinstance(new, Mapping):
        yield from _diff_maps(path, old, new, field)
    elif _is_repeated(old) and _is_repeated(new):
        yield from _diff_repeated(path, old, new, field)
    elif old != new:
        if (
            isinstance(old, str)
            and isinstance(new, str)
            and (_is_multiline(old) or _is_multiline(new))
        ):
            yield _Change(path, None, None, lines=_diff_lines(old, new))
        else:
            yield _Change(path, _format_value(old, field), _format_value(new, field))


def _diff_messages(path: str, old: Message, new: Message) -> Iterator[_Change]:
    if old == new:
        return
    if type(old) is not type(new) or _is_leaf_message(old):
        yield _Change(path, _format_value(old), _format_value(new))
        return

    for field in old.DESCRIPTOR.fields:
        field_path = f"{path}.{field.name}"
        old_value, new_value = getattr(old, field.name), getattr(new, field.name)
        if field.has_presence and old.HasField(field.name) != new.HasField(field.name):
            if old.HasField(field.name):
                yield _Change(field_path, _format_value(old_value, field), None)
            else:
                yield _Change(field_path, None, _format_value(new_value, field))
        else:
            yield from _diff_values(field_path, old_value, new_value, field)


def _diff_maps(
    path: str, old: Mapping, new: Mapping, field: Optional[FieldDescriptor]
) -> Iterator[_Change]:
    value_field = (
        field.message_type.fields_by_name["value"]
        if field is not None and field.message_type is not None
        else None
    )
    for key in sorted({*old, *new}):
        key_path = f"{path}[{_format_value(key)}]"
        # Protobuf maps insert missing keys when they are accessed, so check first
        if key not in new:
            yield _Change(key_path, _format_value(old[key], value_field), None)
        elif key not in old:
            yield _Change(key_path, None, _format_value(new[key], value_field))
        else:
            yield from _diff_values(key_path, old[key], new[key], value_field)


def _diff_repeated(
    path: str, old: Sequence, new: Sequence, field: Optional[FieldDescriptor]
) -> Iterator[_Change]:
    old_items, new_items = _items_by_key(old), _items_by_key(new)
    if old_items is None or new_items is None:
        yield from _diff_unkeyed(path, old, new, field)
        return

    for key, item in old_items.items():
        item_path = f"{path}[{_format_value(key)}]"
        if key in new_items:
            yield from _diff_values(item_path, item, new_items[key], field)
        else:
            yield _Change(item_path, _format_value(item, field), None)
    for key, item in new_items.items():
        if key not in old_items:
            yield _Change(
                f"{path}[{_format_value(key)}]", None, _format_value(item, field)
            )

    old_order = [key for key in old_items if key in new_items]
    new_order = [key for key in new_items if key in old_items]
    if old_order != new_order:
        yield _Change(
            f"{path} order", _format_value(old_order), _format_value(new_order)
        )


def _diff_unkeyed(
    path: str, old: Sequence, new: Sequence, field: Optional[FieldDescriptor]
) -> Iterator[_Change]:
    removed, added = list(old), []
    for item in new:
        if item in removed:
            removed.remove(item)
        else:
            added.append(item)

    if removed or added:
        for item in removed:
            yield _Change(path, _format_value(item, field), None)
        for item in added:
            yield _Change(path, None, _format_value(item, field))
    elif list(old) != list(new):
        yield _Change(
            f"{path} order", _format_value(old, field), _format_value(new, field)
        )


def _items_by_key(items: Sequence) -> Optional[Dict[str, Message]]:
    """Returns the items by their identifying field, or None if they can't be told apart by it."""
    for key_field in _KEY_FIELDS:
        if all(
            isinstance(item, Message) and key_field in item.DESCRIPTOR.fields_by_name
            for item in items
        ):
            keyed: Dict[str, Message] = {
                getattr(item, key_field): item for item in items
            }
            return keyed if len(keyed) == len(items) and "" not in keyed else None
    return None


def _is_repeated(value: Any) -> bool:
    return isinstance(value, Sequence) and not isinstance(value, (str, bytes))


def _is_leaf_message(message: Message) -> bool:
    """Whether the message is a well-known type that represents a single value."""
    return isinstance(message, (Duration, Timestamp)) or _is_wrapper(message)


def _is_wrapper(message: Message) -> bool:
    return message.DESCRIPTOR.file.name == "google/protobuf/wrappers.proto"


def _format_value(value: Any, field: Optional[FieldDescriptor] = None) -> str:
    if isinstance(value, Duration):
        return str(value.ToTimedelta())
    if isinstance(value, Timestamp):
        return value.ToJsonString()
    if isinstance(value, Message):
        if _is_wrapper(value):
            return _format_value(getattr(value, "value"))
        return f"{{{text_format.MessageToString(value, as_one_line=True, as_utf8=True).strip()}}}"
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, bytes):
        return f"<{len(value)} bytes>"
    if _is_repeated(value):
        return f"[{', '.join(_format_value(item, field) for item in value)}]"
    if field is not None and field.enum_type is not None:
        enum_value = field.enum_type.values_by_number.get(value)
        return enum_value.name if enum_value is not None else str(value)
    return str(value)
