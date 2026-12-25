"""Turn ROS 1 messages into the ROS 2 form everything else here reads.

``mcap convert run.bag run.mcap`` keeps ROS 1's definitions (schema encoding
``ros1msg``) and its serialization (message encoding ``ros1``). The two
formats describe the same values:

============== ============================= ================================
\\              ROS 1                         ROS 2 (CDR)
============== ============================= ================================
padding        none                          each value aligned to its size,
                                             counted from after a 4-byte header
string         length, bytes                 length + 1, bytes, NUL
time           secs, nsecs (uint32)          ``builtin_interfaces/Time``
duration       secs, nsecs (int32)           ``builtin_interfaces/Duration``
Header         seq, stamp, frame_id          stamp, frame_id
no fields      no bytes                      one byte
============== ============================= ================================

So a message is converted by copying its bytes and adding the padding, no
value is ever decoded. :func:`to_ros2` compiles a type's definition into that
copy function, once per type, and rewrites the definition to match. The
parser applies both as it reads, and every decoder, image reader and export
downstream sees an ordinary ROS 2 topic, with the same columns.

``Header.seq`` is dropped, as ROS 2 dropped it. The definition comes from the
bag, so it's untrusted; see :mod:`resurrector.ingest.ros2msg`.
"""

from __future__ import annotations

import struct
from typing import Callable

from resurrector.ingest.ros2msg import (
    _BUILTIN_TYPES, _PRIMITIVES, CDRDecodeError, MAX_ARRAY_LEN, UnsupportedSchema, _Field,
    normalize_type_name, parse_definitions,
)

# Types ROS 2 renamed, which carry the same fields.
_RENAMED = {"tf/tfMessage": "tf2_msgs/TFMessage"}
# And fields it renamed.
_RENAMED_FIELDS = {"sensor_msgs/CameraInfo": {"D": "d", "K": "k", "R": "r", "P": "p"}}

_HEADER = "std_msgs/Header"
_PAD = tuple(b"\0" * n for n in range(8))
_MAX_FIELD_LESS = 65_536  # elements of a field-less type, which take no bytes that could bound them
_U32 = struct.Struct("<I")

Transcoder = Callable[[bytes], bytes]
_cache: dict[tuple[str, bytes], "tuple[str, bytes, Transcoder] | UnsupportedSchema"] = {}


def to_ros2(type_name: str, definition: bytes) -> tuple[str, bytes, Transcoder]:
    """``(type name, ros2msg definition, to_cdr)`` for a ROS 1 type.

    ``to_cdr(ros1_bytes)`` returns the message as CDR, encapsulation header
    included. It raises :class:`~resurrector.ingest.ros2msg.CDRDecodeError`
    on bytes that don't fit the definition. Raises
    :class:`~resurrector.ingest.ros2msg.UnsupportedSchema` when the
    definition itself can't be used.
    """
    key = (type_name, definition)
    hit = _cache.get(key)
    if hit is None:
        try:
            hit = _translate(type_name, definition.decode("utf-8", "replace"))
        except UnsupportedSchema as exc:
            hit = exc
        except RecursionError:
            hit = UnsupportedSchema(f"{type_name} contains itself")
        _cache[key] = hit
    if isinstance(hit, UnsupportedSchema):
        raise hit
    return hit


def _translate(type_name: str, text: str) -> tuple[str, bytes, Transcoder]:
    defs = parse_definitions(type_name, text, ros1=True)
    main = normalize_type_name(type_name)
    env: dict = {"U": _U32.unpack_from, "P": _U32.pack, "PAD": _PAD, "E": CDRDecodeError}
    gen = _Copier(defs, env)
    gen.message(main)
    gen.flush()
    src = (
        "def to_cdr(b):\n"
        "    L = len(b)\n    o = 0\n    w = bytearray(b'\\0\\1\\0\\0')\n"
        + "".join(f"    {line}\n" for line in gen.lines)
        + "    if o != L:\n"
        "        raise E('%d bytes left over: the definition does not match' % (L - o))\n"
        "    return bytes(w)\n"
    )
    exec(compile(src, f"<ros1msg {type_name}>", "exec"), env)

    ros2_name = _RENAMED.get(main, main)
    blocks = [_ros2_fields(main, defs)]
    blocks += [f"MSG: {name}\n{_ros2_fields(name, defs)}" for name in _used(main, defs)]
    return ros2_name.replace("/", "/msg/"), ("=" * 80 + "\n").join(blocks).encode(), env["to_cdr"]


def _is_ros1_header(name: str, fields: list[_Field]) -> bool:
    return name == _HEADER and [(f.name, f.base, f.array) for f in fields] == [
        ("seq", "uint32", ""), ("stamp", "builtin_interfaces/Time", ""), ("frame_id", "string", "")]


def _ros2_fields(name: str, defs: dict[str, list[_Field]]) -> str:
    fields = defs[name]
    if _is_ros1_header(name, fields):
        fields = fields[1:]
    renamed = _RENAMED_FIELDS.get(name, {})
    size = {"": lambda f: "", "seq": lambda f: "[]", "fixed": lambda f: f"[{f.size}]"}
    return "".join(f"{f.base}{size[f.array](f)} {renamed.get(f.name, f.name)}\n" for f in fields)


def _used(main: str, defs: dict[str, list[_Field]]) -> list[str]:
    """The message types ``main`` uses, however deep, in the order they appear."""
    found: list[str] = []
    stack = [main]
    while stack:
        bases = [f.base for f in defs.get(stack.pop(), ())]
        new = [b for b in dict.fromkeys(bases)
               if b in defs and b != main and b not in found]
        found += new
        stack += reversed(new)
    return found


class _Copier:
    """Emits the statements that copy one message from ``b`` (at ``o``) to
    the end of ``w``, adding CDR's padding.

    ``w`` starts with the 4-byte encapsulation header, so its payload offset
    is ``len(w) - 4``, known at compile time modulo ``mod`` (it equals
    ``res``). Neighbouring fixed-size fields are copied with one slice where
    no padding falls between them.
    """

    def __init__(self, defs: dict[str, list[_Field]], env: dict, mod: int = 8):
        self.defs = defs
        self.env = env
        self.lines: list[str] = []
        self.mod, self.res = mod, 0
        self.run: list[list] = []  # ["copy" | "pad" | "drop", bytes]

    def _queue(self, kind: str, n: int) -> None:
        if self.run and self.run[-1][0] == kind:
            self.run[-1][1] += n
        elif n:
            self.run.append([kind, n])

    def flush(self) -> None:
        """Emit the queued copies."""
        n_in = sum(n for kind, n in self.run if kind != "pad")
        if n_in:
            self.lines.append(f"if o + {n_in} > L: raise E('the message is cut short')")
        at = 0
        parts = []
        for kind, n in self.run:
            if kind == "pad":
                parts.append(repr(bytes(n)))
                continue
            if kind == "copy":
                parts.append(f"b[o + {at}:o + {at + n}]")
            at += n
        if parts:
            self.lines.append(f"w += {' + '.join(parts)}")
        if n_in:
            self.lines.append(f"o += {n_in}")
        self.run = []

    def align(self, size: int) -> None:
        if size <= self.mod:
            pad = -self.res % size
            self._queue("pad", pad)
            self.res = (self.res + pad) % self.mod
        else:
            self.flush()
            # len(w) counts the header's 4 bytes too, which only matters for 8.
            self.lines.append(f"w += PAD[-(len(w) - 4) % {size}]")
            self.mod, self.res = size, 0

    def fixed(self, size: int, count: int = 1) -> None:
        if count:
            self.align(size)
            self._queue("copy", size * count)
            self.res = (self.res + size * count) % self.mod

    def length(self) -> None:
        """Read a uint32 length into ``n``."""
        self.align(4)
        self.flush()
        self.lines += ["if o + 4 > L: raise E('the message is cut short')", "n, = U(b, o)", "o += 4"]

    def unknown(self) -> None:
        self.mod, self.res = 1, 0

    def message(self, name: str) -> None:
        if name not in self.defs:
            raise UnsupportedSchema(f"definition of {name} is missing")
        fields = self.defs[name]
        if not fields:
            self._queue("pad", 1)
            self.res = (self.res + 1) % self.mod
        if _is_ros1_header(name, fields):
            self._queue("drop", 4)
            fields = fields[1:]
        for f in fields:
            self.field(f)

    def field(self, f: _Field) -> None:
        size, count = self._uniform(f.base)
        if f.array == "":
            if f.base in _PRIMITIVES:
                self.fixed(size)
            elif f.base == "string":
                self.length()
                self.lines += [
                    "if o + n > L: raise E('the message is cut short')",
                    "w += P(n + 1) + b[o:o + n] + b'\\0'",
                    "o += n",
                ]
                self.unknown()
            else:
                self.message(f.base)
        elif f.array == "fixed":
            if size:
                self.fixed(size, count * f.size)
            elif f.size:
                self._loop(f.base, str(f.size))
        else:
            self.length()
            self.lines += [f"if n > {MAX_ARRAY_LEN}: raise E('array length %d' % n)", "w += P(n)"]
            if not size:
                self._loop(f.base, "n")
                return
            self.lines.append("if n:")
            if size > 4:
                self.lines.append(f"    w += PAD[-(len(w) - 4) % {size}]")
            self.lines += [
                f"    n *= {size * count}",
                "    if o + n > L: raise E('the message is cut short')",
                "    w += b[o:o + n]",
                "    o += n",
            ]
            self.unknown()

    def _uniform(self, base: str) -> tuple[int, int]:
        """``(size, count)`` when a value of ``base`` is ``count`` numbers of
        one size, so an array of them copies in one piece; else ``(0, 0)``."""
        if base in _PRIMITIVES:
            return _PRIMITIVES[base][1], 1
        if base == "string" or _is_ros1_header(base, self.defs.get(base, [])):
            return 0, 0
        sizes, total = set(), 0
        for f in self.defs.get(base, ()):
            size, count = self._uniform(f.base)
            if not size or f.array == "seq":
                return 0, 0
            n = count * (f.size if f.array else 1)
            if n:
                sizes.add(size)
                total += n
        return (sizes.pop(), total) if len(sizes) == 1 else (0, 0)

    def _loop(self, base: str, count: str) -> None:
        """An array whose elements are copied one by one."""
        self.flush()
        if base != "string" and self.defs.get(base) == []:
            self.lines += [f"if {count} > {_MAX_FIELD_LESS}: raise E('array length %d' % {count})",
                           f"w += bytes({count})"]
            self.unknown()
            return
        self.lines += [f"for _ in range({count}):", f"    o = {self._element(base)}(b, o, L, w)"]
        self.unknown()

    def _element(self, base: str) -> str:
        """Name of a compiled ``f(b, o, L, w) -> o`` that copies one element."""
        key = ("element", base)
        if key not in self.env:
            name = self.env[key] = f"_copy{len(self.env)}"
            gen = _Copier(self.defs, self.env, mod=1)  # an element can start anywhere
            gen.field(_Field("", base, ""))
            gen.flush()
            body = "".join(f"    {line}\n" for line in gen.lines)
            exec(compile(f"def {name}(b, o, L, w):\n{body}    return o\n", f"<ros1msg {base}>", "exec"), self.env)
        return self.env[key]
