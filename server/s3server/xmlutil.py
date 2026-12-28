"""Minimal XML writing/reading helpers."""
import re
import xml.etree.ElementTree as ET

from .errors import S3Error

NS = "http://s3.amazonaws.com/doc/2006-03-01/"
DECLARATION = b'<?xml version="1.0" encoding="UTF-8"?>\n'
_SPECIAL = re.compile("[&<>\"\x00-\x08\x0b-\x1f\ufffe\uffff]")


class Raw(str):
    """Already-serialized XML."""


def _escape(text):
    return _SPECIAL.sub(lambda m: f"&#{ord(m[0])};", text)


def x(tag, *children, **attrs):
    """Element; str children are escaped, None children are dropped."""
    body = "".join(c if isinstance(c, Raw) else _escape(str(c)) for c in children if c is not None)
    attributes = "".join(f' {k.replace("__", ":")}="{_escape(v)}"' for k, v in attrs.items())
    return Raw(f"<{tag}{attributes}>{body}</{tag}>")


def opt(tag, value):
    """Element, or nothing when the value is None or empty."""
    return None if value is None or value == "" else x(tag, value)


def document(root):
    return DECLARATION + root.encode("utf-8")


def parse(data, root_tag):
    if b"<!DOCTYPE" in data or b"<!ENTITY" in data:
        raise S3Error("MalformedXML")
    try:
        root = ET.fromstring(data)
    except (ET.ParseError, ValueError, LookupError):
        raise S3Error("MalformedXML") from None
    for element in root.iter():
        element.tag = element.tag.rpartition("}")[2]
    if root.tag != root_tag:
        raise S3Error("MalformedXML")
    return root
