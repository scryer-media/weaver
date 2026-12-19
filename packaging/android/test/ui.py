#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""Reads a uiautomator dump on stdin and answers one question about it.

  ui.py find <text-or-id>     print "x y focused" for the first matching node, exit 1 if none
  ui.py focused               print text, id and bounds of the focused node
  ui.py list                  print every node with text, id or content description
A match is an exact text, content-desc or resource-id (with or without the
package prefix), or, prefixed with "~", a substring of any of them.
"""
import re
import sys
import xml.etree.ElementTree as ET


def nodes(root):
    for node in root.iter("node"):
        yield node


def centre(bounds):
    x1, y1, x2, y2 = map(int, re.findall(r"\d+", bounds))
    return (x1 + x2) // 2, (y1 + y2) // 2


def matches(node, want):
    fields = [node.get("text", ""), node.get("content-desc", ""), node.get("resource-id", "")]
    fields.append(fields[2].split("/", 1)[-1])
    if want.startswith("~"):
        return any(want[1:].lower() in f.lower() for f in fields if f)
    return want in fields


def main():
    data = sys.stdin.read()
    start = data.find("<?xml")
    if start < 0:
        start = data.find("<hierarchy")
    if start < 0:
        sys.exit(2)
    root = ET.fromstring(data[start:data.rfind(">") + 1])
    command = sys.argv[1]
    if command == "find":
        for node in nodes(root):
            if matches(node, sys.argv[2]):
                x, y = centre(node.get("bounds"))
                print(x, y, node.get("focused"))
                return
        sys.exit(1)
    if command == "bounds":
        for node in nodes(root):
            if matches(node, sys.argv[2]) or node.get("class") == sys.argv[2]:
                print(*re.findall(r"-?\d+", node.get("bounds")))
                return
        sys.exit(1)
    if command == "focused":
        for node in nodes(root):
            if node.get("focused") == "true":
                print(node.get("text"), node.get("resource-id"), node.get("content-desc"), node.get("bounds"))
        return
    if command == "list":
        for node in nodes(root):
            if node.get("text") or node.get("resource-id") or node.get("content-desc"):
                print(repr(node.get("text")), node.get("resource-id"), repr(node.get("content-desc")),
                      node.get("class"), "focused" if node.get("focused") == "true" else "",
                      "focusable" if node.get("focusable") == "true" else "", node.get("bounds"))
        return
    sys.exit(2)


main()
