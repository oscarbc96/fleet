#!/usr/bin/env python3
"""Trim Linear's full SDL to the types, fields and arguments this crate queries.

The full schema is ~47k lines; cynic turns it into ~1.7 MB of generated Rust, which makes
clippy effectively hang. The output is a strict subset of the upstream file (descriptions and
directives dropped), so a query that compiles against it is valid against the real schema.

Usage: trim_linear.py <upstream schema.graphql> > linear.graphql
"""
import re
import sys

# kind -> name -> {field: set(args) or None for no args}
KEEP = {
    "type Query": {"issues": {"after", "filter", "first", "orderBy"}, "issue": {"id"}, "team": {"id"},
        "teams": {"filter", "first"},
        "issueLabels": {"first", "after"},
    },
    "type Mutation": {
        "issueUpdate": {"id", "input"},
        "commentCreate": {"input"},
        "issueCreate": {"input"},
        "attachmentLinkURL": {"issueId", "url"},
    },
    "type Issue": {f: None for f in "id identifier title description url updatedAt state labels".split()}
    | {"labels": set()},
    "type IssueConnection": {"nodes": None, "pageInfo": None},
    "type PageInfo": {"hasNextPage": None, "endCursor": None},
    "type WorkflowState": {"id": None, "name": None, "type": None},
    "type WorkflowStateConnection": {"nodes": None},
    "type IssueLabel": {"id": None, "name": None, "team": None},
    "type IssueLabelConnection": {"nodes": None, "pageInfo": None},
    "type Team": {"id": None, "states": {"first"}},
    "type TeamConnection": {"nodes": None},
    "type IssuePayload": {"success": None, "issue": None},
    "type CommentPayload": {"success": None},
    "type AttachmentPayload": {"success": None},
    "input IssueFilter": {"team": None, "updatedAt": None, "state": None},
    "input TeamFilter": {"key": None},
    "input WorkflowStateFilter": {"type": None},
    "input StringComparator": {"eq": None, "nin": None},
    "input DateComparator": {"gt": None},
    "input IssueUpdateInput": {"stateId": None},
    "input IssueCreateInput": {"teamId": None, "title": None, "description": None, "labelIds": None},
    "input CommentCreateInput": {"issueId": None, "body": None},
}
ENUMS = {"enum PaginationOrderBy": ["createdAt", "updatedAt"]}
SCALARS = ["scalar DateTime", "scalar DateTimeOrDuration"]


def strip_descriptions(text):
    text = re.sub(r'"""(?:.|\n)*?"""', "", text)
    return "\n".join(l for l in text.split("\n") if not re.match(r'^\s*"', l))


def blocks(text):
    """Top-level `header {` ... `}` blocks keyed by header (first two words)."""
    out = {}
    cur = None
    for line in text.split("\n"):
        if cur is None:
            m = re.match(r"^(type|input|enum)\s+(\w+)[^{]*\{\s*$", line)
            if m:
                cur = (f"{m.group(1)} {m.group(2)}", [])
        elif line == "}":
            out[cur[0]] = cur[1]
            cur = None
        else:
            cur[1].append(line)
    return out


def fields(body):
    """Yield (name, [lines]) per field, an argument list spanning lines until `  ): `."""
    cur = None
    for line in body:
        if cur is None:
            m = re.match(r"^  (\w+)(\(|:)", line)
            if not m:
                continue
            if m.group(2) == "(" and not re.search(r"\)\s*:", line):
                cur = (m.group(1), [line])
            else:
                yield m.group(1), [line]
        else:
            cur[1].append(line)
            if re.match(r"^  \)\s*:", line):
                yield cur
                cur = None


def render(name, lines, args):
    if args is None:
        head = lines[0]
        return "  " + re.sub(r"\s*@\w+(\([^)]*\))?", "", head.strip())
    if len(lines) == 1:  # no arguments declared on this field
        return "  " + re.sub(r"\s*@\w+(\([^)]*\))?", "", lines[0].strip())
    kept = []
    for l in lines[1:-1]:
        m = re.match(r"^    (\w+)\s*:", l)
        if m and m.group(1) in args:
            kept.append("    " + re.sub(r"\s*=\s*[^,]*$", "", l.strip()))
    tail = re.sub(r"\s*@\w+(\([^)]*\))?", "", lines[-1].strip())
    if not kept:
        return "  " + name + tail[1:] if tail.startswith(")") else "  " + tail
    return "  " + name + "(\n" + "\n".join(kept) + "\n  " + tail


def main():
    text = strip_descriptions(open(sys.argv[1]).read())
    bl = blocks(text)
    out = ["schema {\n  query: Query\n  mutation: Mutation\n}\n"]
    for scalar in SCALARS:
        out.append(scalar + "\n")
    for header, keep in {**KEEP}.items():
        body = bl[header]
        got = {}
        for name, lines in fields(body):
            if name in keep:
                got[name] = render(name, lines, keep[name])
        missing = set(keep) - set(got)
        if missing:
            sys.exit(f"{header}: missing {sorted(missing)}")
        out.append(header + " {\n" + "\n".join(got[n] for n in keep) + "\n}\n")
    for header, values in ENUMS.items():
        body = [l.strip() for l in bl[header] if l.strip()]
        assert set(values) <= set(body), header
        out.append(header + " {\n" + "\n".join("  " + v for v in values) + "\n}\n")
    print("\n".join(out))


main()
