#!/usr/bin/env python3
"""a small conforming external adapter, used by alembic-adapter-test's examples."""

import json
import sys

# what the backend holds, as a read returns it: every value under its tag, and
# a ref as the id the backend stores for its target. alembic resolves it.
BACKEND = [
    {
        "type": "dcim.site",
        "backend_id": 1,
        "fields": {"name": {"str": "FRA1"}, "slug": {"str": "fra1"}},
    },
    {
        "type": "dcim.device",
        "backend_id": 7,
        "fields": {
            "name": {"str": "fra1-leaf1"},
            "site": {"ref": {"type": "dcim.site", "id": 1}},
        },
    },
]


def respond(payload):
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()
    sys.exit(0)


def main():
    raw = sys.stdin.read()
    try:
        request = json.loads(raw)
    except json.JSONDecodeError as e:
        respond({"ok": False, "error": f"invalid request: {e}"})

    version = request.get("version")
    if version != 2:
        respond({"ok": False, "error": f"unsupported protocol version {version} (expected 2)"})

    method = request.get("method")
    if method == "read":
        types = request.get("types", [])
        respond({"ok": True, "result": [obj for obj in BACKEND if obj["type"] in types]})
    elif method == "write":
        applied = []
        # ids count up from 100, clear of the ones the backend holds.
        for backend_id, op in enumerate(request.get("ops", []), start=100):
            if op.get("op") == "create":
                applied.append(
                    {"uid": op["uid"], "type_name": op["type_name"], "backend_id": backend_id}
                )
            else:
                respond({"ok": False, "error": f"{op.get('op')} is not supported"})
        respond(
            {
                "ok": True,
                "result": {"applied": applied, "provision": {"created_fields": [], "created_tags": []}},
            }
        )
    elif method == "ensure_schema":
        types = request.get("schema", {}).get("types", {})
        respond(
            {
                "ok": True,
                "result": {
                    "created_fields": [],
                    "created_tags": [],
                    "created_object_types": list(types.keys()),
                    "created_object_fields": [],
                },
            }
        )
    elif method == "preview_schema":
        # preview mirrors ensure_schema without writing: report what it would
        # provision. (an adapter that cannot preview answers {"ok": True,
        # "result": null} instead.)
        types = request.get("schema", {}).get("types", {})
        respond(
            {
                "ok": True,
                "result": {
                    "created_fields": [],
                    "created_tags": [],
                    "created_object_types": list(types.keys()),
                    "created_object_fields": [],
                },
            }
        )
    else:
        respond({"ok": False, "error": f"unknown method {method}"})


if __name__ == "__main__":
    main()
