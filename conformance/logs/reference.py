#!/usr/bin/env python3
"""Reference implementation of the LogDrop backend log rules (privacy masking, level filter, limits).

Every agent and the collector's privacy processor must give the same output for the cases in log-privacy.json and
log-export.json. Run: python3 -I reference.py  (exit 0 = every case passes)."""
import json, os, re, sys

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC = json.load(open(os.path.join(HERE, "log-privacy.json"), encoding="utf-8"))
RULES = [(re.compile(r["pattern"], re.I if r.get("ignoreCase") else 0), r["replacement"].replace("$1", r"\1"))
         for r in SPEC["rules"]]
SECRET_KEY = re.compile(SPEC["secretAttributeKey"]["pattern"], re.I)
SUFFIX = "…(truncated)"


def mask(text):
    for rx, rep in RULES:
        text = rx.sub(rep, text)
    return text


def truncate(text, max_bytes):
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    keep = raw[: max_bytes - len(SUFFIX.encode("utf-8"))].decode("utf-8", "ignore")
    return keep + SUFFIX


def mask_attribute(key, value):
    if not isinstance(value, str):
        return value
    if SECRET_KEY.search(key):
        return "<secret>"
    return truncate(mask(value), 1024)


def main():
    failed = 0
    for case in SPEC["cases"]:
        got = mask(case["input"])
        if got != case["expected"]:
            failed += 1
            print(f"FAIL mask {case['name']}: {got!r} != {case['expected']!r}")
    for case in SPEC["attributeCases"]:
        got = mask_attribute(case["key"], case["value"])
        if got != case["expected"]:
            failed += 1
            print(f"FAIL attribute {case['name']}: {got!r} != {case['expected']!r}")
    export = json.load(open(os.path.join(HERE, "log-export.json"), encoding="utf-8"))
    for case in export["truncation"]:
        text = case["repeat"] * case["times"] if "repeat" in case else case["input"]
        got = truncate(text, case["maxBytes"])
        ok = len(got.encode("utf-8")) == case["expectedBytes"] and got.endswith(SUFFIX) == case["truncated"]
        if not ok:
            failed += 1
            print(f"FAIL truncation {case['name']}: {len(got.encode('utf-8'))} bytes")
    for case in export["severity"]:
        if (case["severityNumber"] >= export["minSeverityNumber"]) != case["exported"]:
            failed += 1
            print(f"FAIL severity {case['name']}")
    total = len(SPEC["cases"]) + len(SPEC["attributeCases"]) + len(export["truncation"]) + len(export["severity"])
    print(f"{total - failed}/{total} cases pass")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
