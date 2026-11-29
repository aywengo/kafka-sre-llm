#!/usr/bin/env python3
"""B45 (installer B, item 5): compare the messages that `ask --dry-run` prints, between an install (for example in a VM) and the host's
reference run on the measured tree a9c0cc0. Standard library only, so that it runs with the guest's plain python3.

`ask --dry-run` prints, for each of the two model calls, a header line `===== EXPANSION REQUEST (max_tokens N) =====` or
`===== ANSWER REQUEST (max_tokens N) =====`, then one `--- <role> ---` line and the content of each message; the stub answer
`[dry run: no model was called]` follows the last one. Only the messages are compared, not the banners (their wording changed in W46 and
W48; they go to stderr) and not the timings. Capture stdout only (`2>/dev/null`): a banner mixed into stdout would be read as message text.

  hash FILE                 print the sha256 of the messages of each call and of both, and the number of messages
  compare FILE_A FILE_B     exit 0 when the messages are byte for byte equal, 1 when they are not (the first difference is named), 2 on
                            a file that is not a dry run
  expect FILE SHA256        exit 0 when the total sha256 of FILE's messages is SHA256 (a reference recorded on the host)

The sha256 is that of the JSON `[[call, [[role, content], ...]], ...]` (sorted keys off, ensure_ascii off, compact separators).
The fixed question is "How do I check consumer lag?" and RE's flags are those of `ask_command_dry_run` in
eval/m7/release_test/configs.json; runs/m7/b45_vm_compare/ holds the two commands.
"""
import hashlib
import json
import re
import sys

HEADER = re.compile(r"^===== (EXPANSION|ANSWER) REQUEST \(max_tokens (\d+)\) =====$")
ROLE = re.compile(r"^--- (system|user|assistant) ---$")
END = "[dry run: no model was called]"


class NotADryRun(ValueError):
    pass


def parse(text):
    """[(call, max_tokens, [(role, content), ...])] in the order printed. Raises NotADryRun."""
    lines = text.split("\n")
    calls, cur, msg, ended = [], None, None, False
    for i, line in enumerate(lines):
        m = HEADER.match(line)
        if m:
            cur = [m.group(1).lower(), int(m.group(2)), []]
            calls.append(cur)
            msg = None
            continue
        if cur is None:
            continue                                   # anything before the first header is not a message
        if line == END and cur[0] == "answer" and cur[2]:
            ended = True
            break                                       # the stub's answer follows the last message
        r = ROLE.match(line)
        if r:
            msg = [r.group(1), [], True]
            cur[2].append(msg)
            continue
        if msg is None:
            if line.strip():
                raise NotADryRun(f"line {i + 1}: text outside a message: {line[:60]!r}")
            continue
        msg[1].append(line)
    if [c[0] for c in calls] != ["expansion", "answer"]:
        raise NotADryRun("expected one EXPANSION REQUEST and one ANSWER REQUEST, got " + str([c[0] for c in calls]))
    if not ended:
        raise NotADryRun("the output does not end with the stub answer line (was it cut, or is stdout mixed with stderr?)")
    out = []
    for call, n, msgs in calls:
        if not msgs:
            raise NotADryRun(f"the {call} request has no message")
        out.append((call, n, [(role, "\n".join(parts)) for role, parts, _ in msgs]))   # print() adds the newline that the next line starts after
    return out


def digest(calls):
    """(total, {call: sha256}) of the messages only (max_tokens is not part of them)."""
    def h(obj):
        return hashlib.sha256(json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()
    per = {call: h([[r, c] for r, c in msgs]) for call, _, msgs in calls}
    return h([[call, [[r, c] for r, c in msgs]] for call, _, msgs in calls]), per


def load(path):
    try:
        text = open(path, encoding="utf-8").read()
    except OSError as e:
        raise NotADryRun(f"cannot read {path}: {e.strerror}")
    return parse(text)


def first_difference(a, b):
    for (ca, _, ma), (cb, _, mb) in zip(a, b):
        if len(ma) != len(mb):
            return f"the {ca} call has {len(ma)} messages in A and {len(mb)} in B"
        for i, ((ra, xa), (rb, xb)) in enumerate(zip(ma, mb)):
            if ra != rb:
                return f"the {ca} call, message {i + 1}: role {ra} in A, {rb} in B"
            if xa != xb:
                n = next((k for k, (p, q) in enumerate(zip(xa, xb)) if p != q), min(len(xa), len(xb)))
                return f"the {ca} call, message {i + 1} ({ra}): first difference at character {n} (A has {len(xa)}, B has {len(xb)})"
    return "the messages differ"


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    try:
        if len(argv) == 2 and argv[0] == "hash":
            calls = load(argv[1])
            total, per = digest(calls)
            for call, n, msgs in calls:
                print(f"{call}: {len(msgs)} messages, max_tokens {n}, sha256 {per[call]}")
            print(f"messages sha256 {total}")
            return 0
        if len(argv) == 3 and argv[0] == "compare":
            a, b = load(argv[1]), load(argv[2])
            (ta, _), (tb, _) = digest(a), digest(b)
            if ta == tb:
                print(f"identical: messages sha256 {ta}")
                return 0
            print(f"DIFFERENT: A {ta}, B {tb}; {first_difference(a, b)}")
            return 1
        if len(argv) == 3 and argv[0] == "expect":
            total, _ = digest(load(argv[1]))
            if total == argv[2]:
                print(f"identical: messages sha256 {total}")
                return 0
            print(f"DIFFERENT: the file's messages have sha256 {total}, expected {argv[2]}")
            return 1
    except NotADryRun as e:
        print(f"error: not a dry-run output: {e}", file=sys.stderr)
        return 2
    print(__doc__.split("\n")[0] + "\nusage: hash FILE | compare FILE_A FILE_B | expect FILE SHA256", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
