#!/usr/bin/env python
"""M8 (KAF-5) B250: P-22's check at 2 bits (H-11; freeze v8 1.4 and 9.1, W129 (2); B247's contract, section 2.6).

  work/m8/venv/bin/python scripts/m8_p22.py --fused DIR --export DIR --bits 2 --out FILE
                                            [--stub --stub-result pass|fail] [--dry-run] [--device gpu|cpu]

What it checks: for the q, o and MLP (gate, up, down) weights of every layer and the embedding of the fused QAT-2 checkpoint
(`--fused`), mx.dequantize(mx.quantize(W, group_size=64, bits=2, mode="affine")) computed here, on the GPU by default (see
"The device" below), against the same tensor read back from the export (`--export`: its `weight`, `scales` and `biases`, dequantized with the same
settings). The maximum absolute difference must be 0 for every tensor (freeze v8 1.4, P-22: "the fake-quantized weight equals
mx.dequantize(mx.quantize(W, group_size=64, bits=b)) read back from the actual export"). W is the fused checkpoint's tensor in its
stored dtype (bf16 for the 31B); the export must carry `quantization` {group_size: 64, bits: 2, mode: affine} with no per-module
setting for a checked tensor. Large tensors are taken in row blocks (a group never crosses a row, so the result is the same).
Besides the difference, each tensor records whether the export's packed codes, scales and biases are byte-equal to the ones
computed here (`codes_equal`; informative, the rule is the difference).

The device (a deviation from B247's contract 2.6, which says the CPU; measured by B250 on 4 Dec): mlx's quantize on the CPU and
on the GPU (Metal) round some values differently at 2 bits. On random bf16 tensors of the 31B's shapes the codes differed in
about 0.1 % of the elements (scales and biases equal; max abs 0.054 at the MLP's scale), and the tiny model's export made by
mlx_lm's convert on the GPU failed this check on the CPU in all 31 tensors (max abs 0.297) and passed on the GPU with 0 and
byte-equal codes. The export (line M's M2c, mlx_lm convert) and the trainer's fake quantiser
(sft_trainer._affine_fake_quantize_tensor, mx.quantize on the training device) both run on the GPU, so the check runs there.
--device cpu is for an export made on the CPU (the tests use both). The device is in the record.

One line per tensor:  P22 TENSOR i=<k>/<n> name=<key> shape=<a>x<b> max_abs=<x> ok=<0|1>
and at the end:       P22 END pass=<0|1> n=<n>
plus a P22 MEM line every 60 s. The record (`--out`, written atomically): {pass, bits, group_size, n_tensors, max_abs_overall,
tensors: [{name, shape, max_abs, codes_equal, ok, why?}], failed, fused, export, fused_tree_hash, export_tree_hash, device,
seconds, script_sha256, finished}. A rerun with the record present and the same inputs and script prints its result and exits
with its code (0 or 3) without recomputing; with other inputs it is refused (6).

Exit codes (contract 1.1): 0 pass, 1 failed (no record), 3 the check ran and failed (`pass: false`), 6 refused (arguments or
inputs; nothing written), 9 the in-process watchdog (--cap-gb, 250 GB), 143 SIGTERM (nothing written).
--stub: no mlx; writes a record of the real shape with --stub-result (pass or fail) over the fused folder's tensor names (or
--stub-n synthetic names when the folder is not there); --stub-fail PHASE and --stub-watchdog PHASE (load or end) exit 1 or 9
there, once per output (a counter file next to it), or on the first N runs with --stub-fail-times N (default: the
environment's M8_STUB_FAIL_TIMES, else 1; 2 is a run that fails twice). --dry-run prints the command, inputs, outputs, the
tensors and the planned seconds, and writes nothing (no mlx import, no model loaded).
No ledger row (W81 D2 names P-22 a CPU step; on the GPU it is a short step of seconds to minutes: the conductor decides, B250).
"""
import argparse
import json
import os
import re
import signal
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT), str(ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import numpy as np            # noqa: E402
import m8_line_i_lib as LI    # noqa: E402  Reader, st_weight_map, atomic_json, tree_hash, sha_file (contract 1.3)

EXIT_PASS, EXIT_FAILED, EXIT_FAIL, EXIT_INPUTS, EXIT_WATCHDOG, EXIT_SIGTERM = 0, 1, 3, 6, 9, 143
GROUP, MODE = 64, "affine"
CAP_GB = 250.0
WANT = re.compile(r"(?:^|\.)layers\.(\d+)\.(self_attn\.q_proj|self_attn\.o_proj|mlp\.gate_proj|mlp\.up_proj|mlp\.down_proj)\.weight$")
EMBED = re.compile(r"(?:^|\.)embed_tokens\.weight$")
MODULES = ("self_attn.q_proj", "self_attn.o_proj", "mlp.gate_proj", "mlp.up_proj", "mlp.down_proj")
BLOCK_ELEMS = 1 << 26          # rows per block: about 64M elements (a group never crosses a row)
EST_S_PER_GELEM = 25.0         # planned seconds per 1e9 elements on the CPU (a planning figure, not measured on the 31B)


class Refused(Exception):
    pass


class Stop(Exception):
    def __init__(self, code, why=""):
        super().__init__(why)
        self.code, self.why = code, why


def say(s):
    sys.stdout.write(s + "\n")
    sys.stdout.flush()


def rel(p):
    ap = Path(os.path.abspath(os.path.expanduser(str(p))))
    try:
        return str(ap.relative_to(ROOT))
    except ValueError:
        return LI.tilde(ap)


def script_sha():
    return LI.sha_file(Path(__file__).resolve())


def n_layers(cfg):
    for c in (cfg.get("text_config") or {}, cfg):
        if isinstance(c.get("num_hidden_layers"), int):
            return c["num_hidden_layers"]
    return None


def select(names, layers):
    """-> the checked tensor names in a fixed order (layer, module; the embedding last), after the completeness check."""
    found, emb = {}, []
    for k in names:
        m = WANT.search(k)
        if m:
            found[(int(m.group(1)), m.group(2))] = k
        elif EMBED.search(k):
            emb.append(k)
    bad = []
    if len(emb) != 1:
        bad.append(f"{len(emb)} embedding tensors (embed_tokens.weight), not 1")
    if layers is None:
        bad.append("config.json has no num_hidden_layers")
    else:
        idx = {i for i, _ in found}
        if idx and max(idx) >= layers:
            bad.append(f"a layer index {max(idx)} beyond num_hidden_layers {layers}")
        miss = [f"{i}.{m}" for i in range(layers) for m in MODULES if (i, m) not in found]
        if miss:
            bad.append(f"{len(miss)} of the {layers * len(MODULES)} layer tensors are missing (first {miss[:5]})")
    if bad:
        raise Refused("the fused checkpoint: " + "; ".join(bad))
    return [found[k] for k in sorted(found)] + emb


def quant_check(cfg, bits, names):
    """The export's quantization block must be bits / 64 / affine, with no per-module override for a checked tensor."""
    bad = []
    for key in ("quantization", "quantization_config"):
        q = cfg.get(key)
        if q is None:
            if key == "quantization":
                bad.append("the export's config.json has no quantization block")
            continue
        top = {k: v for k, v in q.items() if not isinstance(v, (dict, bool))}
        if top.get("bits") != bits or top.get("group_size") != GROUP or top.get("mode", MODE) != MODE:
            bad.append(f"{key} is {top}, not bits {bits}, group_size {GROUP}, mode {MODE}")
        mods = {k[:-len(".weight")] for k in names}
        over = sorted(k for k, v in q.items() if isinstance(v, (dict, bool)) and k in mods)
        if over:
            bad.append(f"{key} has a per-module setting for {len(over)} checked tensors (first {over[:3]})")
    return bad


def inputs(a):
    """-> facts of the inputs (no mlx): names, shapes, configs, tree hashes."""
    fused, export = Path(a.fused), Path(a.export)
    for d in (fused, export):
        if not (d / "config.json").is_file():
            raise Refused(f"{rel(d)} has no config.json")
    fcfg = json.loads((fused / "config.json").read_text(encoding="utf-8"))
    ecfg = json.loads((export / "config.json").read_text(encoding="utf-8"))
    try:
        fwm, ewm = LI.st_weight_map(fused), LI.st_weight_map(export)
    except LI.Refused as e:
        raise Refused(str(e))
    if any(k.endswith(".scales") for k in fwm):
        raise Refused(f"{rel(fused)} is quantized (it holds .scales); --fused must be the bf16 fused checkpoint")
    names = select(list(fwm), n_layers(fcfg))
    bad = quant_check(ecfg, a.bits, names)
    if bad:
        raise Refused("; ".join(bad))
    fr = LI.Reader(fused)
    shapes = {k: fr.info(k)[1] for k in names}
    for k, s in shapes.items():
        if len(s) != 2 or s[1] % GROUP:
            raise Refused(f"{k} has shape {s}: not 2-D with the last dimension a multiple of {GROUP}")
    return {"fused": fused, "export": export, "names": names, "shapes": shapes, "ewm": ewm,
            "fused_tree_hash": LI.tree_hash(fused)[0], "export_tree_hash": LI.tree_hash(export)[0]}


def fire_once(out, what, times=1):
    """A stub fault fires on the first `times` runs that reach it for an output (a counter file next to it); False afterwards."""
    m = Path(out).with_name("." + Path(out).name + f".stub_fired_{what.replace(':', '_')}")
    try:
        n = int(m.read_text().split()[0]) if m.exists() else 0
    except (ValueError, IndexError):
        n = 1
    if n >= times:
        return False
    m.parent.mkdir(parents=True, exist_ok=True)
    m.write_text(f"{n + 1}\n")
    return True


def fail_times(a):
    """--stub-fail-times, else the environment's M8_STUB_FAIL_TIMES, else 1."""
    t = getattr(a, "stub_fail_times", None)
    if t is None:
        try:
            t = int(os.environ.get("M8_STUB_FAIL_TIMES", "1"))
        except ValueError:
            t = 1
    return max(1, t)


def stub_faults(a, phase):
    if a.stub_fail == phase and fire_once(a.out, f"fail_{phase}", fail_times(a)):
        raise Stop(EXIT_FAILED, f"stub failure at {phase}")
    if a.stub_watchdog == phase and fire_once(a.out, f"watchdog_{phase}", fail_times(a)):
        say(f"P22 WATCHDOG (stub) above the cap of {a.cap_gb:g} GB; the process ends here, exit 9")
        raise Stop(EXIT_WATCHDOG, f"stub watchdog at {phase}")


def to_mx(mx, reader, key):
    """The tensor in its stored dtype: BF16 through a uint16 view, F16 and F32 as they are, U32 (packed codes) as uint32."""
    dtype, shape = reader.info(key)
    raw = np.asarray(reader.raw(key))
    if dtype == "BF16":
        return mx.view(mx.array(raw.view(np.uint16).reshape(shape)), mx.bfloat16)
    if dtype == "F16":
        return mx.array(raw.view(np.float16).reshape(shape))
    if dtype == "F32":
        return mx.array(raw.view(np.float32).reshape(shape))
    if dtype == "U32":
        return mx.array(raw.view(np.uint32).reshape(shape))
    raise Refused(f"{key}: dtype {dtype} is not BF16, F16, F32 or U32")


def check_tensor(mx, fr, er, name, bits):
    """-> {name, shape, max_abs, codes_equal, ok[, why]} for one tensor, taken in row blocks."""
    base = name[: -len(".weight")]
    shape = fr.info(name)[1]
    rec = {"name": name, "shape": shape, "max_abs": None, "codes_equal": False, "ok": False}
    for k in (name, base + ".scales", base + ".biases"):
        if k not in er.wm:
            rec["why"] = f"the export has no {k.rsplit('.', 1)[1]} for it (not quantized)"
            return rec
    rows = shape[0]
    per = int(shape[1] // (32 // bits))
    if er.info(name)[1] != [rows, per] or er.info(base + ".scales")[1] != [rows, shape[1] // GROUP]:
        rec["why"] = f"the export's shapes {er.info(name)[1]} / {er.info(base + '.scales')[1]} do not fit {shape} at {bits} bits"
        return rec
    W, EW, ES, EB = (to_mx(mx, r, k) for r, k in ((fr, name), (er, name), (er, base + ".scales"), (er, base + ".biases")))
    step = max(1, BLOCK_ELEMS // max(1, shape[1]))
    worst, codes = 0.0, True
    for r0 in range(0, rows, step):
        w = W[r0:r0 + step]
        q, s, b = mx.quantize(w, group_size=GROUP, bits=bits, mode=MODE)
        ref = mx.dequantize(q, s, b, group_size=GROUP, bits=bits, mode=MODE)
        got = mx.dequantize(EW[r0:r0 + step], ES[r0:r0 + step], EB[r0:r0 + step], group_size=GROUP, bits=bits, mode=MODE)
        d = mx.max(mx.abs(ref.astype(mx.float32) - got.astype(mx.float32)))
        same = mx.array_equal(q, EW[r0:r0 + step]) & mx.array_equal(s, ES[r0:r0 + step]) & mx.array_equal(b, EB[r0:r0 + step])
        mx.eval(d, same)
        worst = max(worst, float(d.item()))
        codes = codes and bool(same.item())
        del q, s, b, ref, got, d
    rec.update(max_abs=worst, codes_equal=codes, ok=(worst == 0.0))
    return rec


def watchdog(mx, cap_gb, every_s):
    cap = int(cap_gb * 1e9)

    def run():
        last = time.monotonic()
        while True:
            act = mx.get_active_memory()
            if act > cap:
                say(f"P22 WATCHDOG active_gb={act / 1e9:.2f} is above the cap of {cap_gb:g} GB; the process ends here on purpose, exit 9")
                os._exit(EXIT_WATCHDOG)
            if time.monotonic() - last >= every_s:
                last = time.monotonic()
                say(f"P22 MEM active_gb={act / 1e9:.2f} peak_gb={mx.get_peak_memory() / 1e9:.2f} cache_gb={mx.get_cache_memory() / 1e9:.2f}")
            time.sleep(0.1)
    threading.Thread(target=run, name="p22-watchdog", daemon=True).start()


def existing(a, facts):
    """A record already there: the same inputs and script -> its exit code; otherwise refused."""
    rec = LI.read_json(a.out)
    if rec is None:
        raise Refused(f"{rel(a.out)} exists and is not a readable record; not overwritten")
    same = (rec.get("fused_tree_hash") == facts["fused_tree_hash"] and rec.get("export_tree_hash") == facts["export_tree_hash"]
            and rec.get("script_sha256") == script_sha() and rec.get("bits") == a.bits and bool(rec.get("stub")) == bool(a.stub)
            and (a.stub or rec.get("device") == a.device))
    if not same:
        raise Refused(f"{rel(a.out)} exists for other inputs or another script; not overwritten (the conductor decides)")
    say(f"P22 END pass={int(bool(rec.get('pass')))} n={rec.get('n_tensors')} (the record was already there)")
    return EXIT_PASS if rec.get("pass") else EXIT_FAIL


def write_record(a, facts, tensors, t0, device, stub=False):
    worst = max((t["max_abs"] for t in tensors if t["max_abs"] is not None), default=None)
    failed = [t["name"] for t in tensors if not t["ok"]]
    ok = bool(tensors) and not failed and len(tensors) == len(facts["names"])
    rec = {"pass": ok, "bits": a.bits, "group_size": GROUP, "mode": MODE, "n_tensors": len(tensors), "max_abs_overall": worst,
           "tensors": tensors, "failed": failed, "fused": rel(facts["fused"]), "export": rel(facts["export"]),
           "fused_tree_hash": facts["fused_tree_hash"], "export_tree_hash": facts["export_tree_hash"], "device": device,
           "seconds": round(time.monotonic() - t0, 3), "script_sha256": script_sha(), "finished": LI.iso(),
           "check": "max |dequantize(quantize(W)) - dequantize(export)| = 0 per tensor (P-22, H-11)"}
    if stub:
        rec["stub"] = True
    LI.atomic_json(a.out, rec)
    say(f"P22 END pass={int(ok)} n={len(tensors)}")
    return EXIT_PASS if ok else EXIT_FAIL


def stub_facts(a):
    fused = Path(a.fused)
    if (fused / "config.json").is_file():
        try:
            fwm = LI.st_weight_map(fused)
            names = select(list(fwm), n_layers(json.loads((fused / "config.json").read_text())))
            fr = LI.Reader(fused)
            shapes = {k: fr.info(k)[1] for k in names}
            return {"fused": fused, "export": Path(a.export), "names": names, "shapes": shapes,
                    "fused_tree_hash": LI.tree_hash(fused)[0],
                    "export_tree_hash": LI.tree_hash(a.export)[0] if Path(a.export).is_dir() else "stub"}
        except (Refused, LI.Refused, OSError, ValueError):
            pass
    names = [f"stub.layers.{i // 5}.{MODULES[i % 5]}.weight" for i in range(a.stub_n)]
    return {"fused": fused, "export": Path(a.export), "names": names, "shapes": {k: [64, 64] for k in names},
            "fused_tree_hash": "stub", "export_tree_hash": "stub"}


class Parser(argparse.ArgumentParser):
    """Argument errors exit 6 (contract 1.1: refused, nothing written), not argparse's 2 (2 is a gate refusal in the chain)."""

    def error(self, message):
        self.print_usage(sys.stderr)
        sys.stderr.write(f"{self.prog}: error: {message} (exit 6)\n")
        sys.exit(6)


def main(argv=None):
    ap = Parser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--fused", required=True)
    ap.add_argument("--export", required=True)
    ap.add_argument("--bits", type=int, required=True, choices=(2,), help="2 only (freeze v8: P-22 at 2 bits, QAT-2)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--device", choices=("gpu", "cpu"), default="gpu",
                    help="the device of the reference quantize: the export's (gpu for mlx_lm convert on Metal; see the docstring)")
    ap.add_argument("--cap-gb", type=float, default=CAP_GB)
    ap.add_argument("--mem-every-s", type=float, default=60.0, help=argparse.SUPPRESS)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--stub", action="store_true")
    ap.add_argument("--stub-result", choices=("pass", "fail"), default="pass")
    ap.add_argument("--stub-n", type=int, default=301)
    ap.add_argument("--stub-step-s", type=float, default=0.0)
    ap.add_argument("--stub-fail", choices=("load", "end"), default=None)
    ap.add_argument("--stub-watchdog", choices=("load", "end"), default=None)
    ap.add_argument("--stub-fail-times", type=int, default=None,
                    help="--stub-fail and --stub-watchdog fire on the first N runs (default: M8_STUB_FAIL_TIMES, else 1)")
    a = ap.parse_args(argv)

    def on_term(signum, frame):
        raise Stop(EXIT_SIGTERM, "SIGTERM: stopped, nothing written")
    signal.signal(signal.SIGTERM, on_term)
    t0 = time.monotonic()
    try:
        say(f"P22 START fused={rel(a.fused)} export={rel(a.export)} bits={a.bits} group_size={GROUP} out={rel(a.out)} "
            f"device={a.device} stub={int(a.stub)}")
        if a.stub:
            facts = stub_facts(a)
            if a.dry_run:
                say(f"P22 DRY (stub) {len(facts['names'])} tensors; would write {rel(a.out)}; nothing written")
                return EXIT_PASS
            if Path(a.out).exists():
                return existing(a, facts)
            stub_faults(a, "load")
            tensors = []
            n = len(facts["names"])
            for i, k in enumerate(facts["names"], 1):
                time.sleep(a.stub_step_s)
                bad = a.stub_result == "fail" and i == n
                t = {"name": k, "shape": facts["shapes"][k], "max_abs": 0.25 if bad else 0.0, "codes_equal": not bad, "ok": not bad}
                tensors.append(t)
                say(f"P22 TENSOR i={i}/{n} name={k} shape={'x'.join(map(str, t['shape']))} max_abs={t['max_abs']:.6g} ok={int(t['ok'])}")
            stub_faults(a, "end")
            return write_record(a, facts, tensors, t0, "stub", stub=True)
        facts = inputs(a)
        n = len(facts["names"])
        elems = sum(s[0] * s[1] for s in facts["shapes"].values())
        if a.dry_run:
            say(f"P22 DRY command: work/m8/venv/bin/python scripts/m8_p22.py --fused {rel(a.fused)} --export {rel(a.export)} "
                f"--bits {a.bits} --out {rel(a.out)}")
            say(f"P22 DRY inputs: {n} tensors ({n - 1} layer tensors and the embedding), {elems / 1e9:.2f}e9 elements; the export's "
                f"quantization is bits {a.bits} / {GROUP} / {MODE}; fused tree {facts['fused_tree_hash'][:12]}, export tree "
                f"{facts['export_tree_hash'][:12]}")
            say(f"P22 DRY outputs: {rel(a.out)}" + (" (present: a rerun returns its result)" if Path(a.out).exists() else ""))
            say(f"P22 DRY planned: about {elems / 1e9 * EST_S_PER_GELEM:.0f} s on the {a.device} (a planning figure); nothing "
                f"written, no mlx import, no model loaded")
            return EXIT_PASS
        if Path(a.out).exists():
            return existing(a, facts)
        import mlx.core as mx
        if a.device == "cpu":
            mx.set_default_device(mx.cpu)
        elif not mx.metal.is_available():
            raise Refused("--device gpu, but Metal is not available")
        else:
            mx.set_default_device(mx.gpu)
        watchdog(mx, a.cap_gb, a.mem_every_s)
        fr, er = LI.Reader(facts["fused"]), LI.Reader(facts["export"])
        tensors = []
        for i, k in enumerate(facts["names"], 1):
            t = check_tensor(mx, fr, er, k, a.bits)
            tensors.append(t)
            ma = "none" if t["max_abs"] is None else f"{t['max_abs']:.6g}"
            say(f"P22 TENSOR i={i}/{n} name={k} shape={'x'.join(map(str, t['shape']))} max_abs={ma} ok={int(t['ok'])}")
            mx.clear_cache()
        return write_record(a, facts, tensors, t0, a.device)
    except Refused as e:
        say(f"P22 REFUSED (exit 6): {e}")
        return EXIT_INPUTS
    except Stop as e:
        say(f"P22 END rc={e.code} {e.why}")
        return e.code


if __name__ == "__main__":
    sys.exit(main())
