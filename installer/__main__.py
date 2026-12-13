"""Command line: `python3 -m installer [--dry-run] [--repair] [--mirror DIR] [--manifest PATH] [--with-re-model] [check | launch]`.

The default manifest for a new install is installer/manifest_v5.0.0-preview.3.json (configuration M9). check and launch
honor an explicit --manifest. When it is omitted they read the manifest work/INSTALLED.json names, and fall
back to installer/manifest_v4.1.0.json when that record names none (a v4.1.0 install from before the manifest
field). --with-re-model, with a schema-2 manifest, also installs the v4.1.0 model (RE). Without it, an M9
install does not."""
import argparse
import json
import os
import sys
from pathlib import Path

from . import core
from .core import Env, InstallError, Installer


def build_parser():
    ap = argparse.ArgumentParser(prog="install.sh", description="Install and verify every asset of the release.")
    ap.add_argument("command", nargs="?", choices=["setup", "check", "launch"], default="setup",
                    help="setup (default): install; check: verify the installed assets offline; launch: check, then chat")
    ap.add_argument("--dry-run", action="store_true", help="print the plan; no network, nothing is written")
    ap.add_argument("--repair", action="store_true", help="replace only the assets that fail their check (online)")
    ap.add_argument("--mirror", metavar="DIR", help="take the assets from a local folder (index/, reranker/, "
                    "catalogues/, model/) instead of Hugging Face; no download; the model is verified in place")
    ap.add_argument("--root", default=str(core.ROOT), help="the checkout to install into (default: this one)")
    ap.add_argument("--model-dir", help="where the model folder is (default: models/gemma-4-31b-it-4bit, "
                    "or <mirror>/model)")
    ap.add_argument("--manifest", help="a release manifest other than installer/" + core.DEFAULT_MANIFEST_NAME)
    ap.add_argument("--with-re-model", action="store_true",
                    help="with a schema-2 manifest, also install the v4.1.0 model (RE). Without it, an M9 install does not")
    return ap


def reexec_in_venv(env, argv, force=False):
    """After step 2 the rest runs under .venv/bin/python (huggingface_hub is installed there). force: this run made a new .venv
    (the old one may be the interpreter this process runs from, now set aside), so execute again whatever sys.prefix says."""
    py = str(env.venv_python())
    if env.venv_python().exists() and (force or Path(sys.prefix).resolve() != (env.root / ".venv").resolve()):
        os.execv(py, [py, "-m", "installer", *argv])


def main(argv=None, env=None, execve=os.execve, reexec=True):
    argv = list(sys.argv[1:] if argv is None else argv)
    a = build_parser().parse_args(argv)
    env = env or Env(a.root, a.mirror, a.model_dir)
    try:
        if a.dry_run:
            m = json.loads(Path(a.manifest or core.default_manifest_path()).read_text(encoding="utf-8"))
            nulls = [p for p in core.find_nulls(m) if p not in core.OPTIONAL_NULL]
            for i, line in enumerate(Installer(env, m).plan(), 1):
                print(f"[{i}/9] {line}")
            if nulls:
                print(f"note: the release manifest is not filled in yet ({len(nulls)} values); a real run refuses until it is.")
            print("dry run: nothing was downloaded or written.")
            return 0
        if a.command in ("check", "launch"):
            m = core.manifest_for_installed(env.root, a.manifest)
        else:
            m = core.load_manifest(a.manifest or core.default_manifest_path())
        core.configure_env(env, m, explicit_model_dir=bool(a.model_dir))
        if a.command == "check":
            core.check_assets(env, m)
            core.check_release_setting(env, m)
            core.check_server(env, m)
            print("ok: every asset matches the release manifest and the model is served.")
            return 0
        if a.command == "launch":
            core.launch(env, m, execve)
            return 0
        recorded = a.manifest or str(core.default_manifest_path())
        inst = Installer(env, m, repair=a.repair, manifest_path=recorded, with_re_model=a.with_re_model)
        inst.after_venv = (lambda: reexec_in_venv(env, argv, force=inst.venv_rebuilt)) if reexec else None
        return inst.run()
    except InstallError as e:
        print(e, file=sys.stderr)
        return e.code


if __name__ == "__main__":
    sys.exit(main())
