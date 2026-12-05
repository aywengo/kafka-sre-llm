"""scripts/m8_mech_owner.py (B177, B179 fixes) on SYNTHETIC sealed files only: made here in a temporary folder with eval2's own encrypt
function and a throwaway key. No real .enc file is named, opened or decrypted. The generator pools are built once (the
test seed, the old seed and the two public seeds: about 2 minutes, CPU); the other tests reuse them through a patched
build_pool."""
import collections
import contextlib
import copy
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import eval2  # noqa: E402
import m8_mech_owner as mom  # noqa: E402

TEST_SEED = "0123456789abcdef0123456789abcdef0123"   # hex, 36 digits (the script wants 32 or more)


def jl(rows):
    return "".join(json.dumps(r) + "\n" for r in rows)


class Owner(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        d = cls.d = Path(cls.tmp.name)
        o, e = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(o), contextlib.redirect_stderr(e):
            cls.pool = mom.build_pool(TEST_SEED)   # the real generator, once
            cls.pools = {sd: mom.build_pool(sd) for sd in (mom.OLD_SEED,) + mom.PUBLIC_SEEDS}
        cls.pool_prints = o.getvalue() + e.getvalue()
        cls.key = d / "key"
        eval2.keygen(cls.key)
        os.chmod(cls.key, 0o600)
        cls.seed_file = d / "seed.txt"
        cls.seed_file.write_text(TEST_SEED + "\n")
        os.chmod(cls.seed_file, 0o600)
        cls.chunks = d / "chunks.jsonl"
        cls.chunks.write_text(json.dumps({"path": "p/q.md", "title": "", "text": "some text about brokers"}) + "\n")
        (d / "set.jsonl").write_text(jl([{"id": "s1", "question": "an unrelated synthetic question about nothing in particular"}]))
        cls.sets = d / "sets.json"
        cls.sets.write_text(json.dumps({"version": 1, "sets": [
            {"name": "synthetic", "path": str(d / "set.jsonl"), "kind": "jsonl", "text_fields": ["question"], "n_items": 1}]}))
        cls.n = 0

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def sealed(self, questions):
        Owner.n += 1
        p = self.d / f"sealed{Owner.n}.jsonl.enc"
        p.write_bytes(eval2.encrypt_bytes(jl([{"id": f"H{k}", "question": q, "family": "f", "kind": "k"}
                                              for k, q in enumerate(questions)]).encode(), self.key))
        return p

    def run_main(self, sealed, out=None, seed_file=None, pool=None, extra=()):
        Owner.n += 1
        out = out or self.d / f"out{Owner.n}.jsonl"
        argv = ["--seed-file", str(seed_file or self.seed_file), "--sealed", str(sealed), "--key-file", str(self.key),
                "--out", str(out), "--sets", str(self.sets), "--chunks", str(self.chunks), *extra]
        o, e = io.StringIO(), io.StringIO()
        pool = self.pool if pool is None else pool
        pools = dict(self.pools, **{TEST_SEED: pool})
        with mock.patch.object(mom, "build_pool", lambda seed, catalogues=None: copy.deepcopy(pools[seed])):
            with contextlib.redirect_stdout(o), contextlib.redirect_stderr(e):
                rc = mom.main(argv)
        return rc, o.getvalue(), e.getvalue(), Path(out)

    def public(self):
        with mock.patch.object(mom, "build_pool", lambda seed, catalogues=None: copy.deepcopy(self.pools[seed])):
            return mom.public_keys()

    def rows(self, out):
        return [json.loads(l) for l in out.read_text().splitlines()]

    def test_planted_sealed_question_is_excluded(self):
        rc, so, se, out0 = self.run_main(self.sealed(["nothing equal to any pool question here"]))
        self.assertEqual(rc, 0, so + se)
        base = self.rows(out0)
        self.assertEqual(len(base), 100)
        self.assertEqual(collections.Counter(r["kind"] for r in base), collections.Counter(mom.QUOTAS))
        self.assertEqual([r["id"] for r in base], sorted(r["id"] for r in base))
        self.assertEqual({r["seed"] for r in base}, {mom.SEED_PLACEHOLDER})
        x = base[0]
        # a second planted question equal to an output item only under the check's normalisation (underscores, case)
        y = next((r for r in base[1:] if "_" in r["question"] and r["kind"] != x["kind"]), None)
        self.assertIsNotNone(y, "no output item has an underscore in its question")
        planted = [x["question"].upper(), y["question"].replace("_", " ")]
        self.assertNotEqual(mom.norm_b126(planted[1]), mom.norm_b126(y["question"]))
        self.assertEqual(mom.norm_check(planted[1]), mom.norm_check(y["question"]))
        rc, so, se, out1 = self.run_main(self.sealed(planted))
        self.assertEqual(rc, 0, so + se)
        new = self.rows(out1)
        self.assertEqual(len(new), 100)
        ids = {r["id"] for r in new}
        self.assertNotIn(x["id"], ids)
        self.assertNotIn(y["id"], ids)
        qn = {mom.norm_check(r["question"]) for r in new}
        self.assertTrue(all(mom.norm_check(q) not in qn for q in planted))
        self.assertEqual(collections.Counter(r["kind"] for r in new), collections.Counter(mom.QUOTAS))
        self.assertIn("equal_sealed_either 2", so)
        self.assertIn("equal_sealed_b126_norm 1", so)
        self.assertIn("equal_sealed_check_norm 2", so)

    def test_nothing_secret_is_printed_and_only_out_is_written(self):
        sealed = self.sealed(["nothing equal to any pool question here"])
        tdir = Path(tempfile.mkdtemp(dir=self.d))
        before = sorted(p.name for p in self.d.iterdir())
        old_tmp, old_cwd = tempfile.tempdir, os.getcwd()
        tempfile.tempdir = str(tdir)
        os.chdir(tdir)
        try:
            rc, so, se, out = self.run_main(sealed)
        finally:
            os.chdir(old_cwd)
            tempfile.tempdir = old_tmp
        self.assertEqual(rc, 0)
        self.assertEqual(sorted(p.name for p in tdir.iterdir()), [])            # no temporary folder or file, no file in cwd
        self.assertEqual(sorted(p.name for p in self.d.iterdir()), sorted(before + [out.name]))
        text = so + se
        self.assertNotIn(TEST_SEED, text)
        self.assertNotIn(TEST_SEED, out.read_text())
        self.assertNotRegex(text, r"a1-[a-z_0-9]+-\d{3}")
        for i in self.pool:
            self.assertNotIn(i["id"], text)
            self.assertNotIn(i["question"][:40], text)
            self.assertNotIn(i["family"], text)
        self.assertRegex(so, r"sha256 [0-9a-f]{64}")
        self.assertIn("pool %d;" % len(self.pool), so)

    def test_build_pool_prints_nothing(self):
        self.assertEqual(self.pool_prints, "")
        self.assertEqual(len(self.pool), len({i["id"] for i in self.pool}))

    def test_seed_file_inside_the_repository_is_refused(self):
        sealed = self.sealed(["x question that equals nothing"])
        for p in (ROOT / "scripts" / "no_such_seed_file.txt", "scripts/no_such_seed_file.txt", ROOT / "work" / "x" / ".." / "s.txt"):
            rc, so, se, out = self.run_main(sealed, seed_file=p)
            self.assertEqual(rc, 1)
            self.assertIn("inside the repository", se)
            self.assertFalse(out.exists())

    def test_existing_out_is_refused(self):
        sealed = self.sealed(["x question that equals nothing"])
        out = self.d / "exists.jsonl"
        out.write_text("keep me\n")
        rc, so, se, _ = self.run_main(sealed, out=out)
        self.assertEqual(rc, 1)
        self.assertIn("exists", se)
        self.assertEqual(out.read_text(), "keep me\n")

    def test_quota_shortfall_exits_2_and_writes_nothing(self):
        sealed = self.sealed(["x question that equals nothing"])
        pool = [i for i in self.pool if i["kind"] != "is_real"]
        rc, so, se, out = self.run_main(sealed, pool=pool)
        self.assertEqual(rc, 2)
        self.assertFalse(out.exists())
        self.assertRegex(so, r"is_real\s+0 /\s+14  SHORT by 14")
        self.assertIn("nothing written", so)
        self.assertIn("NO rerun", so)
        self.assertEqual(len([p for p in self.d.iterdir() if p.name.startswith("out") and p.stat().st_size == 0]), 0)

    def test_unreadable_sealed_file_fails_closed(self):
        junk = self.d / "junk.jsonl.enc"
        junk.write_bytes(b"not an encrypted file")
        rc, so, se, out = self.run_main(junk)
        self.assertEqual(rc, 1)
        self.assertFalse(out.exists())
        self.assertIn("could not be read", se)

    def test_same_pool_same_bytes(self):
        # the output rows carry no seed; the same pool and sealed file give the same bytes (deterministic given the seed)
        sealed = self.sealed(["x question that equals nothing"])
        _, so1, _, o1 = self.run_main(sealed)
        _, so2, _, o2 = self.run_main(sealed)
        self.assertEqual(o1.read_bytes(), o2.read_bytes())

    def test_selection_orders(self):
        sealed = self.sealed(["x question that equals nothing"])
        _, _, _, by_id = self.run_main(sealed, extra=("--selection", "id"))
        _, _, _, shuf = self.run_main(sealed)
        ids_id, ids_sh = [r["id"] for r in self.rows(by_id)], [r["id"] for r in self.rows(shuf)]
        kept, _ = mom.exclusions(self.pool, mom.load_open(), {"x question that equals nothing"}, self.public())
        first = []
        for k, n in mom.QUOTAS.items():
            first += [i["id"] for i in sorted(kept, key=lambda i: i["id"]) if i["kind"] == k][:n]
        self.assertEqual(ids_id, sorted(first))           # B126's selection: the first n of each kind by id
        self.assertNotEqual(ids_sh, ids_id)               # the shuffle (private seed) picks others
        self.assertEqual(len(ids_sh), 100)

    # ---- B179 ----
    def test_old_and_public_pool_questions_are_not_in_the_output(self):
        rc, so, se, out = self.run_main(self.sealed(["x question that equals nothing"]))
        self.assertEqual(rc, 0, so + se)
        excluded = set()
        for pool in self.pools.values():
            for i in pool:
                excluded |= {mom.norm_b126(i["question"]), mom.norm_check(i["question"])}
        self.assertEqual(len(self.pools), 3)
        rows = self.rows(out)
        for r in rows:
            self.assertNotIn(mom.norm_b126(r["question"]), excluded)
            self.assertNotIn(mom.norm_check(r["question"]), excluded)
        self.assertRegex(so, r"equal_public_pool [1-9]\d*")
        # and the same item set shows nothing of the private pool's seed-independent part: every output question is
        # absent from every public pool, by construction of the exclusion
        self.assertEqual(len(rows), 100)

    def test_quotas_are_constants_and_do_not_depend_on_the_sealed_file(self):
        self.assertEqual(dict(mom.QUOTAS), {"name_setting": 40, "fix_manifest": 19, "error_name": 15, "write_resource": 11,
                                             "is_real": 14, "write_command": 0, "argocd_command": 0, "connect_rest": 1,
                                             "version_trap": 0})
        self.assertEqual(sum(mom.QUOTAS.values()), 100)
        pool = self.pool
        planted = [i["question"] for i in pool[:5]]
        counts = []
        for q in (["x question that equals nothing"], planted, [i["question"] for i in pool[5:60]]):
            rc, so, se, out = self.run_main(self.sealed(q))
            self.assertEqual(rc, 0, so + se)
            counts.append(collections.Counter(r["kind"] for r in self.rows(out)))
        for c in counts:
            self.assertEqual(c, collections.Counter({k: n for k, n in mom.QUOTAS.items() if n}))

    def test_weak_or_malformed_seed_files_are_refused(self):
        sealed = self.sealed(["x question that equals nothing"])
        for n, text in enumerate(["abc123\n", "0123456789abcdef0123456789abcde\n",     # too short (31)
                                  "0123456789ABCDEF0123456789ABCDEF\n",               # upper case
                                  "zz23456789abcdef0123456789abcdef\n",               # not hex
                                  "0123456789abcdef 0123456789abcdef\n", "", "\n"]):
            f = self.d / f"badseed{n}.txt"
            f.write_text(text)
            os.chmod(f, 0o600)
            rc, so, se, out = self.run_main(sealed, seed_file=f)
            self.assertEqual(rc, 1, text)
            self.assertIn("32 or more lower-case hex", se)
            self.assertFalse(out.exists())
            self.assertNotIn(text.strip() or "\0", se)
        ok = self.d / "okseed32.txt"
        ok.write_text("0123456789abcdef0123456789abcdef\n")
        os.chmod(ok, 0o600)
        self.assertEqual(mom.read_seed(ok), "0123456789abcdef0123456789abcdef")

    def test_seed_file_mode_644_is_refused(self):
        sealed = self.sealed(["x question that equals nothing"])
        f = self.d / "seed644.txt"
        f.write_text(TEST_SEED + "\n")
        for mode in (0o644, 0o640, 0o604):
            os.chmod(f, mode)
            rc, so, se, out = self.run_main(sealed, seed_file=f)
            self.assertEqual(rc, 1, oct(mode))
            self.assertIn("readable by group or others", se)
            self.assertNotIn(TEST_SEED, se + so)
            self.assertFalse(out.exists())

    def test_non_utf8_seed_file_prints_none_of_its_bytes(self):
        sealed = self.sealed(["x question that equals nothing"])
        f = self.d / "seed_bin.txt"
        f.write_bytes(b"0123456789abcdef0123456789abcd\xa3\xa3\n")
        os.chmod(f, 0o600)
        rc, so, se, out = self.run_main(sealed, seed_file=f)
        self.assertEqual(rc, 1)
        for bad in ("0xa3", "byte", "0123456789abcdef", "utf", "position", "codec"):
            self.assertNotIn(bad, (so + se).lower() if bad.islower() else so + se)
        self.assertIn("could not be read as ASCII text", se)
        self.assertFalse(out.exists())

    def test_each_sealed_file_is_checked_on_its_own(self):
        good = self.sealed(["x question that equals nothing"])
        Owner.n += 1
        empty = self.d / f"sealed{Owner.n}.jsonl.enc"      # decrypts fine but holds no question
        empty.write_bytes(eval2.encrypt_bytes(jl([{"id": "H0", "text": "no question field"}]).encode(), self.key))
        for files in ([good, empty], [empty, good]):
            argv_out = self.d / f"outeach{Owner.n}.jsonl"
            Owner.n += 1
            with mock.patch.object(mom, "build_pool", lambda seed, catalogues=None: copy.deepcopy(self.pool)):
                o, e = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(o), contextlib.redirect_stderr(e):
                    rc = mom.main(["--seed-file", str(self.seed_file), "--sealed", *map(str, files), "--key-file",
                                   str(self.key), "--out", str(argv_out), "--sets", str(self.sets), "--chunks", str(self.chunks)])
            self.assertEqual(rc, 1)
            self.assertIn("holds no question", e.getvalue())
            self.assertFalse(argv_out.exists())

    def test_catalogue_mismatch_is_refused(self):
        cat = self.d / "cats"
        shutil.copytree(mom.CATALOGUES, cat)
        victim = cat / "argocd.json"      # the hash covers the named catalogue files only
        victim.write_bytes(victim.read_bytes() + b" ")
        with self.assertRaises(mom.OwnerError) as cm:
            mom.build_pool(TEST_SEED, catalogues=cat)
        self.assertIn("catalogue hash differs", str(cm.exception))
        self.assertEqual(mom.CATALOGUE_HASH[:8], "e319653a")
        self.assertEqual(len(mom.CATALOGUE_HASH), 64)

    def test_current_catalogues_have_the_recorded_hash(self):
        import eval2_items_a1 as a1
        self.assertEqual(a1.catalogue_hash(str(mom.CATALOGUES)), mom.CATALOGUE_HASH)


if __name__ == "__main__":
    unittest.main()
