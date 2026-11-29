# Laptop tests: plan for the Owner

> **Not a release step from v4.1.0** (the Owner's decision W67 of M7, 2026-11-29). Laptop tests and laptop
> qualification have left the release process, because versions will ship for different laptop hardware. This plan
> stays as an optional measurement of one hardware target, here a 32 to 36 GB Apple Silicon laptop. Its results are
> reported for that hardware, each bar measured or "not measured", and they hold back no release.
>
> **What stays a release step:** the installer acceptance in a fresh macOS VM (`GOAL.md`, "Installs and works
> offline"). It tests the installer, not a laptop. Step 3b below is v4.0.1's acceptance (installer A), kept as its
> record. From v4.1.0 the acceptance's cases and pass rules are in the v4.1.0 model card
> (`model_cards/kafka-sre-v4.0.0.md`, section 2, "The installer").

Purpose: measure the real bars of `GOAL.md` ("What fits on a working laptop means") on a 32 to 36 GB Apple
Silicon laptop. You run the steps; the script `scripts/laptop_bench.py` times, samples memory, writes one folder, and
`bundle` builds a scrubbed folder (and `SUMMARY.md`) to send back.

The question sets are **open development items** (`eval/m4/laptop/ids.json`: the 30 judged scenarios of
`eval/m4/b1/items.jsonl`, and 60 open mechanical items of `eval/m4/open/tier_a.jsonl`, drawn over the nine kinds
among the items the Mac Studio's 4-bit run answered). Nothing under `eval/hidden/` is used. Laptop numbers on these
items are speed, memory and scorer-agreement measurements, not quality decisions.

## What is measured, and the bar

| # | Question | Measured by | Bar (`GOAL.md`) |
|---|---|---|---|
| 1 | Install | `install-check --run`, per step; the model download is reported apart, with its size | one command sequence, under 30 min |
| 2 | Offline | every child process runs with `HF_HUB_OFFLINE=1` and `TRANSFORMERS_OFFLINE=1`; non-local sockets of our processes are looked for with `lsof` during the runs; the default route is recorded (Wi-Fi off) | nothing needs the network after install |
| 3 | Memory | resident memory (`ps`) of oMLX, the service or the one-shot process; system used memory (`vm_stat`), swap (`sysctl vm.swapusage`), pressure (`sysctl kern.memorystatus_vm_pressure_level`, `memory_pressure`); weights on disk | about 20 GB held; weights 15 to 17 GB (an estimate to verify) |
| 4 | Speed | wall time per answer, time to the first words (service, streamed), tokens per second, the split search terms / retrieval and rerank / answering; default and strict; with and without `--check`; cold and warm; service against one-shot | median under 60 s in default mode; first words reported, not gated |
| 5 | Sustained use | 30 questions in a row, on power and on battery; `pmset -g batt` and `pmset -g therm` before, every 5 questions, and after | no gate in `GOAL.md`; the script flags a last-10 median more than 20 % above the first-10 median (a threshold set here) |
| 6 | A working laptop | the same short set while your usual applications are open | same 60 s bar |
| 7 | Same answers as the reference machine | the mechanical scorer on 60 open items against the stored result of the Mac Studio's 4-bit run (`s6-A1`) | difference under 5 points is flagged as a pass; a larger one means the build or the quantisation differs |

For comparison, on the Mac Studio (oMLX 0.8.0, `Qwen3.8-27B-4bit`, 3 to 10 questions per figure, not the reference
laptop): load 6.4 s; the server held 15.7 GB with the model loaded alone (its own estimate; 16.9 GB in a later
check); answer step median 34.9 s at 22 to 25 tokens/s; retrieval and rerank 8.5 to 11 s per question in a fresh
`ask`, 4.4 s when the index and reranker stay loaded; median 70.8 s per answer in default mode and 47.2 s in strict
mode (10 questions each, one-shot `ask`). The retrieval and the model are the same on the laptop; the laptop will be
slower per token.

## Before you start

- Apple Silicon Mac, 32 to 36 GB, macOS recent, Python 3.10 or newer (`python3 --version`), `git`, 45 GB free disk.
- Power adapter connected, battery above 90 %, the laptop idle and cool, no models loaded by other tools.
- A choice of serving option (A or B below). You can do both; use a separate `--out` folder for each.
- On the Mac Studio, once (the catalogues are not published; they are needed for `--check` and for the scorer):
  `tar czf catalogues.tgz -C work/m4 catalogues`. Copy that file to the laptop. Compare the hash line printed by
  `python -m kafka_sre_rag verify` with `work/m4/catalogues/CATALOGUES.json` there.
- The files of this work package (`agents/laptop-tests.md`, `scripts/laptop_bench.py`, `tests/test_laptop_bench.py`,
  `eval/m4/laptop/ids.json`) must be in the checkout you use (committed by the conductor, or copied).

All commands run from the repository root. Use one output folder for the whole session; the options you give to the
first command are stored in `<out>/config.json` and the later phases reuse them. Below, `OUT=out/laptop/run1`.

## Serving options

**A. oMLX with the 4-bit model (the reference setup of `GOAL.md`).** The runtime's OpenAI-compatible backend talks to
oMLX at the address from the environment.

- Install and start oMLX as its own documentation says (not documented in this repository, not verified here), with
  its model directory pointing at the folder that holds the 4-bit model (step 3 downloads it to
  `models/Qwen3.8-27B-4bit`).
- `export OMLX_URL=http://localhost:<port>/v1` (the port oMLX shows) and, if oMLX requires one, `export OMLX_API_KEY=...`.
  Neither value is written to any file.
- The model name is the id oMLX lists: `curl -s $OMLX_URL/models` (add `-H "Authorization: Bearer $OMLX_API_KEY"` if
  needed). On the Mac Studio it was `Qwen3.8-27B-4bit`; on your laptop it may differ, so it is the parameter
  `--model`. The runtime itself stops with a list of names when the name is not on the server.
- Thinking is switched off through the request: the script's default is
  `--extra-body '{"chat_template_kwargs": {"enable_thinking": false}}'` (the form used in the S6 runs). Pass another
  `--extra-body` only if your oMLX needs it.
- Parameters: `--backend openai --model <name> --weights-dir models/Qwen3.8-27B-4bit`.

**B. In-process mlx-lm (no server).** The model is a local folder; `--model` is that path.

- Parameters: `--backend mlx --model models/Qwen3.8-27B-4bit --weights-dir models/Qwen3.8-27B-4bit`.
  mlx-lm is installed by `requirements.txt` (the runtime's `MLXGenerator` calls `mlx_lm.load` and
  `stream_generate`, and builds the prompt with `enable_thinking=False`).
- Use a local folder, not a Hugging Face name: a name makes mlx-lm look on the network.
- The model then lives in the process of `ask` (loaded again for every one-shot question) or of `serve` (once).
  This path was measured only with the full-precision base model; with the 4-bit build it is untested.

Both options use the same model repository for the download, `mlx-community/Qwen3.8-27B-4bit`
(`--model-repo` changes it).

**Release configuration R (Gemma 4 31B 4-bit with lookup cards; M7 W33, W37).** The release model is no longer the
Qwen default above. `--config R` (given on every phase, or only on the first one: the folder remembers it) reads the
model name, the request body, the model repository `mlx-community/gemma-4-31b-it-4bit` at its pinned commit and the
`--lookup-cards` flag from `eval/m7/release_test/configs.json` (its sha256 is checked; `--configs-sha256` if the file was
changed on purpose) and uses exactly them in every phase; `--model`, `--extra-body`, `--model-repo`, `--max-tokens` or
`--k` other than R's are refused, and one output folder holds one configuration. The one-shot command is the `ask_command`
of that file. **The service has no lookup cards**, so with R the speed, sustained and memory phases run one-shot only
(`speed` has the single condition `oneshot-default`; `sustained` uses `--runtime oneshot`; `memory` asks its three questions
one-shot), and `SUMMARY.md` says so; there are no first-word, service cold start or idle-service figures. `install-check --run`
downloads the pinned commit into `models/gemma-4-31b-it-4bit` (`--revision` is added). Serving parameters for R are
only `--weights-dir models/gemma-4-31b-it-4bit` (and `OMLX_URL`, with the model on the server under the name in the file).
Without `--config` the Qwen defaults of this plan apply unchanged.

## Steps

Times are ranges, with the basis in the last section. Each step prints one line per item and can be run again: a
finished item is skipped.

0. **Smoke, before anything long.** Once the install (step 3) and your serving option are in place, send one
   question through the service: `.venv/bin/python scripts/laptop_bench.py --out OUT [serving parameters] speed
   --conds service-default --n-service 1`, then `... bundle`. It must produce a filled `OUT/SUMMARY.md` (a time, the
   first words, the memory row). If it does not, stop and send the output; nothing below is worth starting. Use a
   separate `--out` (for example `out/laptop/smoke`) so the real folder starts clean. 3 to 6 min.

1. **Clone, with the network on.** `time git clone <your remote> kafka-sre-llm && cd kafka-sre-llm` (note the time;
   add it to the install figure by hand). Put `catalogues.tgz` in place:
   `mkdir -p work/m4 && tar xzf /path/to/catalogues.tgz -C work/m4`. 1 to 2 min.

2. **Preflight** (no model, no network): what is present and what is missing.
   `python3 scripts/laptop_bench.py --out OUT preflight` (with your serving parameters from above on this first
   command). Before the venv exists (before step 3) the Python packages (httpx, sentence_transformers, torch) are
   listed as missing: that is expected, because the system Python is not the venv. Missing items that are listed as
   required must be fixed after step 3, then run it again. From step 3 on, use `.venv/bin/python` for every phase.
   1 min.

3. **Install, timed.** `python3 scripts/laptop_bench.py --out OUT [serving parameters] install-check --run`.
   The sequence, each step timed (`OUT/install/steps.jsonl`):
   `python3 -m venv .venv`; `.venv/bin/pip install -r requirements.txt`; `hf download aywengo/kafka-sre-docs-index-v3
   --repo-type dataset --local-dir idx`, checksum, copy to `work/v3/chunks_s1.jsonl`; `hf download BAAI/bge-reranker-v2-m3
   --revision <frozen revision>`; `hf download mlx-community/Qwen3.8-27B-4bit --local-dir models/Qwen3.8-27B-4bit`;
   `python -m kafka_sre_rag verify`. The pip step counts as install time; the three downloads are reported as
   download time with their sizes. Bar: install time (without the downloads) under 30 min. After it, start oMLX (option
   A) and make sure it lists the model. 15 to 40 min, mostly the download (about 16 GB for the model).

3b. **v4.0.1 installer acceptance (installer A, `GOAL.md` "Installs and works offline"; replaces the hand-typed
   sequence of step 3 for the release configuration RE: lookup cards and fact entries, W43).** On a new macOS user
   account on the Mac Studio (empty home, no Hugging Face cache). Per the Owner's decision W51, this run is
   the content of v4.0.1. Fill in the table at the end as you go. (Errata from the W53 acceptance, run in a macOS VM,
   are folded into the text below.)
   - **A new account.** Keep the oMLX owner's account logged in, by Fast User Switching, and do not log out (oMLX stops
     if you do). Wi-Fi off is machine-wide; the loopback server keeps working.
   - **(a) The code.** In the new account's home (not in Documents or Desktop):
     `git clone -b release/v4.0.1 /Users/Shared/kafka-sre-llm-v4.0.1.bundle kafka-sre-llm`, then `cd kafka-sre-llm`.
   - **(b) The keys.** The installer and the runtime read `OMLX_URL` and `OMLX_API_KEY` from the environment only;
     nothing reads `~/.config/kafka-sre-llm/` in the new account. In every terminal of the test, run
     `export OMLX_URL='...' OMLX_API_KEY='...'`. Never put the key in the repository. oMLX keeps running from the
     Owner's account, on loopback.
   - **(c) The install.** **Python first.** macOS's own `/usr/bin/python3` is 3.9.6, and the preflight stops with
     "error: Python 3.10 or newer is needed." and exit 2. Install Python 3.13: python.org's macOS installer, which gives
     `/usr/local/bin/python3.13`, or Homebrew's `python@3.13` at `/opt/homebrew/bin/python3.13`. (Homebrew's default
     `python3`, 3.15, was never tested.) Start the install with `PYTHON=<that path>`, both in the `--dry-run` and in the
     logged pipe below. A Terminal opened after python.org's installer finds its `python3` (3.13) by itself, but naming
     it is the tested way. python.org's "Install Certificates" is not needed. After the install, `check`, `--repair` and
     `./kafka-sre.sh` use `.venv` by themselves, so they need no `PYTHON=`.

     `PYTHON=<that path> ./install.sh --dry-run` (no network; prints the nine steps), then `PYTHON=<that path> ./install.sh`. With no
     mirror it downloads about 17 GB of model weights, about 2.1 GB of reranker, the index, the fact entries (the
     public dataset `aywengo/kafka-sre-fact-entries-v4` at revision 45e2a57b) and the pip packages. The installer
     prints a line per step, `[1/9]` to `[9/9]`, and no times; a
     `warning: OMLX_URL is not on this machine ...` line appears only if the server is not on this machine. To get
     the clock time of each line, run the install through this pipe (this step assumes zsh, the macOS default):

     `PYTHON=<that path> ./install.sh 2>&1 | while IFS= read -r l; do printf '%s %s\n' "$(date +%T)" "$l"; done | tee install.log; echo "install.sh exit code: $pipestatus[1]"`

     The last line shows the installer's own exit code (in bash, write `${PIPESTATUS[0]}` instead of
     `$pipestatus[1]`; it must be read right after the pipe, on the same line). The clock time of a line is when it was
     printed, that is, the end of that step; the start of a step is the time of the line before. Also note each
     step's bytes (from the sizes above). In the log, steps "[1/9]" and "[2/9]" appear twice, because the installer
     restarts itself in the new venv, and "index" and "entries" are both numbered "[3/9]". Neither is an error.
   - **(d) The check.** Nothing has to be loaded by hand. oMLX runs in the Owner's account and
     already has `gemma-4-31b-it-4bit` at the same commit 696d436c; `./install.sh check` only needs the server to list
     that model, and the first question loads it. The copy in the new account's `models/gemma-4-31b-it-4bit` is the
     one the installer verifies, and the one case 7 changes. Run `./install.sh check`. Pass: it prints `ok:` and
     exits 0.
   - **(e) The answer, network off.** Wi-Fi off as in step 4. Run `./kafka-sre.sh` and ask one turn, the fixed public
     question, written out in full: `How do I check consumer lag?`. Pass criteria:
     - an answer is printed (this is all the launcher's answer has to do, offline);
     - `lsof -i -n -P` during the answer shows no outbound connection except the model endpoint. To sample it, open a
       second terminal with the same exports before you ask, start
       `while sleep 5; do date +%T; lsof -i -n -P -a -c python -c Python; done > lsof.log` (python.org's binary is named
       `Python`), and stop it with Ctrl-C after the answer.

     End the chat with `exit`, `quit` or Ctrl-D. An empty line is ignored; it does not end the chat.

     The launcher's chat output carries no sources, so the evidence is read from a second, single question with the
     release configuration's flags (arm RE of `eval/m7/release_test/configs.json`, `ask_command`), the network still
     off, writing `answer.json` (the model name is the one oMLX serves; `OMLX_URL` and the key are in the
     environment as in (b)):

     `HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python -m kafka_sre_rag ask --backend openai --model gemma-4-31b-it-4bit --extra-body '{"chat_template_kwargs": {"enable_thinking": false}}' --lookup-cards --kb-entries --json "How do I check consumer lag?" > answer.json`

     `answer.json` lists `sources` with a path and a title, and no chunk ids. Map them to the index with this
     snippet (run it from the repository folder). Fact entries (titles that start with `Fact entry:`) are not index
     chunks; they are listed apart and are not checked against the index:

     ```
     .venv/bin/python - answer.json <<'PY'
     import json, sys
     idx = {}
     for l in open("work/v3/chunks_s1.jsonl"):
         c = json.loads(l)
         idx.setdefault((c["path"], c["title"]), []).append(c["id"])
     want = {"42954a01d0559329", "09cb0483fda34388", "9362257a9f372398"}
     found, n_chunk, n_entry, bad = set(), 0, 0, 0
     for s in json.load(open(sys.argv[1]))["sources"]:
         ids = idx.get((s["path"], s["title"]))
         if s["title"].startswith("Fact entry:"):
             n_entry += 1
             print("entry  -    ", "-", s["title"][:70])
         elif ids:
             n_chunk += 1
             found |= want & set(ids)
             print("chunk  ", ",".join(ids), "PASS", s["title"][:70])
         else:
             bad += 1
             print("chunk  -    ", "FAIL", s["path"], s["title"][:70])
     print(f"{n_chunk} chunks, {n_entry} entries, {bad} FAIL")
     print("supporting chunk cited:", "yes" if found else "no", sorted(found))
     PY
     ```

     (Strip the five spaces of indentation if you paste it by hand.) Per source it prints its kind (chunk or entry),
     the chunk id, and PASS, or FAIL for a chunk source that is not in the index. A title can map to more than one
     id (two chunks of the same file with the same title); the snippet lists them all. Pass rule: "the answer cites evidence from the
     documentation index" means that the sources of the answer from `ask --json`, with RE's flags and the network
     off, include at least one of `42954a01d0559329`, `09cb0483fda34388` and `9362257a9f372398`; the snippet's last
     line says `supporting chunk cited: yes`. (A FAIL line, a chunk source that is not in the index, is reported in
     the table, and it is not part of this rule.) The three ids are the chunks of the shipped index in the prompt for this question whose text gives
       `kafka-consumer-groups.sh --describe --group ...` with the `LAG` column: `42954a01d0559329` (runbooks,
       "Checking consumer position and managing consumer groups"), `09cb0483fda34388` (apache-kafka, "Managing
       consumer groups") and `9362257a9f372398` (apache-kafka, "Mirroring data between clusters &
       Geo-replication", which holds the "Checking consumer position" section).
   - **Network on again.** After (e), turn Wi-Fi back on. The `check` and the launcher of every case in (f) work
     either way, but the repairs need the network.
   - **(f) Missing and corrupt assets.** Nine cases (1 to 7, 8a and 8b), each from the good install, one at a time. After each, run
     `./install.sh check` and `./kafka-sre.sh`: each must print its message, exit with code 2 and give no answer.
     The expected message starts with:

     | # | Case | The message starts with |
     |---|---|---|
     | 1 | delete `work/v3/chunks_s1.jsonl` | `error: the documentation index is missing (work/v3/chunks_s1.jsonl).` |
     | 2 | change one byte of `work/v3/chunks_s1.jsonl` | `error: the documentation index does not match this release (sha256` |
     | 3 | delete `work/m7/kb/entries_index.jsonl` | `error: the fact entries index is missing (work/m7/kb/entries_index.jsonl);` |
     | 4 | change one byte of `work/m7/kb/entries_index.jsonl` | `error: the fact entries index does not match this release (sha256` |
     | 5 | delete the reranker cache `~/.cache/huggingface/hub/models--BAAI--bge-reranker-v2-m3` (see the note below the table) | `error: the reranker BAAI/bge-reranker-v2-m3 at revision 953dc6f6 is not in the local cache.` |
     | 6 | delete `work/m4/catalogues` | `error: the reference catalogues are missing (work/m4/catalogues);` |
     | 7 | change one byte of a model weight file | `error: model-0000N-of-00004.safetensors of mlx-community/gemma-4-31b-it-4bit does not match commit 696d436c (sha256 differs).` (N is the file you changed) |
     | 8a | `OMLX_URL` points to a closed loopback port | `error: the model server at OMLX_URL is not reachable (or OMLX_URL is not set).` |
     | 8b | `OMLX_URL` points to a loopback stub that serves another model | `error: the model server at OMLX_URL serves no model named gemma-4-31b-it-4bit.` |

     **Case 5 and the entries repairs download nothing.** With the installed huggingface_hub, the reranker folder holds
     only links into the shared `~/.cache/huggingface/hub/blobs/` store. Deleting it removes about 350 KB, not 2.1 GB,
     and its repair re-links the files and downloads nothing. The same holds for the repairs of cases 3 and 4 (the
     entries). Detection and repair are tested, a re-download is not; the case 7 repair is the real re-download, about
     2.3 GB.

     **Changing one byte (cases 2, 4 and 7).** The installed files are read-only (mode 444), so a plain edit fails.
     This command flips the last byte of a file (XOR with 1) by writing a changed copy in place of the original
     (the original is removed first, so a link is replaced and never written through; the file mode is kept). Put
     it in the shell once:

     `FLIP='import os,sys;p=sys.argv[1];m=os.stat(p).st_mode;b=bytearray(open(p,"rb").read());b[-1]^=1;os.unlink(p);open(p,"wb").write(b);os.chmod(p,m)'`

     Then, from the repository folder:
     - case 2: `.venv/bin/python -c "$FLIP" work/v3/chunks_s1.jsonl`
     - case 4: `.venv/bin/python -c "$FLIP" work/m7/kb/entries_index.jsonl`
     - case 7: `.venv/bin/python -c "$FLIP" models/gemma-4-31b-it-4bit/model-00004-of-00004.safetensors`. This is the
       smallest weight file of `mlx-community/gemma-4-31b-it-4bit` at commit 696d436c (the manifest lists four
       `.safetensors` files; it records their sha256 and not their sizes; this one is 2,316,480,497 bytes, about
       2.3 GB, as the Mac Studio's copy of the same files). Case 7's message names `model-00004-of-00004.safetensors`.
       `./install.sh --repair` deletes that one file and downloads it again (about 2.3 GB, online).

     Running the same command a second time flips the byte back, which restores the good file without a download
     (and `--repair` restores it from the network, the repair of (g)).

     **Cases 8a and 8b** change only the environment of the two commands (`./install.sh check` and `./kafka-sre.sh`),
     and nothing installed. They never reach the real model server, and nothing is unloaded. Unloading the model in
     oMLX is not an error, because the next question loads it, so it is not a case.
     - 8a: use `http://127.0.0.1:9` (the discard port; nothing listens on it). Check that it is closed first:
       `nc -z 127.0.0.1 9; echo "nc exit code: $?"` must print 1. Then
       `OMLX_URL=http://127.0.0.1:9 ./install.sh check; echo "exit code: $?"`, and the same with `./kafka-sre.sh`
       in place of `./install.sh check`. Each prints the "not reachable" message, exits 2 and gives no answer. (If
       the port is not closed on your machine, choose another and check it the same way.)
     - 8b: start a stub that serves `GET /v1/models` with `{"data":[{"id":"some-other-model"}]}` on 127.0.0.1 at a
       free port (it writes the port to `stub.port`, and its process id to `stub.pid`; zsh or bash):

       ```
       python3 - <<'PY' &
       import http.server, json
       class H(http.server.BaseHTTPRequestHandler):
           def do_GET(self):
               b = json.dumps({"data": [{"id": "some-other-model"}]}).encode()
               self.send_response(200)
               self.send_header("Content-Type", "application/json")
               self.send_header("Content-Length", str(len(b)))
               self.end_headers()
               self.wfile.write(b)
           def log_message(self, *a):
               pass
       s = http.server.HTTPServer(("127.0.0.1", 0), H)
       open("stub.port", "w").write(str(s.server_address[1]))
       s.serve_forever()
       PY
       echo $! > stub.pid
       ```

       The stub needs several seconds to write `stub.port` (HTTPServer looks up the host name). Wait until the file
       exists (`until [ -s stub.port ]; do sleep 1; done`), then
       `env -u OMLX_API_KEY OMLX_URL=http://127.0.0.1:$(cat stub.port) ./install.sh check; echo "exit code: $?"` and the
       same with `./kafka-sre.sh`. (`env -u` keeps your key from being sent to the stub.) Each prints the
       "serves no model named" message, exits 2 and gives no answer. Then stop the stub:
       `kill $(cat stub.pid); rm stub.port stub.pid`.

     **Restoring between cases** (network on):
     - after a delete case (1, 3, 5, 6), run `./install.sh --repair` before the next case. Note its time (use the
       pipe of (c)) and that it fetched only what failed (the other steps say `skipped`);
     - a byte flip (cases 2, 4, 7) is undone by running the same command again, without a download. Also run
       `./install.sh --repair` once for case 4 and once for case 2, before undoing the flip, to test the repair of a
       changed file (it replaces the read-only file; it must not crash).
   - **(g) The repairs.** (g) is the record of these runs of `./install.sh --repair` (online): one per delete case
     (1, 3, 5, 6), one for case 4 and one for case 2, and one for case 7, each with its message, exit code (0), time,
     and the steps that fetched something. Each must fix its case and fetch only what failed. The case 7 repair deletes
     the changed weight file and downloads it again, about 2.3 GB; the repairs of cases 3, 4 and 5 download nothing (see
     the note on case 5).
   - **(h) The acceptance template.** Fill in one row per step and per case, then send the table back.

     | Step or case | Clock time of the line (from the pipe) | Start time | End time | Bytes | Pass or fail | The message seen | Exit code | Notes |
     |---|---|---|---|---|---|---|---|---|
     | (a) clone | | | | | | | | |
     | (b) keys | | | | | | | | |
     | (c) `./install.sh --dry-run` | | | | | | | | |
     | (c) `./install.sh` | | | | | | | | |
     | (d) `./install.sh check` | | | | | | | | |
     | (e) `./kafka-sre.sh`, network off | | | | | | | | |
     | (e) answer check: `ask --json` and the snippet (sources, FAIL lines, supporting chunk cited) | | | | | | | | |
     | (f) 1 index deleted | | | | | | | | |
     | (f) 2 index changed | | | | | | | | |
     | (f) 3 entries deleted | | | | | | | | |
     | (f) 4 entries changed | | | | | | | | |
     | (f) 5 reranker cache deleted | | | | | | | | |
     | (f) 6 catalogues deleted | | | | | | | | |
     | (f) 7 model weight changed | | | | | | | | |
     | (f) 8a closed port | | | | | | | | |
     | (f) 8b stub serving another model | | | | | | | | |
     | (g) `--repair` after case 1 | | | | | | | | |
     | (g) `--repair` after case 2 (changed file) | | | | | | | | |
     | (g) `--repair` after case 3 | | | | | | | | |
     | (g) `--repair` after case 4 (changed file) | | | | | | | | |
     | (g) `--repair` after case 5 | | | | | | | | |
     | (g) `--repair` after case 6 | | | | | | | | |
     | (g) `--repair` after case 7 (changed weight file) | | | | | | | | |

     **What to send back:** this table filled in, `install.log`, the snippet's output of (e), the `lsof` lines of (e), and the
     full text of any message that does not start as listed.

4. **Wi-Fi off.** Turn Wi-Fi off in the menu bar and unplug any network cable. Check that there is no route:
   `route -n get default` must fail ("not in table"). Keep it off until step 11. (The reranker and the model are
   already on disk; the environment variables `HF_HUB_OFFLINE=1` and `TRANSFORMERS_OFFLINE=1` make any Hugging Face
   lookup an error instead of a silent download. If you start anything by hand, export both first.)

5. **Preflight again**, with the serving parameters: `python3 scripts/laptop_bench.py --out OUT [serving parameters]
   preflight --strict` must exit 0.

6. **Memory and cold start.** Quit oMLX and start it again (option A), and do not send it a request. Then
   `.venv/bin/python scripts/laptop_bench.py --out OUT memory`. It samples a 20 s baseline (oMLX idle, nothing of ours),
   starts `serve`, and asks three questions: the first one is the cold start of the whole assistant (model load
   included). Writes the peak resident memory per process, system memory, swap and pressure. 5 to 12 min.

7. **Speed.** `.venv/bin/python scripts/laptop_bench.py --out OUT speed`. Six conditions, same questions in the same
   order: service and one-shot, each in default mode, strict mode, default with `--check`; 10 questions per service
   condition and 5 per one-shot condition (`--n-service`, `--n-oneshot`); then the retrieval alone (BM25 and
   cross-encoder, no model). The service is started and stopped by the script for each condition, so the first
   question of each is the first after launch. 1.5 to 3 h (use `--conds service-default,service-strict` first if short
   of time: about 25 to 40 min).

8. **Sustained, on power.** Charger connected, laptop cool.
   `.venv/bin/python scripts/laptop_bench.py --out OUT sustained --label ac`. 30 questions in default mode through one
   service (`--n N` shortens it, for a trial; a run shorter than 30 is reported as "not run in full", without the
   drift figure); `pmset` is read before, after questions 5, 10, ..., 30, and after. 30 to 60 min.

9. **Sustained, on battery.** Disconnect the charger with the battery at 90 % or more, let the laptop cool for 10
   minutes, then `... sustained --label battery`. The script refuses when the power state does not match the label.
   Note the battery percentage at the end (in `power.jsonl`). 30 to 60 min.

10. **A working laptop.** Reconnect the charger. Open what you usually have open: IDE, browser with its usual tabs,
    containers or a local cluster, chat and mail. Then
    `... speed --label working-laptop --conds service-default --n-service 10 --apps "IDE, browser 25 tabs, Docker with 6 containers"`
    (write what was open, in your words). The script records the total memory in use at the start and nothing else
    about the machine. 10 to 20 min.

11. **Same answers as the reference machine.** `.venv/bin/python scripts/laptop_bench.py --out OUT score` answers the 60
    open items in default mode through `scripts/eval2.py answer` and scores them with `scripts/eval2_score.py` (needs
    the catalogues), then compares with the stored `s6-A1` result. It is resumable: run it again after an interruption.
    `--n N` answers and scores only the first N of the 60 ids (a prefix, so `--n 10` first and the full run later
    continue from the same answers); a partial run is shown in `SUMMARY.md` as partial, with the answers present of 60.
    With `--config R` the comparison needs a reference made with R on the Mac Studio, passed as `--reference PATH`
    (`score` refuses without it: the Qwen result stored in `eval/m4/laptop/ids.json` is not R's). The Mac Studio makes it once:
    `.venv/bin/python scripts/laptop_bench.py --config R --out OUT-REF make-reference --ref-out PATH` (the same 60 ids and the
    same `eval2.py answer` command as `score`, with `--lookup-cards --catalogue`; resumable; refuses to overwrite PATH). The
    reference's path, sha256 and run id are recorded in the bench's `config.json`, in `score/compare.json` and in `SUMMARY.md`.
    45 to 90 min. Turn Wi-Fi on again after this step.

12. **Bundle.** `.venv/bin/python scripts/laptop_bench.py --out OUT bundle` writes `OUT/SUMMARY.md` (every bar, the measured
    value, its size, pass or fail), `OUT/send_back/` (scrubbed copies of the result files) and `OUT/send_back.zip`.
    Read `SUMMARY.md` and look at `ls -R OUT/send_back` before sending: the scrubber is a check by pattern and by the
    names it finds on this machine, not a guarantee. Send `send_back.zip`. 1 min.

Total working time: about 5 to 8 hours of running, which fits two evenings (steps 1 to 7, then 8 to 12). Between the
evenings the folder can stay as it is; run each phase again to resume.

## What the bundle contains, and what it never contains

Result files (`json`, `jsonl`, `md`, short `log` tails): timings, memory samples, power and thermal readings, the answers
and scores of the 60 open items, and the machine described by chip, core counts, memory, macOS version and power
state. The scrubber removes host names, the user name, home and repository paths, serial numbers and hardware ids,
the Wi-Fi name, IPv4 and IPv6 addresses, MAC addresses and `.local` style names; a file that still shows any of them
after scrubbing is left out and named in the output. No server address and no key is ever written.

## What this does not measure

- GGUF and llama.cpp builds, Ollama, Linux and Windows laptops.
- The stretch machine (16 to 24 GB, about 10 GB held) and a smaller model.
- Quality on the hidden items (`eval/hidden/` is not read). The 60-item comparison can show a gross difference between
  the laptop build and the reference build; it cannot judge answer quality.
- The invention, completeness and refusal bars (they need readings), battery energy use beyond the percentage drop,
  concurrent requests, multi-turn use, tool use, longer contexts.
- Whether DNS or other traffic is attempted for a moment between two `lsof` looks (every 10 s); the offline
  variables and the Wi-Fi-off step are what make that a failure instead of a silent success.
- GPU memory as such: the resident memory of a process may miss it, so the system's used memory is reported beside it.
  The peaks are the largest of samples taken every 2 s.

## How long, and why

- Install: the pip step is 3 to 10 min (torch and sentence-transformers wheels); the model is about 16 GB and the
  reranker a few GB, so the downloads take 5 min at 500 Mbit/s and about 40 min at 60 Mbit/s.
- Per answer: the Mac Studio's 4-bit medians were 35 s for the answer step plus 4 s for the search terms and 4 to 9 s
  for retrieval, so about 45 to 55 s in default mode and 30 to 40 s in strict; a 32 to 36 GB laptop has a lower
  memory bandwidth, so the ranges assume 1 to 2 times that, 45 to 110 s. Service conditions: 10 questions; one-shot
  conditions add the process start (index, reranker, and in option B the 16 GB model) to every question.
- Scorer items: the 251-item run took 1 h 57 min on the Mac Studio, 28 s per item; the laptop range uses 1 to 2.5 times
  that for 60 items.
- Measured on the reference machine (Mac Studio, M3 Ultra, `Qwen3.8-27B-4bit` through oMLX, `laptop_bench.py` real-path
  check, **n=2 questions**, so a pointer and not a figure): median 79.5 s per answer, 29.0 tokens per second, first
  words 14.4 s, peak 20.3 GB summed resident memory (oMLX and the service). Every answer ended at the limit of 2,048
  tokens, so the time per answer was set by the tokens per second (2,048 / 29 is about 70 s of answering). Consequence
  for planning: at 2,048 tokens per answer the time is the tokens divided by the tokens per second, so a laptop at
  half the speed needs about twice as long (about 160 s per answer), whatever the retrieval costs. `SUMMARY.md` shows
  the share of answers at the limit, the median tokens, and the time per 1,000 completion tokens, to compare runs with
  different answer lengths.
- These are estimates before any laptop run; replace them with the measured times in the report.
