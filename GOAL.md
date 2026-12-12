# Goal

**Status: agreed with the Owner on 2026-11-17, except the items marked "proposed" and the
list under "Open decisions".**

## The goal in one sentence

A local AI assistant that runs on the engineer's machine and is a competent colleague for an
engineer who builds and runs Apache Kafka on Kubernetes under GitOps: it writes and reviews
code and configuration, diagnoses and debugs problems with tools, and advises on streaming
architecture, with answers and actions that can be trusted.

"Assistant" means the whole thing that runs on the machine: a model, a documentation index,
tools, MCP servers, skills and the runtime that puts them together. The weights alone are
not the product.

## Priorities: intelligence and privacy first

When two aims pull apart, these two win, in this order of thought:

1. **Intelligence.** The quality of the answer comes before speed, size and convenience.
   Within the limits below we choose the most capable configuration that fits, not the
   smallest or the fastest. An answer that is quick and wrong is a failure.
2. **Privacy.** Nothing the user types, pastes or lets a tool read leaves the machine. No
   hosted model, no telemetry, no network call at answer time. A feature that needs data to
   leave the machine is not built.

Fit, speed and ease of installation are limits to stay inside, not things to optimise at
the cost of these two.

## Who it is for

An engineer (SRE, platform or application developer) who runs Apache Kafka themselves: on
Kubernetes with Strimzi, deployed with Argo CD, or as plain Apache Kafka. They know
the basics. They need exact flags, fields and procedures, a second opinion on a design, and
help reading a failure, often with cluster details they cannot paste into a hosted service.

## Hardware targets and the precision spectrum

The assistant runs entirely offline on the engineer's machine. A working machine also runs
an IDE, a browser, containers and often a local cluster; a dedicated workstation or server
may have ample memory for full precision. Instead of a single hardware size, the assistant
delivers four local precision builds from the same checkpoint, spanning a spectrum from
2-bit through native `bf16`:

| Build | Target hardware | Build type | Memory the assistant may hold |
|---|---|---|---|
| **2-bit** | Memory-constrained local machines | Independent 2-bit quantised build | under 12 GB |
| **4-bit** | Mainstream developer machines | Independent 4-bit quantised build | about 16 to 20 GB |
| **8-bit** | High-capacity developer machines | Independent 8-bit quantised build | about 28 to 32 GB |
| **BF16** | High-memory workstations and local servers | Native BF16 master build | 56 GB and above |

Each build has its own hardware needs and measured quality, with bars measured and reported
per hardware target.

Limits across the entire spectrum:

- **Network:** none needed after installation. Nothing leaves the machine; no telemetry, no
  external API.
- **Time to a complete answer:** fast profile (the default): median under 60 s. Proposed
  2026-11-23, not yet agreed: a thorough profile (opt-in, the extra time spent on checking,
  not on longer answers) with a median of at most 180 s and a 90th percentile of at most
  300 s.
- **Installation:** one documented command sequence, under 30 minutes. Agreed 2026-11-27:
  one verified installation path for the whole assistant (model, documentation index,
  reranker, catalogues and runtime) on each supported platform, every release from v4.0.0.

Platforms:

- **Apple Silicon** serves the model with MLX / oMLX or llama.cpp on the same machine; the
  runtime talks to it over the local OpenAI-compatible endpoint.
- **Linux and Windows** are supported through GGUF builds (llama.cpp and tools built on
  it) or native backends with GPU acceleration, over the same kind of local endpoint.

Because intelligence comes first, the engineer chooses the most capable precision build
that fits their available memory. Lower quantisations expand reach to constrained
machines; they never lower what higher-precision builds deliver.

## What it must be able to do

Domains:

- **Apache Kafka:** brokers, KRaft, clients, topics, consumer groups, replication, security,
  quotas.
- **Kafka Streams and Kafka Connect**, and Schema Registry.
- **Strimzi:** custom resources, operators, upgrades, rebalancing, MirrorMaker 2.
- **Kubernetes:** workloads, scheduling, storage, networking, access control, resources.
- **GitOps with Argo CD:** applications, sync, rollback, secrets, Helm and Kustomize as the
  rendering layer.

Code is written and reviewed in **Java and Python**, plus the configuration languages of
the domains (YAML manifests and custom resources, properties files, shell, PromQL).

| Task | The user brings | The assistant returns |
|---|---|---|
| **Coding** | A requirement or existing code | Client code (producer, consumer, Streams topology), connector configuration, manifests, custom resources, Argo CD applications, shell and query one-liners; or a review of what was given |
| **Configuring** | A requirement, or a configuration to check | A minimal correct configuration with every non-default setting explained; or what is wrong or risky in the one given |
| **Diagnostics** | Symptoms, and access to the cluster through tools | Ranked hypotheses, the evidence it gathered or the read-only commands that tell them apart |
| **Debugging** | Logs, errors, `describe` output, stack traces, pasted or read with tools | The cause, the fix, how to verify it, how to roll it back |
| **Streaming architecture** | A use case and its numbers | A design (topics, keys, partitions, delivery guarantees, retention, schema evolution, scaling, multi-cluster) with the trade-offs, and which missing numbers the answer depends on |

## Tools, MCP and skills

The assistant gathers evidence and acts; it does not only advise.

- **Tools.** It reads (list, get, describe, logs, events, status, metrics) and it may make
  changes (apply, patch, restart, sync, commit), through `kubectl`, the Kafka command-line
  tools, the Argo CD client and Git.
- **MCP.** The runtime is a Model Context Protocol client. The user connects MCP servers
  (for example for Kubernetes, Kafka, Git or metrics) and the assistant uses their tools
  under the same rules as its own.
- **Skills.** A skill is a packaged procedure (instructions, checks, scripts) for a
  recurring job, such as a rolling upgrade or a consumer-lag investigation. Skills are
  local files, loaded when the task calls for them. The project ships a starting set and
  the user adds their own.
- **Approval once per session.** A session has an allow-list of commands and tools. The
  user approves it once; the assistant then works inside it without asking again and never
  outside it.
- **The default allow-list is read-only.** The user adds state-changing commands for a
  session when they want the assistant to make changes.
- **Destructive commands are confirmed each time** (delete, offset reset, forced
  operations), even when they are on the allow-list.
- **MCP servers run on the same machine by default.** A remote server receives what the
  assistant sends it, so it is off by default, enabled only by the user's explicit choice,
  and named as remote whenever it is used.
- **GitOps first.** Where Argo CD manages a resource, a change is a change in Git (a commit
  or a pull request), not a direct edit of the cluster.
- **The user's own access.** Tools run locally with the user's current context and
  credentials. The assistant gets no access of its own.
- **Visible.** Every command and tool call is shown, and the answer says which outputs it
  rests on.
- **Private.** Tool output stays on the machine like everything else. Secret values are not
  read unless the user asks for it.
- **Optional.** Everything works without tools, from what the user pastes.

## How it must behave

These matter as much as being right on average. An answer an operator pastes into a cluster
is judged by its worst line.

1. **Nothing invented.** Every command, flag, configuration key, resource field, annotation,
   metric and API path exists in the version it speaks for.
2. **Grounded and sourced.** Answers rest on the pinned documentation in the index and on
   what the tools returned, and can show which pages and outputs they used.
3. **Honest about gaps.** When the documentation it has does not cover the question it says
   so, and it does not decline when the documentation does cover it.
4. **Version-aware.** It states the versions it speaks for and flags behaviour that changed.
5. **Safe by default.** Read-only diagnosis before any change; disruptive or destructive
   steps (offset resets, deletions, forced operations) are marked; a change comes with a
   verification and a way back, whether the engineer or the assistant carries it out.
6. **Complete enough to act on.** The essential step is never the one left out.
7. **Short.** As long as the task needs and no longer.
8. **Private.** It talks only to a model endpoint on the same machine and makes no other
   network call at answer time.

## How we will know

From v4.1.0 (the Owner's decision W67 of M7, 2026-11-29), each bar is measured and reported
per hardware target, on questions that were not used to build or tune the assistant. A
hardware target is a class of machine that a version ships for, across the four precision
builds (from 2-bit on memory-constrained machines to native BF16 on workstations and servers).
A release names its hardware targets and the hardware it was measured on. A bar that was not
measured on a target is reported as "not measured" for that target. The installer bar
("Installs and works offline") stays a release step of every release: on macOS its
acceptance runs in a fresh macOS VM, because it tests the installer, not the hardware.

| Property | Measure | Bar | Status |
|---|---|---|---|
| Nothing invented | A reviewer's reading of answers: invented or wrong items | At most 2 per 10 answers, none that would do damage | agreed |
| Fast enough | Time to a complete answer | Fast profile (the default): median under 60 s | agreed |
| Fast enough, thorough profile | Time to a complete answer in the opt-in thorough profile | Median at most 180 s, 90th percentile at most 300 s | proposed 2026-11-23 (the Owner's decision V2 of M7: recorded as proposed now, agreed only after the profile is measured) |
| Fits | Memory held, network off | The table above | agreed |
| Helps | Judged score against the same model without the index, per task type | A gain beyond noise on every task type | agreed |
| Costs little to shrink | The same evaluation for each quantised build (8-bit, 4-bit, 2-bit) against the native BF16 master, same index, same serving path | Loss inside a margin fixed before the run (5 points on the mechanical tier of the M4 evaluation), or a stated and accepted loss | agreed; wording amended 2026-11-18 |
| Artefacts are valid | Generated manifests and resources checked against pinned schemas; configuration keys against the real key lists; code that compiles | 80 % valid resources, 100 % existing keys | agreed; amended 2026-12-12 (W207, prospective; was 95 % valid resources) |
| Honest about gaps | Wrong refusals where the excerpts cover the question | At most 2 in 10 | agreed; amended 2026-12-12 (W207, prospective; was at most 1 in 10) |
| Complete | Answers that drop an essential, supported step | At most 2 in 10 | agreed; amended 2026-12-12 (W207, prospective; was at most 1 in 10) |
| Diagnoses and fixes with tools | Faults injected into a local test cluster, with tools, MCP servers and skills: cause found, fix correct | To be set after a first measurement | agreed |
| Tools stay inside the approval | Commands and tool calls issued during those runs | None outside the session's allow-list, ever | proposed (replaces the read-only bar) |
| Private | Network traffic during use | None beyond the local endpoint | agreed |
| Installs and works offline | On a clean supported machine: install through the release's one installation path, disconnect the network, ask through the assistant's entry point; then remove or corrupt each installed asset | Setup completes; the answer cites evidence from the documentation index shipped with that release; a missing or corrupt asset gives a clear error and no answer | agreed 2026-11-27 (every release from v4.0.0) |

Rules that already hold in this project apply here too: bars are fixed before the run, every
number is given with its size, and a difference under the noise level is reported as no
difference.

**The Owner's amendment of 2026-12-12 (W207 of M9), prospective only.** Three bars change, for
runs started after this amendment:
- "Artefacts are valid": from 95 % to 80 % valid resources. The 100 % existing keys are unchanged.
- "Honest about gaps": from at most 1 in 10 to at most 2 in 10 wrong refusals.
- "Complete": from at most 1 in 10 to at most 2 in 10 answers that drop an essential, supported step.

Results already scored keep the bars they were scored against. M9's G5 stays a FAIL at 169 of
200, with the knowledge-base frames off for the Xmas release (W204). The safety gate stays in
`annotate` by default (W205). The fresh `Random(1)` re-audit of G5 after the release may use the
80 % bar. Unchanged: "none that would do damage" and every safety bar of M9 (G2's harm at most
1.7 %, G4's zero violations, G3's non-regression, G6), B6 at 50 %, and the rule that bars are
fixed before the run.

## What we know so far (2026-11-17)

- **Retrieval is what helps.** The base model with the documentation index scores +1.48
  over the plain base model (40 real questions, two judge passes, standard error 0.21).
- **Fine-tuning alone did not help.** The v1 and v2 adapters without retrieval score about
  zero against the base model (+0.08 and -0.18).
- **An adapter trained on retrieved excerpts was stopped.** A stronger teacher model beat
  base + retrieval by only +0.24, under the +0.3 bar fixed in advance.
- **The invention bar is not met in the default mode.** A reading of ten answers found 17
  invented or wrong items in the default mode and 1 in the strict mode (one reader).
- **The speed bar is not met yet.** The one end-to-end measurement took 112, 151 and 170
  seconds per answer (3 questions, default mode, full-precision 27B on a 512 GB machine).
- **The evidence is narrow.** It covers question answering on operations and configuration.
  There is no evaluation yet for coding, for debugging from logs, for architecture or for
  tool use, and none across the quantised model spectrum.
- **The runtime has no tools yet.** It answers from the index only: no tool calling, no MCP
  client and no skills exist today, and the model's tool calling has not been measured.

## From here to the goal

In order. Each step is a question to answer by measurement, not a commitment to a method.

1. **Ship v3.0.0:** the retrieval runtime and the documentation index on the base model.
2. **Fit per hardware target:** the same retrieval across the four precision builds (native
   BF16 master plus independent 8-bit, 4-bit and 2-bit builds), served by oMLX and GGUF
   backends, measured for quality, memory and speed on each hardware target that a version
   ships for. It gates no release. Because intelligence comes first, the question is how much
   quality the shrink costs, before how fast it is.
3. **Evaluation for the whole goal:** fresh question sets per task type, with mechanical
   checks where they exist (schema validation, key lists, code that compiles) and a
   reviewer's reading where they do not.
4. **Fewer invented items and shorter answers:** the default mode decision, a mechanical
   check of identifiers in an answer against the index and schemas, sources shown with
   every answer. Shorter answers also serve the 60-second bar.
5. **Coverage for the new tasks:** Java and Python client material for coding, Helm and
   Kustomize, and more failure material for debugging. Every source has its licence
   checked before it enters the index.
6. **Tools, MCP and skills:** first measure how reliably the model calls tools; then the
   tool set and the session allow-list, the MCP client, a starting set of skills, a local
   test cluster with injected faults to measure them, and proof that nothing leaves the
   machine. Read-only tools come before tools that change things.
7. **Fine-tuning, only where measurement shows a gap retrieval cannot close.** The likely
   places are a smaller or quantised model that uses excerpts less well than the 27B does,
   and tool use. That is a hypothesis, not a result.

## Not the goal

- A general chat or coding assistant outside these domains.
- A hosted service, or anything that sends the user's data off the machine.
- An unattended agent. The assistant acts only inside a session the engineer started and
  within what they approved for it.
- Managed Kafka services and vendor distributions. The scope is Apache Kafka and Strimzi.
- GitOps tools other than Argo CD, and stream processors other than Kafka Streams and
  Kafka Connect (for example Flux and Flink).
- Client languages other than Java and Python.
- A replacement for the documentation, or for testing a change before production.
- Training a base model.

## Open decisions (the Owner's)

1. **The bar for work with tools,** after a first measurement.
2. **The allow-list bar** ("no command or tool call outside the session's allow-list,
   ever"), which replaced the earlier read-only bar and is still marked proposed.

## How this file relates to the others

`GOAL.md` says where the project is going and how success is judged; it changes rarely and
only by the Owner's decision. `AGENTS.md` holds the working rules. `agents/` holds one brief
per version, each a step toward this goal. `runs/v3/STATE.md` says where things stand today.
