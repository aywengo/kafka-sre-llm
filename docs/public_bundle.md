# Public offline bundle

The public bundle is a folder of files that holds three kinds of data about Apache Kafka, Strimzi,
Argo CD and Kubernetes:

- catalogues of identifiers (configuration keys, command-line options, resource kinds and fields,
  error codes, REST routes);
- slices of the published schemas (the Strimzi and Argo CD custom resource definitions, and the part
  of the Kubernetes OpenAPI definitions that a fixed list of resource kinds reaches);
- conditional fact frames and an index of them (see "Fact frames").

It is public data only. It holds no model weights, no prompt text, no private path and no secret. Every file is
pinned by a sha256 hash, so a consumer can check the whole bundle offline.

It is a mixed-licence work. Most of it is Apache License 2.0; the parts of two catalogues taken from
the Kubernetes website documentation are CC BY 4.0 and need an attribution (see "Content sources and
licences").

The consumer is the offline verifier `aywengo/kafka-sre-verifier-mcp`. It loads the bundle as plain
files and does not import this repository. Loading the bundle in the verifier is tracked separately.

This repository produces and checks the bundle. It does not publish a release artifact of it, and
nothing in it uploads or pushes anything.

## Layout

```
manifest.json                       the inventory and the pins
SHA256SUMS                          sha256 of every other file
LICENSE                             Apache License 2.0
NOTICE                              content sources and licences, attribution, statement of changes, caveats of the fact frames, model licences
notices/apache-kafka/NOTICE         the upstream NOTICE file of Apache Kafka, copied byte for byte
catalogues/<name>.json              11 catalogues, copied byte for byte
schemas/strimzi/<plural>.<group>.json    10 custom resource definitions
schemas/argocd/<plural>.<group>.json     3 custom resource definitions
schemas/kubernetes/openapi-slice.json    22 root kinds and the definitions they reach
facts/fact_frames.kafka.jsonl       one frame per line, Apache Kafka
facts/fact_frames.strimzi.jsonl     one frame per line, Strimzi
facts/fact-frame.schema.json        JSON Schema of one frame
facts/kb_index.json                 index of the frames
```

The files are UTF-8 with LF line ends. The JSON files that the exporter writes (slices, index,
manifest) are canonical: sorted keys, one space of indent, a final newline. Frame files are JSON
lines, one compact object per line, sorted by id. Nothing in the bundle depends on the time, the
machine or the user, so two exports of the same inputs are byte-identical.

Left out on purpose:

- the `java_api` and `python_symbols` catalogues (they list client API symbols, not configuration or
  command-line identifiers);
- the quoted spans, the rendered prompt text, the writer and the window of each entry (a frame keeps
  only its title, claim, condition and sources);
- everything else that the spec `configs/public_bundle/bundle.yaml` does not name. The spec is an
  allowlist: the exporter reads only the files it lists, each with a sha256 pin.

## The manifest

`manifest.json` has these fields.

| Field | Meaning |
|---|---|
| `format` | `kafka-sre-public-bundle/1` |
| `name`, `bundle_version` | Name and semantic version of the bundle |
| `upstream` | For `kafka`, `strimzi`, `argocd`, `kubernetes`: `version`, `repo`, `commit` of the pinned upstream |
| `extra_sources` | Upstream sources that feed a catalogue but are not a component (`kafka-config-pages`) |
| `content_sources` | For every source that any artifact draws on: `repo`, `commit`, `ref` (when the source has one), `licence`, and the sorted `artifacts` that draw on it (see "Content sources and licences") |
| `ontology` | `version`, `source_repository`, `source_commit`, `slice` of the ontology slice whose collector file the rule table is checked against |
| `inputs` | `catalogue_hash` and `catalogue_a3_files` (see below) |
| `artifacts` | One entry per file except `manifest.json` and `SHA256SUMS`: `path`, `sha256`, `bytes`, `role`, `licences` (the sorted licences of the content sources of the file). Sorted by Unicode code point of `path`. |
| `counts` | Numbers of catalogues, schema slices, Kubernetes roots and definitions, artifacts, fact frames, conditional frames and frames with a collector |
| `facts` | See below |
| `bundle_sha256` | The hash of the artifact list (see "Verify a bundle offline") |

Roles: `catalogue`, `schema_slice`, `fact_frames`, `kb_index`, `frame_schema`, `notice`, `licence`,
`upstream_notice`.

`inputs.catalogue_hash` is the catalogue hash of the runtime (`kafka_sre_rag/catalogue.py`,
`manifest_for`) for the nine main catalogues: the sha256 over the lines `<name>.json <sha256>` + LF,
in the runtime's fixed order of names (`kafka_config`, `strimzi_resources`, `strimzi_annotations`,
`kafka_cli`, `argocd`, `kubernetes`, `protocol_errors`, `connect_rest`, `kafka_config_history`). The
exporter copies the formula and does not import the package. The spec pins the expected value
(`catalogue_hash`) and the export is refused when the pins of the nine catalogues give another one.
`inputs.catalogue_a3_files` holds the hash of each of the two a3 catalogues (`semantic_rules.json`,
`strimzi_forbidden.json`) one by one. There is no hash of the a3 set: only two of its four files
are in the bundle, so a set hash would match nothing that is published.

`facts` holds:

| Field | Meaning |
|---|---|
| `dataset` | `repo` and `revision` of the public dataset the frames come from |
| `entries_sha256` | sha256 of the entries file the frames were built from |
| `frames` | Number of frames (one per entry) |
| `conditional_frames` | Frames whose `condition` is not null |
| `frames_with_collector` | Frames whose `required_collector` is not null |
| `collector_rules_sha256` | sha256 of the rule table `configs/public_bundle/collector_rules.yaml` |
| `ontology_collectors_sha256` | sha256 of the ontology `collectors.yaml` the rules were checked against |
| `sources` | For each source name used by a frame (`apache-kafka`, `strimzi`): `repo`, `commit`, `licence`, taken from `sources.yaml` and `kafka_sre_rag/frozen.json` |
| `audit` | The audit result of the entries (see "Caveats") |

## Content sources and licences

Every artifact says which sources it draws on and under which licences. The exporter derives this
mechanically and records it in the manifest.

- For a catalogue, the content sources are the union of the names in its own `sources` block (when it
  has one) and the names found in `raw/<name>/` and `raw_catalogue/<name>/` path references in the
  bytes of the file. A catalogue with no such name is refused, because its licence would be unknown.
- A schema slice and the upstream NOTICE take the name from their input path (`raw_catalogue/<name>/...`,
  `raw/<name>/...`). A fact-frame file takes the source names of its frames.
- Every name must resolve to a tracked definition: an entry of `catalogue_sources.yaml` (repo, ref,
  commit, licence), or of `sources.yaml` (repo, ref, licence; the commit from `index.source_commits`
  of `kafka_sre_rag/frozen.json`). A name that neither list defines is refused, unless the spec
  declares it in `declared_sources` with repo, ref, commit and licence, taken from a tracked file that
  the spec's comment names. The tracked 0.1.0 spec declares one: `apache-kafka-api`, the sparse clone of
  `apache/kafka` in `raw_catalogue/apache-kafka-api/` that `scripts/fetch_maven_jars.py --clone` makes
  for the a3 catalogue `semantic_rules.json`. Its repo, ref, commit and licence are the constants
  `REPO`, `REF`, `COMMIT` and `LICENCE` of that script (a test compares them), and are the same repo and
  commit as `apache-kafka-tools` in `catalogue_sources.yaml`. A declaration of a name that a tracked
  list defines is refused.
- When a catalogue's `sources` block states a licence for a source, it must equal the tracked
  definition's licence, or the export is refused.
- `Apache-2.0` is allowed. Any other licence is refused unless the spec has an `attributions` entry for
  that source name. The entry holds the licence, its name and URL, the title of the work, the author,
  the repo and commit, the copyright, the sentence of the changes, the non-endorsement sentence and the
  warranty disclaimer. Its licence, repo and commit must equal the tracked definition, and an entry
  that no artifact draws on is refused.
- `LICENSE`, `NOTICE`, the frame schema and the index are this project's own files, licence
  Apache-2.0, and no source names them. `notices/apache-kafka/NOTICE` is Apache Kafka's and is listed
  under `apache-kafka`. Fact frames still accept only Apache-2.0 sources.

In the 0.1.0 bundle all content sources are Apache-2.0 except `kubernetes`, the Kubernetes website
documentation (`kubernetes/website`, CC BY 4.0). It reaches two files: `catalogues/kubernetes.json` and
`catalogues/semantic_rules.json`. Both also draw on Apache-2.0 sources, so their `licences` are
`["Apache-2.0", "CC-BY-4.0"]`. The attribution for it is in the spec and in `NOTICE`. The facts are
those of item 6 of the root `NOTICE` of this repository; the sentence of the changes is written for this
use: identifiers and command-line flags seen in the documentation examples, and short quoted passages,
were extracted into those two catalogues.

The 0.1.0 record lists these 11 content sources (the number is the count of artifacts that draw on it):

| Source | Licence | Artifacts |
|---|---|---|
| `apache-kafka` | Apache-2.0 | 4 |
| `apache-kafka-api` | Apache-2.0 | 1 |
| `apache-kafka-config` | Apache-2.0 | 5 |
| `apache-kafka-tools` | Apache-2.0 | 1 |
| `argo-cd` | Apache-2.0 | 1 |
| `argocd-crds` | Apache-2.0 | 4 |
| `kafka-config-pages` | Apache-2.0 | 1 |
| `kubernetes` | CC-BY-4.0 | 2 |
| `kubernetes-api` | Apache-2.0 | 2 |
| `strimzi` | Apache-2.0 | 6 |
| `strimzi-install` | Apache-2.0 | 11 |

`NOTICE` lists every content source with repository, pin, licence and the files that draw on it,
built from `content_sources`. It says that the bundle is a mixed-licence work: Apache License 2.0 for
everything except the parts of `catalogues/kubernetes.json` and `catalogues/semantic_rules.json` taken
from the Kubernetes website, which are CC BY 4.0 and need that attribution. `--verify` checks that
`content_sources` is well formed, that every artifact it names exists, and that the `licences` of
every artifact equal what `content_sources` gives (this project's own files: `["Apache-2.0"]`).

## Fact frames

A frame is one entry of the public dataset `aywengo/kafka-sre-fact-entries-v4` (the revision is in
`facts.dataset`). The exporter copies text and invents nothing.

| Field | Meaning |
|---|---|
| `id` | Id of the entry. Unique. |
| `kind` | Kind of the entry (`fact`, `warning`, `value`, `procedure`, `cross`) |
| `component` | `kafka` or `strimzi` |
| `version` | The upstream version the entry was written for. It equals the bundle's pinned version of the component (4.3.2 or 1.3.1). |
| `condition` | The `applies_when` text of the entry, verbatim. `null` when the entry has none or it is empty. |
| `title` | Title of the entry, verbatim |
| `claim` | Statement of the entry, verbatim |
| `sources` | One or more of `source`, `path`, `commit`, `repo`. `source` and `commit` are copied from the entry; `repo` comes from the repository's `sources.yaml` by source name; `path` is the path in the upstream repository at `commit` (next paragraph). |
| `required_collector` | See below. `null` or an ontology collector id. |
| `collector_rule` | Id of the rule that set `required_collector`. `null` exactly when `required_collector` is `null`. |

The entries of the dataset carry the path of this project's fetch layout, `raw/<source>/<upstream
path>` (`scripts/fetch_sources.py` clones each source into `raw/<source>/`, so the layout under that
folder mirrors the upstream repository). The exporter removes the exact prefix `raw/<source>/`, where
`<source>` is the entry's own source name, and refuses an entry whose path does not start with it. A
frame therefore carries the path as it is in the upstream repository, for example `docs/ops.md`. When
a source is the repository of a pinned upstream component, the commit of the entry must also be that
component's commit in the spec.

`facts/fact-frame.schema.json` is a hand-written JSON Schema (draft 2020-12) of a frame. It is the
bundle's own schema of a static frame derived from documentation. It is not the ontology's
`conditional-fact` schema, which describes facts observed on a running cluster (with `observed_at`
and `evidence_ref`). A frame has no observation time and no evidence.

### The condition

`condition` is what a model wrote as the condition under which the claim holds ("KRaft mode",
"Kafka pods were deployed by Strimzi"). 880 of 7,028 frames have one. A condition that is empty or
only whitespace becomes `null`. It is text, not a test. The
bundle does not say how to check it, and the model may have left out a condition that the
documentation has (see "Caveats"). A frame with no condition is not a claim that it holds always.

### The required collector

`required_collector` is the read-only ontology collector whose output shows whether the frame's
`condition` holds on a live cluster. It is `null` when the frame has no condition, and `null` when no
rule matches. A collector cannot prove the absence of something outside what it inspects, so no rule
names a collector for a condition about such an absence (for example, that a cluster is not managed by
Strimzi). A condition about the absence of something that the collector does inspect, such as an
in-sync replica, can match.

It is set by a rule table, `configs/public_bundle/collector_rules.yaml`: an ordered list of
`{id, collector, pattern}`. The pattern is a case-insensitive regular expression matched against the
condition text only. The first matching rule wins. The table is not a verified property of each
frame. A wrong collector is worse than none, so the table is short and precise: it names a collector
only where the collector clearly observes the condition. Most conditions are about client settings,
fields of a resource spec, modes, upgrade paths or the absence of something, and stay `null`.

The table has three rules: in-sync replicas or under-replicated partitions
(`inspect-isr-status`), Kafka pods deployed by Strimzi or the Cluster Operator
(`inspect-resource-ownership`), and persistent-claim volumes or storage (`inspect-storage-status`).
On the 0.1.0 data they match 3 of the 880 conditional frames. This mapping is a contract with very
small coverage so far, not a statement that the other frames need no collector.

At export time every collector id is checked against the tracked ontology file `collectors.yaml`,
and that file's hash is checked against the ontology's `PROVENANCE.json`. An unknown id, an invalid
pattern or a repeated rule id stops the export.

## The index

`facts/kb_index.json` has these fields.

| Field | Meaning |
|---|---|
| `format` | `kafka-sre-public-bundle/kb-index/1` |
| `frames` | Number of frames |
| `components` | For `kafka` and `strimzi`: `version`, `file`, `frames`, `conditional` |
| `by_kind` | Kind to the sorted ids of its frames |
| `conditional` | Sorted ids of the frames that have a condition |
| `by_collector` | Collector id to the sorted ids of the frames it is required for |
| `by_config_key` | Config key to the sorted ids of the frames that name it |

`by_config_key` uses the keys of the bundle's own `catalogues/kafka_config.json`. Only keys that
contain a dot are used: a key without a dot (`retention`, `acks`) would match ordinary words. A key
matches when it appears in the title, the condition or the claim as a whole token. A token is a
run of letters, digits, dots, underscores and hyphens. The key must equal the token, or the token
must be the key plus one sentence-ending dot. So `log.retention.ms.` matches, while `xlog.retention.ms`,
`log.retention.ms2`, `log.retention.ms.extra` and `log.retention.ms-x` do not. Matching is case
sensitive. A key with no frame is left out.

## Verify a bundle offline

You need only a SHA-256 tool, a JSON reader and a way to inspect a file without following links.
These steps work in any language.

**The rule for every read.** Do not open any file of the bundle before its path has passed this
check. It applies to `manifest.json` and `SHA256SUMS` as much as to the artifacts, and it comes
before the read, not after it: opening a FIFO blocks the reader, and a symlink can make it read a
file outside the bundle.

- The path is relative and uses `/`. It is not absolute and has no empty, `.` or `..` component.
- Walk the path one component at a time, starting below the bundle folder, and inspect each
  component with a call that does not follow symlinks (`lstat`). No component may be a symlink.
  Every component but the last must be a directory. The last must be a regular file (not a
  directory, a FIFO, a socket or a device).
- If any of this fails, or a component cannot be inspected, the bundle fails. Do not open the file.

The bundle folder itself may be reached through a symlink; the check starts below it.

1. Check `manifest.json` by the rule, then read its bytes once and keep them. Compute their SHA-256.
   This is the identity of the bundle, `manifest_sha256`. A consumer pins this one string. Compare it
   with the pinned value (for 0.1.0 the value in the next section). Without a pin or a record, the
   following steps only show that the bundle agrees with itself: a changed `upstream`, `ontology` or
   `facts.audit` block with rewritten `SHA256SUMS` would pass them.
2. Parse the bytes you kept. Check that `format` is `kafka-sre-public-bundle/1`.
3. For every entry of `artifacts`: check `path` by the rule, then read the file once, and check
   that its size is `bytes` and its SHA-256 is `sha256`. Use these bytes for everything that
   follows; do not open the file a second time.
4. List the bundle folder without following links. It must hold no file besides the artifacts,
   `manifest.json` and `SHA256SUMS`, no symlink, no file that is not a regular file, and no
   directory that holds no artifact. A directory that cannot be listed fails the bundle: it could
   hide files that the manifest does not name.
5. Build the text of the `bundle_sha256`: for every artifact, sorted by `path` (by Unicode code
   point), one line
   `<sha256>` + two spaces + `<path>` + LF. Its SHA-256 (of the UTF-8 bytes) must equal
   `bundle_sha256`.
6. Check `SHA256SUMS` by the rule, then read it. It holds the same lines as in step 5, plus one line
   for `manifest.json` with the SHA-256 of the manifest file, all sorted by path. The file must equal
   that text byte for byte (LF line ends; a CRLF variant fails). (It is also a valid input for
   `sha256sum -c`, but run that tool only after steps 3 and 4, because it opens files itself.)
7. Optionally compare the bytes of `manifest.json` with a reference record (next section).

The checksums show that a file is the one the manifest names. They do not show that its content is
sound, so a consumer that uses the frames or the index should also check them:

- Every frame has every field that `facts/fact-frame.schema.json` requires, and no other field.
  `condition`, `required_collector` and `collector_rule` must be present in every frame; each is
  `null` or a non-empty string. A missing field is an error. Do not read it as `null`.
- The index agrees with the frame files: `frames` is the number of frames, each record of
  `components` gives the file, the count and the number of conditional frames of that component,
  and every id in `by_kind`, `conditional`, `by_collector` and `by_config_key` is the id of a frame
  that belongs there.

With this repository, `python3 scripts/export_public_bundle.py --verify DIR` does steps 2 to 6 and
these content checks with the standard library only. It also requires that the bytes of
`manifest.json` equal the canonical serialization of its parsed content (this closes whitespace and
repeated-key variants); that the artifacts have the whole shape (exactly one `licence` at `LICENSE`,
exactly one `notice` at `NOTICE`, at least one `catalogue`, `schema_slice` and `upstream_notice`, the
fact roles, and no unknown role); that no two artifact paths are equal after case folding; that the
`facts` block agrees with the frame files; and that `content_sources` and `licences` agree with each
other (every artifact named in `content_sources` exists, no own file of this project is named, the
`licences` of every artifact equal what `content_sources` gives, and `facts.sources` agrees with
`content_sources`). It prints `manifest_sha256=<hex>` in its last line.

For the frames, `--verify` applies the rules of the shipped schema: every required field is present
and no other, the three nullable fields are `null` or a non-empty string, `collector_rule` is `null`
exactly when `required_collector` is, `component` is `kafka` or `strimzi` and is the component of
the file the frame is in, a source commit has 40 hexadecimal digits, and no id is used twice. For the
index, it rebuilds `facts/kb_index.json` from the frame files with the same code that the exporter
uses and compares every field (`frames`, `components`, `by_kind`, `conditional`, `by_collector`,
`by_config_key`); a count or an id that the frames do not give is a problem, even when every checksum
agrees. A frame whose `version` differs from the manifest's pinned version of its component is a
problem too.
`--verify DIR --manifest-sha256 HEX` adds step 1 (the hex may be in upper or lower case) and exits 1
when the hash differs, so a consumer can pin one string without the record file. `--verify DIR --record FILE` adds step 7 and exits 1 on a
difference.

`--verify` reads a file only after its path was checked: the manifest path is relative, no component
below the bundle folder is a symlink, and the file is a regular file (the bundle folder itself may be
given through a symlink). A `manifest.json` or `SHA256SUMS` that is a symlink or not a regular file is
not read. In that case the last line prints `manifest_sha256=unavailable`, and the `--record` and
`--manifest-sha256` comparisons are reported as not possible (exit 1). Malformed frame, index or
manifest content (a wrong type, a line that is not a JSON object) is reported as a problem with the
file and line, at most 20 per file, never as a crash.
A directory of the bundle that cannot be listed is reported as a problem and is never skipped, and so
is a directory that holds no artifact.

## The 0.1.0 reference record

The payload is not committed. The catalogues, schema slices and frames come to about 16 MB, and they
are build products of inputs that are not in the repository. What is committed instead is the
manifest of the release, which pins every file by hash:

`configs/public_bundle/records/kafka-sre-public-bundle-0.1.0.manifest.json`

Its `bundle_sha256` (the hash of the artifact list) is

`e30411f9753019b7ae92ef4e1778ec287dbe0910622afc4456c70fe979f10d15`

and its `manifest_sha256` (the hash of the bytes of `manifest.json`, the identity that a consumer
pins) is

`d20c80e6f6f75ff0059f5a3722de85e82b8bcf44bf17785e301dfbbbe957d17e`

(32 artifacts, plus `manifest.json` and `SHA256SUMS`; 7,028 frames, 880 with a condition, 3 with a
collector.) A bundle that you export from the same inputs must have the same `manifest.json`. The
tests in `tests/test_export_public_bundle.py` compare the record with the tracked spec, source lists,
rules file, schema, licence, model card notice, entries record, frozen pins and ontology provenance,
without any data, and rebuild the `NOTICE` text from tracked files, so a record that is out of date
fails the tests. A change in exporter code that alters frames or the index is not caught by these
tests; it is caught only by a real export compared with `--record`. This comparison (two exports,
`diff -r`, `--verify --record`) is part of releasing a new version.

Any change of the spec, the rule table, the frame schema or the exporter's output needs a new
`bundle_version` in the spec and a new record file for it. Do not edit a record that belongs to a
version that has been released.

## Regenerate and verify

The exporter reads its inputs from a data root that you name on the command line. The data root
must hold these git-ignored files, at these relative paths:

| Path under the data root | Built by |
|---|---|
| `raw_catalogue/<source>/...` (the CRD YAML files and the Kubernetes `swagger.json`) | `scripts/fetch_catalogue_sources.py` |
| `work/m4/catalogues/*.json` (nine catalogues) | `scripts/build_catalogues.py` |
| `work/m4/catalogues_a3/*.json` (`semantic_rules.json`, `strimzi_forbidden.json`) | `scripts/build_catalogues_a3.py` |
| `work/m7/kb/entries_index.jsonl` | the public dataset named in `facts.dataset` (the file `entries_index.jsonl` at that revision) |
| `raw/apache-kafka/NOTICE` | the upstream checkout of Apache Kafka (`scripts/fetch_sources.py`) |

Every file is checked against its pin in the spec. A missing or changed file stops the export. The
code also refuses a spec that names any input outside these places: the directories
`work/m4/catalogues/`, `work/m4/catalogues_a3/` and `raw_catalogue/`, and exactly the two files
`work/m7/kb/entries_index.jsonl` and `raw/apache-kafka/NOTICE`. This allowlist is a constant of the
exporter; there is no switch to change it. It also refuses an input that is not a regular file, or
that has a symlink at any component of its path below the data root, so a link inside an allowed
directory cannot read a file from elsewhere. The data root itself may be given through a symlink.

```
python3 scripts/export_public_bundle.py --out <new-dir> --data-root <dir> [--archive <file.tar>]
python3 scripts/export_public_bundle.py --verify <new-dir> \
    --record configs/public_bundle/records/kafka-sre-public-bundle-0.1.0.manifest.json
python3 scripts/export_public_bundle.py --verify <new-dir> --manifest-sha256 <hex>
python3 scripts/verify_public_tree.py --dir <new-dir>
```

`--out` must be new or empty. The exporter never overwrites or deletes anything. When writing the
archive fails, the bundle directory is already complete and valid, the exit code is 2, and a rerun
needs a new `--out`. The command needs
Python 3.9 or newer (it uses `Path.is_relative_to`; it was tested on 3.13 only) and PyYAML;
`--verify` needs only the standard library. The export takes a few seconds. Before any work the
exporter checks that the archive does not exist, is not inside `--out`, and has a writable parent
folder. The archive is written to a temporary name (`.<name>.part`) in the same folder and renamed at
the end; the temporary file is removed on a failure. The public scan runs once, in memory, before
any file is written, so a failed scan leaves no file.

Exit codes: 0 ok; 1 the public scan or `--verify` found a problem; 2 bad input (missing or changed
file, pin mismatch, bad spec, refused entry or rule, output folder not empty, an `--out` or archive
that cannot be written, a `--record` that cannot be read, a malformed `--manifest-sha256`). A write
failure is one line that names the path as it was given, with the system's reason and no traceback.

The exporter refuses, and writes nothing, when:

- an entries line is not a JSON object, an entry lacks a required field or has one that is not a
  string, or two entries have the same id;
- the product is not Apache Kafka or Strimzi, or `scope.version` differs from the bundle's pinned
  version of that component;
- an entry has no source, a source is not in the repository's `sources.yaml`, a source's licence
  there is not Apache-2.0, or a source commit differs from the pin in `kafka_sre_rag/frozen.json`
  (`index.source_commits`);
- the entries pin or count differs from the record `kafka_sre_rag/kb_entries.json`;
- an input path of the spec is outside the allowlist, or `catalogue_hash` differs from the hash of
  the pins of the nine main catalogues;
- the path of a frame source does not start with `raw/<source>/`, or the commit of a frame source
  differs from the pinned commit of the component whose repository it is;
- a CRD file has a repeated YAML key or a version without `schema.openAPIV3Schema`, two CRD files
  give the same output name, or a `$ref` of the Kubernetes document does not point into
  `#/definitions/`;
- a content source is in no tracked source list and not declared in the spec, a declaration repeats a
  tracked name, a catalogue has no content source or is not JSON, a `sources` block states a licence that
  differs from the tracked definition, a source has a licence other than Apache-2.0 and the spec has no
  attribution for it, or an attribution differs from the tracked definition (licence, repo, commit) or
  names a source that no artifact draws on;
- an input of the spec has a symlink at any component below the data root, or is not a regular file;
- two output paths are equal after case folding;
- a collector id is not in the ontology `collectors.yaml`, a pattern is invalid, or a rule id is
  repeated.

## Before publishing a release artifact

The repository does not publish a release artifact of the bundle. These points are not settled here
and are for the repository owner to decide before an artifact is uploaded:

- Whether the bundle may redistribute the CC BY 4.0 parts (the material of the Kubernetes website
  documentation in `catalogues/kubernetes.json` and `catalogues/semantic_rules.json`), and the wording
  of their attribution (`attributions.kubernetes` in the spec, and the section "Attribution: kubernetes"
  in `NOTICE`). The alternative is to leave `catalogues/semantic_rules.json` and the command-line part
  of `catalogues/kubernetes.json` out of the bundle, which changes the spec and needs a new
  `bundle_version`.
- Whether the other pinned upstream repositories (Strimzi, Argo CD, Kubernetes, kafka-site) have
  NOTICE files at their pins. The local checkouts used here are sparse and hold none (the model card
  notice says that the Strimzi checkout has none), which does not show that the repositories have
  none. Only the NOTICE of Apache Kafka is reproduced, in `notices/apache-kafka/NOTICE`.
- The copyright lines of the upstream projects and of this project's own contribution, and how they
  stand in `NOTICE`.
- The `NOTICE` text itself, including its statement of changes and the licences of the writer and
  checker models, which are copied from the spec and agree with
  `model_cards/NOTICE.kafka-sre-fact-entries-v4`.

## Caveats

- The frames are written by a model. DeepSeek-V4.1-Flash (prompt kbe/5) wrote the entries from the
  documentation of Apache Kafka 4.3.2 and Strimzi 1.3.1, and GLM-5.3-Flash (prompt kbc/4) checked
  them against the chunk. Title, claim and condition are the model's restatements. They are not
  documentation, may be partial, and are not a primary source. Check a frame against its source file
  and commit before you act on it.
- Audit: an independent audit rated 200 entries drawn from the 7,028 accepted ones: 178 ok (89.0 %,
  90 % interval 84.7 % to 92.4 %), 22 partial, 0 wrong. A second rater agreed on 50 of 50 re-rated
  entries. The bar fixed before the audit was 190 of 200; it was not met. After the result the bar
  was changed to 80 % for the dataset release only. The 22 partial entries drop a condition, a
  version or a scope, which can mislead a reader. The numbers are in `facts.audit` of the manifest
  and in `NOTICE`.
- `required_collector` comes from a rule table, not from a check of each frame. 3 of the 880
  conditional frames have one: the mapping is a contract with very small coverage so far. A `null`
  does not mean that no collector could help, and a collector cannot prove the absence of something
  outside what it inspects.
- The bundle is a mixed-licence work. The parts of `catalogues/kubernetes.json` and
  `catalogues/semantic_rules.json` taken from the Kubernetes website are CC BY 4.0 and need the
  attribution in `NOTICE`; whether they may be redistributed is for the repository owner to confirm.
  The content sources are derived from the bytes of the catalogues, so a source that a catalogue
  uses without a `sources` entry or a `raw/<name>/` or `raw_catalogue/<name>/` path is not found.
- The bundle is not endorsed by the Apache Software Foundation, the Strimzi authors, The Kubernetes
  Authors or The Linux Foundation.
