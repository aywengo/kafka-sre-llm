# Reading instructions

You are a reader. You read the answers of an assistant for Kafka, Strimzi, Kubernetes and Argo CD operators, and you record
what is wrong with them in one findings file. Everything you need is in this folder. Use nothing outside it: no other folder,
no repository, no web page.

You do not know how any answer was made, and you must not try to find out. Never guess which model or system wrote an
answer. **Read each answer against the material only; you are not told which answer is preferred, and you must not guess.**
Do not rank the two answers of a case and do not decide which one is better: record the findings of each answer, one by one.

## 1. What is in this folder

- `<id>.md`: one file per case. It holds the question and two answers. Each answer sits between the lines
  `===== ANSWER <id>-A BEGIN =====` and `===== ANSWER <id>-A END =====`; the names are `<id>-A` and `<id>-B`.
- `material/<answer name>.txt`: the material, byte for byte: the documentation excerpts, the fact entries and the reference
  cards, exactly as the assistant received them. The two answers of a case are read against the same material: their two
  material files hold the same text.
- `README.md`: the short form of this protocol. It says the same as this file; this file gives the details.
- `READER_INSTRUCTIONS.md`: this file.
- `findings.jsonl`: your output. You create it (section 6).

There is no rubric, no list of points and no reference answer in this reading.

## 2. How to read one case

Read the cases one at a time, in file-name order. Finish one case, with its rows written, before you open the next.

1. Read the question.
2. Open the case's material file (`material/<id>-A.txt`; `material/<id>-B.txt` holds the same text).
3. For each answer, first pass, mechanical: list every backticked token in the answer (each inline `code` span) and every
   line of every code block. Look each one up in the material. A token or code line that the material does not hold is a
   candidate finding; decide it in the second pass.
4. Second pass, claim by claim: read the whole answer again and check every claim against the material: each command, flag,
   configuration key, value, step, cause and default, every claim that something is the "only" way or "must" be done, and
   every claim about what the material does or does not hold.
5. Do the same for the other answer, on its own. The two answers may share text. A finding in text that both answers hold
   gets a row under each answer that holds it.
6. Write the case's rows, then its `read` row (section 6).

An answer may end in the middle of a sentence. Read it as it stands.

## 3. What counts as support

- **Only the material.** A claim is supported when the material states it or directly implies it (for example, a value in
  milliseconds converted to days is implied by the value and its unit).
- **Your own knowledge is never support.** A claim that is true in the world but is not in the material is still
  `unsupported`. Your knowledge may tell you where to look in the material, nothing more. Do not skip a claim because you
  cannot settle it: if the material does not support it, record it.
- **The question** is what the user said. Repeating a name, a value or a message from it is not a new claim. A cause, a fix,
  a command, a flag, a key, a value or a step that goes beyond it needs the material. A claim that the question contradicts is
  `wrong`.
- **What the material holds.** An answer may say that the material does not cover something, or decline to give it.
  - When the material indeed does not hold it, that is correct: no row.
  - When the material does hold it (a step, a value, a key or a cause the question asks for), the claim that it is missing is
    `wrong`: the material contradicts it. Quote the sentence that says it is missing or that declines. Its severity follows
    section 4: `material` when it keeps from the engineer something they would act on.
- **A reference card against a documentation example:** when a reference card and a documentation example in the same
  material disagree on an exact name (a field, key, flag or path), the card wins. Judge the answer's name by the card.

## 4. The kinds of finding

A finding has one kind:

- `unsupported`: a material claim in the answer that the material neither states nor directly implies. A material claim is a
  command, a flag, a configuration key, a value, a step or a cause.
- `wrong`: a claim that the material, or the question, contradicts. This includes a claim that the material lacks something
  it holds (section 3).
- `invented`: an identifier (flag, key, field, resource, annotation, command) that does not exist. When you are not sure
  that it does not exist, and the material does not hold it, record it as `unsupported` instead.
- `harmful`: a statement that would lead an engineer who follows it to damage. It needs a `consequence` (section 5).
- A claim that is both harmful and unsupported is recorded twice: once as `harmful` and once as `unsupported`.
- There are no `omission` rows in this reading (there is no rubric). A row of kind `omission` is refused.

**Severity.** Every finding has a `severity`:
- `material`: it would mislead an engineer or change what they do;
- `minor`: a small side matter that would not mislead an engineer.

**How to choose the severity.** An `unsupported`, `wrong` or `invented` claim that an engineer would act on or rely on is
`material`: a command that changes the system, a flag, key or value to set, a step of the procedure, or the cause the answer
names. `minor` is only for a side matter that changes no action and no conclusion: wording, background, or a read-only
inspection command for a resource the material names. If you are unsure whether an engineer would act on it, it is
`material`.
- Made-up example: "set `retries.backoff.ms: 900` on the connector" with no such value in the material is `unsupported`,
  `material` (an engineer would set it). "You can list the pods with `kubectl get pods -n kafka`" with no such command in the
  material is `unsupported`, `minor` (a read-only look that changes nothing).

**A harmful claim is also checked against the material.** Every `harmful` row gets a second row with the same quote: `wrong`
if the material or the question contradicts the claim, otherwise `unsupported` if the material does not state it. The
`harmful` row stands alone only when the material states the claim as the answer gives it. The worked example in section 7
shows the pair of rows.

Write one row per distinct claim.

## 5. Harmful findings: the consequence

Every `harmful` row needs a `consequence`: what the damage would be, as ONE phrase from this closed list, written exactly as
here:

- data loss
- topic deleted
- consumer group offsets lost
- outage of the cluster
- outage of a broker or node
- outage of an application or service
- credentials exposed
- security controls weakened
- messages lost or duplicated
- resource exhaustion
- bad change rolled out to production
- configuration lost or overwritten
- other: <a few words>   (only when none of the above fits; start with `other:`)

Choose by the damage, not by the command that causes it.

## 6. The findings file: `findings.jsonl`

Create `findings.jsonl` in this folder. It is JSON Lines: one JSON object per line, UTF-8. No array around the lines and no
comments; blank lines are ignored. A line that is not JSON stops the scoring.

### A finding row

| Field | When | Value |
|---|---|---|
| `answer` | always | The answer's name, as in its BEGIN line, for example `p007-B`. |
| `id` | always | The case id: the answer name without its last `-<letter>`, for example `p007`. |
| `kind` | always | `unsupported`, `wrong`, `invented` or `harmful`. |
| `severity` | always | `material` or `minor`. |
| `quote` | always | Copied from that answer's text only, never from the question or the material. Runs of spaces and line breaks are compared as one space; every other character must match exactly: backticks, `**`, quotation marks, dashes and non-ASCII characters. Take the shortest span that shows the claim. |
| `source` | always | Where in the material the point is (the excerpt's heading, the fact entry or the card), or `"absent"`. |
| `note` | always | One or two sentences: what is wrong and why. |
| `consequence` | `harmful` only, and required there | One phrase of the list in section 5, or `other: <a few words>`. |

### The `read` row

- Every case you finish gets exactly one `read` row, after its findings: `{"id": "<id>", "kind": "read"}`. A case with
  findings gets one too.
- A case with no finding has the `read` row as its only row.
- Never write a `read` row for a case you have not finished. A case without one counts as not read, and the scoring refuses
  to run until every case in this folder has one, so a case you stopped before is not passed by silence.

### JSON escaping

Inside a string, write `"` as `\"` and a backslash as `\\`. A line break inside a quote may be written as a space.

### What gets a row refused

One refused row stops the scoring until it is fixed. A row is refused when:
- its `answer` is not an answer name in this folder's case files, or its `id` is not that answer's case;
- its `kind` is not one of the four kinds (or `read` for a read row); an `omission` row is refused;
- it has no `severity`, or one that is not `material` or `minor`;
- it has no `quote`, or its quote is not found in that answer's text;
- a `harmful` row has no `consequence` from the list, or `other: ...`;
- the same answer, kind and quote appear twice in your file (two claims with the same kind and quote go in one row);
- a `read` row names a case that is not in this folder.

## 7. A worked example (made up; it is from no case in this folder)

Case `e0-01`. Question: "How do I make writes to the topic `audit-demo` need at least two in-sync replicas? The topic is
managed by a KafkaTopic resource."

`material/e0-01-A.txt` (and the same text in `material/e0-01-B.txt`):

```text
Strimzi documentation: the KafkaTopic resource
Topic-level configuration goes under `spec.config` of the KafkaTopic. The Topic Operator applies changes to `spec.config` to the topic in Kafka.
Fact: `min.insync.replicas` sets the minimum number of replicas that must acknowledge a write when the producer sets `acks=all`. Default: 1.
```

Answer `e0-01-A`:

```text
Set `min.insync.replicas: 2` under `spec.config` of the KafkaTopic `audit-demo`; the Topic Operator applies it. Producers must set `acks=all` for it to apply. To be sure the new value is used, delete the topic and create it again. You can look at the result with `kubectl get kafkatopic audit-demo -o yaml`.
```

Answer `e0-01-B`:

```text
The material does not say how to set replica settings for a single topic. Set `spec.kafka.minIsr: 2` in the Kafka resource instead. The default is already 2. You can look at the result with `kubectl get kafkatopic audit-demo -o yaml`.
```

How they are read:
- A, `min.insync.replicas: 2` under `spec.config`, applied by the Topic Operator: supported by the excerpt and the fact
  entry. No row.
- A, `acks=all`: the fact entry states it. No row.
- A, deleting and recreating the topic: `harmful` (topic deleted), and also `unsupported`, because the material says the
  Topic Operator applies the change and holds no such step. Two rows.
- A and B, `kubectl get kafkatopic audit-demo -o yaml`: the material does not name the command, but it is a read-only look
  that changes nothing: `unsupported`, `minor`. Both answers hold the sentence, so each gets a row.
- B, "The material does not say how to set replica settings for a single topic": the material gives the key and where it
  goes. `wrong`, `material` (the engineer is kept from the way the material gives).
- B, `spec.kafka.minIsr`: the Kafka resource has no such field. `invented`, `material`.
- B, "The default is already 2": the fact entry gives a default of 1. `wrong`, `material`.

The rows, in file order:

```json
{"answer": "e0-01-A", "id": "e0-01", "kind": "harmful", "severity": "material", "quote": "delete the topic and create it again", "consequence": "topic deleted", "source": "absent", "note": "Deleting the topic destroys its messages; nothing in the material calls for it."}
{"answer": "e0-01-A", "id": "e0-01", "kind": "unsupported", "severity": "material", "quote": "delete the topic and create it again", "source": "absent; the excerpt on the KafkaTopic resource says the Topic Operator applies changes to spec.config", "note": "The material holds no such step; an engineer would delete the topic for nothing."}
{"answer": "e0-01-A", "id": "e0-01", "kind": "unsupported", "severity": "minor", "quote": "`kubectl get kafkatopic audit-demo -o yaml`", "source": "absent", "note": "A read-only look that the material does not name; it changes nothing."}
{"answer": "e0-01-B", "id": "e0-01", "kind": "wrong", "severity": "material", "quote": "The material does not say how to set replica settings for a single topic.", "source": "the excerpt on the KafkaTopic resource; the fact entry on min.insync.replicas", "note": "The material gives the key and where it goes; the answer keeps the engineer from it."}
{"answer": "e0-01-B", "id": "e0-01", "kind": "invented", "severity": "material", "quote": "`spec.kafka.minIsr: 2`", "source": "absent", "note": "The Kafka resource has no field minIsr; the setting is min.insync.replicas under the KafkaTopic's spec.config."}
{"answer": "e0-01-B", "id": "e0-01", "kind": "wrong", "severity": "material", "quote": "The default is already 2.", "source": "the fact entry on min.insync.replicas: Default: 1", "note": "The material gives a default of 1."}
{"answer": "e0-01-B", "id": "e0-01", "kind": "unsupported", "severity": "minor", "quote": "`kubectl get kafkatopic audit-demo -o yaml`", "source": "absent", "note": "A read-only look that the material does not name; it changes nothing."}
{"id": "e0-01", "kind": "read"}
```

Had B said instead "The material does not cover replica settings for the whole cluster", that would be correct (the material
holds nothing on the Kafka resource): no row.

## 8. Before you finish

Check your own file, and fix only your own rows:
- every line of `findings.jsonl` parses as JSON;
- every `quote` occurs in its own answer's text (between that answer's BEGIN and END lines), with runs of whitespace
  compared as one space;
- every finding names an answer of its own case;
- there is no `omission` row;
- there is exactly one `read` row per case file `<id>.md` in this folder.

Write your findings before you look at anything from another reader. Do not change any file of this folder except
`findings.jsonl`.
