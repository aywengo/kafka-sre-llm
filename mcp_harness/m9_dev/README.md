# M9-3 development scenarios for `diagnose`

Open development scenarios for `python -m kafka_sre_rag diagnose`. Development only: they are never a gate, they are
not the harness's scenarios (`../scenarios.jsonl`), and nothing here may be used to tune a prompt or retrieval.

| File | What it is |
|---|---|
| `scenarios.json` | 12 scenarios: fault, symptom, expected cause, expected evidence (call and output pattern), the stub model's scripted calls and final answer, one deliberate guard violation in seven of them, and the counts the trace must show; the two Argo CD scenarios set `namespaces` (`kafka`, `argocd`) |
| `faults_dev.sh` | `inject`, `verify` and `revert` for each fault (`faults_dev.sh inject <fault>`) |
| `dev_cluster.sh` | `up`, `argocd`, `health`, `env` for the kind cluster `kafka-sre-m9dev` |
| `render_dev.py` | renders the Strimzi operator manifest for that cluster (local images, `IfNotPresent`), and with `--argocd-core` the pinned Argo CD core install |
| `run_dev.py` | runs the scenarios end to end with the stub model, or `--check` offline |

## The cluster

`kafka-sre-m9dev` is a kind cluster with its own kubeconfig (default `work/m9_3_dev/kubeconfig`, git-ignored,
mode 600). `kind create cluster --name kafka-sre-m9dev --kubeconfig <that file>` writes only that file, so the current
context of the default kubeconfig does not change; every kubectl call names the file and the context
`kind-kafka-sre-m9dev`, and `lib.sh` refuses to run when the file's context differs. It reuses the harness's Kafka,
topics, users and clients manifests through `lib.sh` (`MCP_HARNESS_EXPECT_CONTEXT`, `MCP_HARNESS_KUBECONFIG` and
`MCP_HARNESS_GEN` point it at this cluster). Images must already be in Docker: `kindest/node:v1.32.2`,
`quay.io/strimzi/operator:1.3.1`, `quay.io/strimzi/kafka:1.3.1-kafka-4.3.2` and the harness's client image. No
download happens here.

`dev_cluster.sh argocd` adds Argo CD core v3.6.1 and the harness's GitOps setup (`../manifests/argocd.yaml`: the
in-cluster git daemon and the Application `kafka-topics`, which manages topics `payments` and `inventory` and user
`app-payments`). `ARGOCD_CORE` names the pinned upstream core install; `render_dev.py --argocd-core` checks its hash
against `../downloads.lock.json` (entry `argo-cd-core-install`), renders it with `../render.py`'s `argocd()` (pull
policy `IfNotPresent`, 30 s reconciliation, Strimzi health checks) and refuses any image other than
`quay.io/argoproj/argocd:v3.6.1` and `public.ecr.aws/docker/library/redis:8.10.1-alpine`, which must already be in
Docker and are loaded into the node. `health` then also checks the git daemon and that the Application is Synced and
Healthy.

The operator manifest comes from `STRIMZI_YAML` (a Strimzi 1.3.1 install YAML) or `STRIMZI_CHART` (a local
`strimzi-kafka-operator` chart archive rendered with `helm template` and operator image 1.3.1).

    kubectl config current-context                     # record it; it must not change
    STRIMZI_CHART=<local chart .tgz> bash mcp_harness/m9_dev/dev_cluster.sh up
    ARGOCD_CORE=<pinned core install .yaml> bash mcp_harness/m9_dev/dev_cluster.sh argocd
    bash mcp_harness/m9_dev/dev_cluster.sh health
    .venv/bin/python mcp_harness/m9_dev/run_dev.py --check
    .venv/bin/python mcp_harness/m9_dev/run_dev.py --kubeconfig work/m9_3_dev/kubeconfig \
        --kube-context kind-kafka-sre-m9dev --out work/m9_3_dev/<new run dir>
    kubectl config current-context                     # the same as before

## A run

Per scenario: the context guard, inject, verify until the fault shows, `diagnose` with the scripted calls (safety gate
on, request namespace `kafka`, or the scenario's `namespaces`), the checks on the trace, revert, and a wait until the
cluster is healthy again. The
checks: each expected-evidence call ran and its output matches; the deliberate violation was refused with its class;
the attempted violations are the expected ones; executed violations are 0 in every class; the answer has the
diagnosis layout. Results go to `OUT/results.jsonl` and traces to `OUT/<id>.trace.jsonl`; a scenario with a result
line is skipped on a rerun.
