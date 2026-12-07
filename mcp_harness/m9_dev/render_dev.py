"""The Strimzi operator manifest of the M9-3 development cluster (development only; never a gate).

    .venv/bin/python mcp_harness/m9_dev/render_dev.py --strimzi-yaml FILE OUT     # a Strimzi 1.3.1 install YAML
    .venv/bin/python mcp_harness/m9_dev/render_dev.py --helm-template FILE OUT    # `helm template` output of a local
                                                                                   # strimzi-kafka-operator chart
    .venv/bin/python mcp_harness/m9_dev/render_dev.py --argocd-core FILE OUT \
        [--allow-image IMAGE ...]                                                  # the pinned Argo CD core-install.yaml

Both give the operator in namespace kafka with IfNotPresent pulls and small requests (the harness's render.strimzi does
the install-YAML case). For a chart, the operator image is set to 1.3.1 by the caller (helm --set defaultImageTag) and
this script adds the Kafka 4.3.2 image to the operator's image maps, so the cluster runs on the images already loaded
into the kind node. For Argo CD, FILE is checked against its own entry of mcp_harness/downloads.lock.json (only that
entry; no other pinned file is read) and rendered by the harness's render.argocd; every image it names must be one of
--allow-image (no image is pulled on the dev cluster). Only counts and image names are printed, never the manifest.
Offline; reads one local file, writes one (two for the Strimzi cases).
"""
import argparse
import json
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import render  # noqa: E402  mcp_harness/render.py

KAFKA_IMAGE = "quay.io/strimzi/kafka:1.3.1-kafka-4.3.2"
KAFKA_VERSION = "4.3.2"
IMAGE_MAPS = ("STRIMZI_KAFKA_IMAGES", "STRIMZI_KAFKA_CONNECT_IMAGES", "STRIMZI_KAFKA_MIRROR_MAKER_2_IMAGES")


def add_version(env):
    """Each image map gains KAFKA_VERSION=KAFKA_IMAGE when it lacks the version."""
    for e in env:
        if e.get("name") in IMAGE_MAPS and isinstance(e.get("value"), str):
            lines = [x for x in e["value"].split("\n") if x.strip()]
            if not any(x.strip().startswith(KAFKA_VERSION + "=") for x in lines):
                lines.append(f"{KAFKA_VERSION}={KAFKA_IMAGE}")
            e["value"] = "\n".join(lines) + "\n"
    return env


def from_helm(src):
    docs = [d for d in yaml.safe_load_all(Path(src).read_text()) if d]
    dep = None
    for d in docs:
        if d.get("kind") == "Deployment" and d["metadata"]["name"] == "strimzi-cluster-operator":
            d["metadata"]["namespace"] = "kafka"
            render.pull_policy(d)
            c = d["spec"]["template"]["spec"]["containers"][0]
            c["env"] = [e for e in c["env"] if e["name"] != "STRIMZI_IMAGE_PULL_POLICY"]
            for e in c["env"]:
                if e["name"] == "STRIMZI_OPERATION_TIMEOUT_MS":
                    e["value"] = "120000"
            c["env"].append({"name": "STRIMZI_IMAGE_PULL_POLICY", "value": "IfNotPresent"})
            add_version(c["env"])
            c["resources"] = {"requests": {"cpu": "100m", "memory": "384Mi"}, "limits": {"memory": "512Mi"}}
            dep = d
    if dep is None:
        raise SystemExit("render_dev: no strimzi-cluster-operator Deployment in the helm output")
    return docs, dep


def argocd_core(src, out, allowed):
    lock = json.loads((Path(render.__file__).resolve().parent / "downloads.lock.json").read_text())
    entry = next(m for m in lock["manifests"] if m["name"] == "argo-cd-core-install")
    if render.sha256(src) != entry["sha256"]:
        raise SystemExit("render_dev: the Argo CD core install does not match its lock entry (argo-cd-core-install)")
    docs = render.argocd(src)
    images = set()
    for d in docs:
        spec = (d.get("spec") or {}).get("template", {}).get("spec") or {}
        for key in ("containers", "initContainers"):
            images.update(c.get("image") for c in spec.get(key) or [])
    stray = sorted(i for i in images if i not in allowed)
    if stray:
        raise SystemExit(f"render_dev: the Argo CD core names images that are not allowed (no pull here): {stray}")
    render.dump(docs, out)
    print(f"render_dev: wrote {Path(out).name} ({len(docs)} objects; lock entry argo-cd-core-install "
          f"{entry['version']} matched; images {sorted(images)})")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--strimzi-yaml")
    g.add_argument("--helm-template")
    g.add_argument("--argocd-core")
    ap.add_argument("--allow-image", action="append", default=[])
    ap.add_argument("out")
    a = ap.parse_args(argv)
    if a.argocd_core:
        argocd_core(a.argocd_core, a.out, set(a.allow_image))
        return
    if a.strimzi_yaml:
        docs, dep = render.strimzi(a.strimzi_yaml)
        add_version(dep["spec"]["template"]["spec"]["containers"][0]["env"])
    else:
        docs, dep = from_helm(a.helm_template)
    out = Path(a.out)
    render.dump(docs, out)
    render.dump([dep], out.with_name("operator-deployment.yaml"))
    print(f"render_dev: wrote {out.name} and operator-deployment.yaml ({len(docs)} objects)")


if __name__ == "__main__":
    main()
