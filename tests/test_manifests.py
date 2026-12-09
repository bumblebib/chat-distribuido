"""Checagem estrutural dos manifestos Kubernetes (não exige cluster)."""
import glob
import os

import yaml

K8S = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "k8s")


def _docs():
    out = []
    for path in sorted(glob.glob(os.path.join(K8S, "*.yaml"))):
        if path.endswith("kustomization.yaml"):
            continue
        out += [d for d in yaml.safe_load_all(open(path)) if d]
    return out


def _by(kind, name):
    return next(d for d in _docs() if d["kind"] == kind and d["metadata"]["name"] == name)


def test_chat_deployment_has_two_replicas_and_probes():
    dep = _by("Deployment", "chat")
    assert dep["spec"]["replicas"] >= 2
    containers = dep["spec"]["template"]["spec"]["containers"]
    assert [c["name"] for c in containers] == ["chat"]          # Flask sozinho no Pod
    c = containers[0]
    assert "readinessProbe" in c and "livenessProbe" in c
    assert "cpu" in c["resources"]["requests"]                  # necessário para o HPA por CPU


def test_redis_is_its_own_deployment_not_a_sidecar():
    redis_dep = _by("Deployment", "redis")
    chat_dep = _by("Deployment", "chat")
    assert redis_dep["spec"]["replicas"] == 1
    assert "redis" in redis_dep["spec"]["template"]["spec"]["containers"][0]["image"]
    names = [c["name"] for c in chat_dep["spec"]["template"]["spec"]["containers"]]
    assert "redis" not in names                                 # nada de sidecar
    assert _by("Service", "redis")["spec"]["selector"] == redis_dep["spec"]["selector"]["matchLabels"]


def test_chat_talks_to_redis_by_service_name():
    cm = _by("ConfigMap", "chat-config")["data"]
    assert cm["REDIS_URL"].startswith("redis://redis:")         # nome do Service
    assert int(cm["HISTORY_LIMIT"]) > 0


def test_service_and_hpa():
    svc = _by("Service", "chat")
    assert svc["spec"]["selector"] == _by("Deployment", "chat")["spec"]["selector"]["matchLabels"]
    hpa = _by("HorizontalPodAutoscaler", "chat")
    assert hpa["spec"]["scaleTargetRef"]["name"] == "chat"
    assert hpa["spec"]["minReplicas"] >= 2
    metric = hpa["spec"]["metrics"][0]["resource"]
    assert metric["name"] == "cpu"
