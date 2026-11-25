# Copyright The Kubeflow Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Exercise the shared-RAM handoff through SparkClient and TrainerClient on Kind."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from io import BytesIO
import json
import os
from pathlib import Path
import subprocess
import tarfile
import time
from typing import Any
from uuid import uuid4

import pytest

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not os.getenv("KUBEFLOW_CACHE_E2E_CLUSTER"),
        reason="Set KUBEFLOW_CACHE_E2E_CLUSTER to a disposable Docker-based Kind cluster",
    ),
]

MOUNT = Path("/mnt/training-cache")
CACHE_FILE = MOUNT / "shards.arrow"
VOLUME = "training-cache"
LABEL = "kubeflow.org/shared-cache-e2e"
TIMEOUT = 120
Pod = dict[str, Any]


def _command(*args: str, stdin: str | None = None, timeout: int = 30) -> str:
    result = subprocess.run(args, input=stdin, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"{' '.join(args)} failed:\n{result.stdout}{result.stderr}")
    return result.stdout


def _wait_for(check: Callable[[], bool], description: str) -> None:
    deadline = time.monotonic() + TIMEOUT
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(2)
    raise TimeoutError(f"Timed out waiting for {description}")


@dataclass(frozen=True)
class CacheFixture:
    kubeconfig: Path
    namespace: str
    node: str
    other_node: str
    claim: str
    node_path: str
    image: str

    def kubectl(self, *args: str, stdin: str | None = None, timeout: int = 30) -> str:
        return _command(
            "kubectl",
            "--kubeconfig",
            str(self.kubeconfig),
            "-n",
            self.namespace,
            *args,
            stdin=stdin,
            timeout=timeout,
        )

    def pods(self, selector: str) -> list[Pod]:
        result = json.loads(self.kubectl("get", "pods", "-l", selector, "-o", "json"))
        return result["items"]

    def delete(self, resource: str, name: str, *, cascade: str = "foreground") -> None:
        self.kubectl(
            "delete",
            resource,
            name,
            "--ignore-not-found",
            f"--cascade={cascade}",
            f"--timeout={TIMEOUT}s",
            timeout=TIMEOUT + 15,
        )

    def delete_trainjob(self, name: str) -> None:
        self.delete("trainjob", name, cascade="background")
        _wait_for(
            lambda: (
                not self.kubectl("get", "jobset", name, "--ignore-not-found", "-o", "name")
                and not self.pods(f"jobset.sigs.k8s.io/jobset-name={name}")
            ),
            f"Trainer pods for {name} to stop",
        )

    def diagnose(self) -> None:
        try:
            print(
                self.kubectl("get", "sparkconnects,trainjobs,jobsets,pods,pvc,events", "-o", "wide")
            )
        except (RuntimeError, subprocess.TimeoutExpired) as error:
            print(f"Could not collect cluster diagnostics: {error}")


@pytest.fixture
def cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[CacheFixture]:
    from examples.spark.shared_memory_cache import SLOT_SIZE, SLOTS

    cluster = os.environ["KUBEFLOW_CACHE_E2E_CLUSTER"]
    namespace = os.getenv("KUBEFLOW_CACHE_E2E_NAMESPACE", "shared-cache-e2e")
    kubeconfig = tmp_path / "kubeconfig"
    kubeconfig.write_text(
        _command("kind", "get", "kubeconfig", "--name", cluster), encoding="utf-8"
    )
    monkeypatch.setenv("KUBECONFIG", str(kubeconfig))
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)

    nodes = json.loads(
        _command("kubectl", "--kubeconfig", str(kubeconfig), "get", "nodes", "-o", "json")
    )["items"]
    workers = sorted(
        node["metadata"]["name"]
        for node in nodes
        if "node-role.kubernetes.io/control-plane" not in node["metadata"]["labels"]
    )
    assert len(workers) >= 2, "The Kind cluster must have two worker nodes"

    claim = f"shared-cache-{uuid4().hex[:8]}"
    node_path = f"/dev/shm/{claim}"
    fixture = CacheFixture(
        kubeconfig,
        namespace,
        workers[0],
        workers[1],
        claim,
        node_path,
        os.getenv("KUBEFLOW_CACHE_E2E_IMAGE", "kubeflow-shared-cache-e2e:v1"),
    )
    hostname = fixture.kubectl(
        "get",
        "node",
        fixture.node,
        "-o",
        "jsonpath={.metadata.labels.kubernetes\\.io/hostname}",
    )
    fixture.kubectl("get", "namespace", namespace)
    assert (
        _command("docker", "exec", fixture.node, "stat", "-f", "-c", "%T", "/dev/shm").strip()
        == "tmpfs"
    )

    try:
        _command(
            "docker",
            "exec",
            "-i",
            fixture.node,
            "sh",
            "-se",
            "--",
            node_path,
            str(SLOTS * SLOT_SIZE),
            stdin=(
                'mkdir -m 770 "$1" "$1/attempts"\n'
                'truncate -s "$2" "$1/shards.arrow"\n'
                'chmod 660 "$1/shards.arrow"\n'
                'chown -R 185:0 "$1"\n'
            ),
        )
        volume = {
            "apiVersion": "v1",
            "kind": "PersistentVolume",
            "metadata": {"name": claim},
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "capacity": {"storage": "4Mi"},
                "storageClassName": "",
                "persistentVolumeReclaimPolicy": "Retain",
                "local": {"path": node_path},
                "claimRef": {"namespace": namespace, "name": claim},
                "nodeAffinity": {
                    "required": {
                        "nodeSelectorTerms": [
                            {
                                "matchExpressions": [
                                    {
                                        "key": "kubernetes.io/hostname",
                                        "operator": "In",
                                        "values": [hostname],
                                    }
                                ],
                            }
                        ],
                    },
                },
            },
        }
        pvc = {
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": claim},
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "resources": {"requests": {"storage": "4Mi"}},
                "storageClassName": "",
                "volumeName": claim,
            },
        }
        fixture.kubectl(
            "create",
            "-f",
            "-",
            stdin=json.dumps({"apiVersion": "v1", "kind": "List", "items": [volume, pvc]}),
        )
        fixture.kubectl(
            "wait",
            "pvc",
            claim,
            "--for=jsonpath={.status.phase}=Bound",
            f"--timeout={TIMEOUT}s",
            timeout=TIMEOUT + 15,
        )
        yield fixture
    finally:
        fixture.delete("pvc", claim)
        fixture.delete("pv", claim)
        _command("docker", "exec", fixture.node, "rm", "-rf", node_path)


def _assert_mount(pod: Pod, cache: CacheFixture, *, read_only: bool) -> None:
    spec = pod["spec"]
    assert spec["nodeName"] == cache.node, pod["metadata"]["name"]
    assert any(
        volume["name"] == VOLUME and volume["persistentVolumeClaim"]["claimName"] == cache.claim
        for volume in spec["volumes"]
    )
    assert any(
        mount["name"] == VOLUME
        and mount["mountPath"] == str(MOUNT)
        and mount.get("readOnly", False) == read_only
        for container in spec["containers"]
        for mount in container.get("volumeMounts", [])
    )


def _submit_reader(
    cache: CacheFixture, name: str, shards: list[dict[str, int]], *, node: str | None = None
) -> None:
    from kubeflow.common.types import KubernetesBackendConfig
    from kubeflow.trainer import CustomTrainerContainer, TrainerClient
    from kubeflow.trainer.options import (
        ContainerPatch,
        JobSetSpecPatch,
        JobSetTemplatePatch,
        JobSpecPatch,
        JobTemplatePatch,
        Name,
        PodSpecPatch,
        PodTemplatePatch,
        ReplicatedJobPatch,
        RuntimePatch,
        TrainerCommand,
        TrainingRuntimeSpecPatch,
    )

    patch = PodSpecPatch(
        volumes=[
            {
                "name": VOLUME,
                "persistentVolumeClaim": {"claimName": cache.claim, "readOnly": True},
            }
        ],
        containers=[
            ContainerPatch(
                name="node",
                volume_mounts=[{"name": VOLUME, "mountPath": str(MOUNT), "readOnly": True}],
            )
        ],
        node_selector={"kubernetes.io/hostname": node} if node else None,
    )
    runtime_patch = RuntimePatch(
        training_runtime_spec=TrainingRuntimeSpecPatch(
            template=JobSetTemplatePatch(
                spec=JobSetSpecPatch(
                    replicated_jobs=[
                        ReplicatedJobPatch(
                            name="node",
                            template=JobTemplatePatch(
                                spec=JobSpecPatch(template=PodTemplatePatch(spec=patch))
                            ),
                        )
                    ]
                )
            ),
        )
    )
    command = (
        "import json, os\n"
        "from pathlib import Path\n"
        "from examples.spark.shared_memory_cache import _train\n"
        "_train(Path(os.environ['CACHE_FILE']), json.loads(os.environ['CACHE_SHARDS']))"
    )
    trainer = TrainerClient(
        KubernetesBackendConfig(
            config_file=str(cache.kubeconfig),
            namespace=cache.namespace,
        )
    )
    trainer.train(
        runtime="torch-distributed",
        trainer=CustomTrainerContainer(
            image=cache.image,
            num_nodes=1,
            resources_per_node={"cpu": "500m", "memory": "512Mi"},
            env={"CACHE_FILE": str(CACHE_FILE), "CACHE_SHARDS": json.dumps(shards)},
        ),
        options=[Name(name), TrainerCommand(command=["python3", "-c", command]), runtime_patch],
    )


def test_spark_trainer_handoff_after_spark_shutdown(cache: CacheFixture, tmp_path: Path) -> None:
    from examples.spark.shared_memory_cache import _publish, _write_source
    from kubeflow_spark_api import models

    from kubeflow.common.types import KubernetesBackendConfig
    from kubeflow.spark import Driver, SparkClient
    from kubeflow.spark.options import Name
    from kubeflow.trainer import TrainerClient

    session = f"{cache.claim}-spark"
    job = f"{cache.claim}-trainer"
    sdk_config = KubernetesBackendConfig(
        config_file=str(cache.kubeconfig), namespace=cache.namespace
    )
    spark = SparkClient(sdk_config)
    require_comet = os.getenv("KUBEFLOW_CACHE_E2E_COMET") == "1"
    spark_conf = {
        "spark.sql.files.maxPartitionBytes": "4m",
        "spark.task.maxFailures": "2",
        f"spark.kubernetes.executor.label.{LABEL}": session,
    }
    if require_comet:
        spark_conf.update(
            {
                "spark.plugins": "org.apache.spark.CometPlugin",
                "spark.comet.enabled": "true",
                "spark.comet.exec.enabled": "true",
                "spark.comet.shuffle.enabled": "false",
                "spark.memory.offHeap.enabled": "true",
                "spark.memory.offHeap.size": "128m",
            }
        )

    def mount(resource: models.SparkV1alpha1SparkConnect, _backend: object) -> None:
        for role, container in (
            (resource.spec.server, "spark-kubernetes-driver"),
            (resource.spec.executor, "spark-kubernetes-executor"),
        ):
            role.template = models.IoK8sApiCoreV1PodTemplateSpec.from_dict(
                {
                    "metadata": {"labels": {LABEL: session}},
                    "spec": {
                        "volumes": [
                            {"name": VOLUME, "persistentVolumeClaim": {"claimName": cache.claim}}
                        ],
                        "containers": [
                            {
                                "name": container,
                                "imagePullPolicy": "IfNotPresent",
                                "volumeMounts": [{"name": VOLUME, "mountPath": str(MOUNT)}],
                            }
                        ],
                    },
                }
            )

    source = tmp_path / "source"
    _write_source(source)
    try:
        archive = BytesIO()
        with tarfile.open(fileobj=archive, mode="w") as tar:
            tar.add(source, arcname="source")
        subprocess.run(
            ["docker", "exec", "-i", cache.node, "tar", "-xf", "-", "-C", cache.node_path],
            input=archive.getvalue(),
            check=True,
            timeout=30,
        )
        spark_session = spark.connect(
            driver=Driver(image=cache.image),
            num_executors=1,
            spark_conf=spark_conf,
            options=[Name(session), mount],
            timeout=TIMEOUT,
        )
        features = spark_session.read.parquet((MOUNT / "source").as_uri()).selectExpr(
            "sample_id",
            "sample_id * 3 + 7 AS feature",
        )
        shards = _publish(
            features,
            CACHE_FILE,
            MOUNT / "attempts",
            require_comet=require_comet,
            retry_once=True,
        )
        assert len(shards) == 4
        attempts = _command("docker", "exec", cache.node, "ls", "-1", f"{cache.node_path}/attempts")
        assert len(attempts.splitlines()) == 5
        spark_pods = cache.pods(f"{LABEL}={session}")
        assert len(spark_pods) == 2, spark_pods
        for pod in spark_pods:
            _assert_mount(pod, cache, read_only=False)

        spark_session.stop()
        spark.delete_session(session)
        _wait_for(
            lambda: not cache.pods(f"{LABEL}={session}"), "Spark server and executors to stop"
        )
        _command("docker", "exec", cache.node, "rm", "-rf", f"{cache.node_path}/source")
        _submit_reader(cache, job, shards)
        trainer = TrainerClient(sdk_config)
        trainer.wait_for_job_status(job, timeout=TIMEOUT)
        pods = cache.pods(f"jobset.sigs.k8s.io/jobset-name={job}")
        assert len(pods) == 1, pods
        _assert_mount(pods[0], cache, read_only=True)
        logs = "\n".join(trainer.get_job_logs(job))
        for epoch in (1, 2):
            assert f"Epoch {epoch}: verified 4096 samples with zero-copy Arrow views" in logs
    except Exception:
        cache.diagnose()
        raise
    finally:
        cache.delete_trainjob(job)
        cache.delete("sparkconnect", session)


def test_trainer_cannot_schedule_away_from_cache(cache: CacheFixture) -> None:
    job = f"{cache.claim}-wrong-node"

    def has_volume_conflict() -> bool:
        for pod in cache.pods(f"jobset.sigs.k8s.io/jobset-name={job}"):
            assert not pod["spec"].get("nodeName"), pod
            for condition in pod["status"].get("conditions", []):
                message = condition.get("message", "").lower()
                if (
                    condition["type"] == "PodScheduled"
                    and condition.get("reason") == "Unschedulable"
                    and (
                        "volume node affinity" in message
                        or "persistentvolume's node affinity" in message
                    )
                ):
                    return True
        return False

    try:
        hostname = cache.kubectl(
            "get",
            "node",
            cache.other_node,
            "-o",
            "jsonpath={.metadata.labels.kubernetes\\.io/hostname}",
        )
        _submit_reader(cache, job, [], node=hostname)
        _wait_for(has_volume_conflict, "Trainer placement to fail on the worker without the cache")
    except Exception:
        cache.diagnose()
        raise
    finally:
        cache.delete_trainjob(job)
