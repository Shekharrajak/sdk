# Spark-to-Trainer shared-memory test on Kind

Use a disposable two-worker, Docker-based Kind cluster. Install the Kubeflow Spark Operator and Trainer with JobSet, and configure the Spark Operator to watch the test namespace. Start with the [existing Spark setup script](../../../hack/e2e-setup-cluster.sh).

```bash
export KUBECONFIG="$(mktemp)"
SPARK_TEST_CLUSTER=shared-cache-e2e SPARK_TEST_NAMESPACE=shared-cache-e2e \
  bash hack/e2e-setup-cluster.sh

helm upgrade --install kubeflow-trainer oci://ghcr.io/kubeflow/charts/kubeflow-trainer \
  --version 2.4.0 --namespace kubeflow-system --create-namespace \
  --set runtimes.torchDistributed.enabled=true --wait
```

Build and load the test image from the repository root. Set `SPARK_IMAGE` if you need a different Python-enabled Spark image. Use the same Python minor version for the test client and the Spark image. For Comet coverage, copy a Linux Comet JAR matching the Spark version and node architecture into the build context's `jars` directory before building, and set `KUBEFLOW_CACHE_E2E_COMET=1` for pytest.

```bash
build_context="$(mktemp -d)"
mkdir "$build_context/jars"
cp examples/spark/shared_memory_cache.py "$build_context/"
docker build -f test/e2e/spark/Dockerfile.shared-cache \
  --build-arg SPARK_IMAGE="${SPARK_IMAGE:-apache/spark:4.0.4}" \
  -t kubeflow-shared-cache-e2e:v1 "$build_context"
kind load docker-image kubeflow-shared-cache-e2e:v1 --name shared-cache-e2e

KUBEFLOW_CACHE_E2E_CLUSTER=shared-cache-e2e \
  .venv/bin/python -m pytest -q test/e2e/spark/test_spark_trainer_shared_cache.py
```

The test creates a local PV backed by one Kind worker's `/dev/shm`. Spark commits four Arrow shards after an injected task retry. The test deletes Spark and the source data before Trainer verifies 4,096 rows in each of two epochs using read-only Arrow views. A separate case verifies that Kubernetes rejects placement on the other worker.

The test removes its resources on exit. Delete the disposable Kind cluster after testing.
