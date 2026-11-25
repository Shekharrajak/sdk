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

"""Run the shared-memory example with real local Spark and reader processes."""

import os
from pathlib import Path
import subprocess
import sys

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("KUBEFLOW_RUN_LOCAL_SPARK_TESTS") != "1"
    or sys.platform not in {"linux", "darwin"},
    reason="Set KUBEFLOW_RUN_LOCAL_SPARK_TESTS=1 with full PySpark and Java on Linux or macOS",
)

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "spark" / "shared_memory_cache.py"


def _run_cache_example(tmp_path: Path, *args: str) -> str:
    env = os.environ.copy()
    for key in (
        "SPARK_REMOTE",
        "SPARK_CONNECT_MODE_ENABLED",
        "SPARK_LOCAL_REMOTE",
        "PYSPARK_GATEWAY_PORT",
        "PYSPARK_GATEWAY_SECRET",
        "PYSPARK_SUBMIT_ARGS",
    ):
        env.pop(key, None)
    env["SPARK_CONF_DIR"] = str(tmp_path)
    env["SPARK_LOCAL_IP"] = "127.0.0.1"

    result = subprocess.run(
        [sys.executable, str(EXAMPLE), "--retry-once", *args],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    logs = result.stdout + result.stderr
    assert result.returncode == 0, logs
    assert "Injected failure after staging the first partition" in logs

    expected = [
        "Committed 4 of 5 staged RAM shards",
        "Spark stopped. Starting a separate training reader.",
        "Epoch 1: verified 4096 samples with zero-copy Arrow views",
        "Epoch 2: verified 4096 samples with zero-copy Arrow views",
    ]
    assert [line for line in result.stdout.splitlines() if line in expected] == expected, logs
    return result.stdout


def test_spark_shared_cache_survives_retry_and_shutdown(tmp_path: Path) -> None:
    _run_cache_example(tmp_path)


def test_comet_shared_cache_survives_retry_and_shutdown(tmp_path: Path) -> None:
    comet_jar = os.environ.get("COMET_JAR")
    if not comet_jar:
        pytest.skip("Set COMET_JAR to a Comet JAR matching the local Spark runtime")

    output = _run_cache_example(tmp_path, "--comet-jar", str(Path(comet_jar).resolve(strict=True)))
    assert "CometProject" in output
