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

"""Run Spark and a training reader on one host with a shared-memory Arrow cache.

Requires full PySpark, Java and PyArrow on Linux or macOS. Pass --comet-jar
with a matching Comet build to require a native projection, and --retry-once
to exercise Spark task retries. Spark's mapInArrow runs the writer in a
Python worker. The writer copies batches once into shared RAM.
"""

from __future__ import annotations

from argparse import ArgumentParser
from contextlib import redirect_stdout
import ctypes
from functools import partial
from io import StringIO
from itertools import chain
import json
import mmap
from multiprocessing.shared_memory import SharedMemory
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, TypedDict

import pyarrow as pa
import pyarrow.parquet as pq

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from pyspark.sql import DataFrame, SparkSession

ROWS = 4096
SLOT_SIZE = 256 * 1024
SLOTS = 16
SHARD_SCHEMA = pa.schema(
    [
        ("partition", pa.int32()),
        ("slot", pa.int32()),
        ("size", pa.int64()),
        ("rows", pa.int64()),
    ]
)


class Shard(TypedDict):
    partition: int
    slot: int
    size: int
    rows: int


def _reserve_slot(reservations: Path) -> int:
    for slot in range(SLOTS):
        try:
            (reservations / str(slot)).touch(exist_ok=False)
        except FileExistsError:
            continue
        return slot
    raise MemoryError("Shared cache has no space for another Spark task attempt")


def _map_slot(name: str | Path, slot: int, *, writable: bool) -> mmap.mmap:
    if not 0 <= slot < SLOTS:
        raise ValueError("Shard slot is outside the shared cache")

    flags = os.O_RDWR if writable else os.O_RDONLY
    if isinstance(name, Path):
        fd = os.open(name, flags)
    else:
        # Attach without a resource tracker. The process that creates the cache owns unlink.
        shm_open = ctypes.CDLL(None, use_errno=True).shm_open
        shm_open.argtypes = [ctypes.c_char_p, ctypes.c_int]
        shm_open.restype = ctypes.c_int
        fd = shm_open(f"/{name}".encode(), flags)
        if fd == -1:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
    try:
        return mmap.mmap(
            fd,
            SLOT_SIZE,
            access=mmap.ACCESS_WRITE if writable else mmap.ACCESS_READ,
            offset=slot * SLOT_SIZE,
        )
    finally:
        os.close(fd)


def _write_batches(
    mapping: mmap.mmap, first: pa.RecordBatch, rest: Iterator[pa.RecordBatch]
) -> tuple[int, int]:
    rows = 0
    with pa.FixedSizeBufferWriter(pa.py_buffer(mapping)) as output:
        with pa.ipc.new_stream(output, first.schema) as writer:
            for batch in chain((first,), rest):
                writer.write_batch(batch)
                rows += batch.num_rows
        return output.tell(), rows


def _cache_partition(
    batches: Iterable[pa.RecordBatch], *, name: str | Path, reservations: str, retry_once: bool
) -> Iterator[pa.RecordBatch]:
    from pyspark import TaskContext

    context = TaskContext.get()
    if context is None:
        raise RuntimeError("The cache writer requires a Spark task")
    rest = (batch for batch in batches if batch.num_rows)
    first = next(rest, None)
    if first is None:
        return

    slot = _reserve_slot(Path(reservations))
    with _map_slot(name, slot, writable=True) as mapping:
        size, rows = _write_batches(mapping, first, rest)
    if retry_once and context.partitionId() == 0 and context.attemptNumber() == 0:
        raise RuntimeError("Injected failure after staging the first partition")
    yield pa.RecordBatch.from_pylist(
        [{"partition": context.partitionId(), "slot": slot, "size": size, "rows": rows}],
        schema=SHARD_SCHEMA,
    )


def _commit_shards(shards: list[Shard], expected_rows: int) -> list[Shard]:
    if len({shard["partition"] for shard in shards}) != len(shards):
        raise ValueError("Multiple committed attempts for a Spark partition")
    if len({shard["slot"] for shard in shards}) != len(shards):
        raise ValueError("Multiple shards reference the same cache slot")
    if any(
        not 0 <= shard["slot"] < SLOTS or not 0 < shard["size"] <= SLOT_SIZE or shard["rows"] <= 0
        for shard in shards
    ):
        raise ValueError("A shard points outside the shared cache")
    if sum(shard["rows"] for shard in shards) != expected_rows:
        raise ValueError("The committed row count differs from the fixture")
    return sorted(shards, key=lambda shard: shard["partition"])


def _read_shard(mapping: mmap.mmap, size: int, expected_rows: int) -> list[int]:
    ids = []
    shared = pa.py_buffer(mapping).slice(0, size)
    with pa.ipc.open_stream(shared) as reader:
        for batch in reader:
            sample_ids = batch.column("sample_id").to_numpy(zero_copy_only=True)
            features = batch.column("feature").to_numpy(zero_copy_only=True)
            for values in (sample_ids, features):
                address = values.__array_interface__["data"][0]
                if not shared.address <= address <= shared.address + size - values.nbytes:
                    raise RuntimeError("Arrow values are outside the shared mapping")
            if not (features == 3 * sample_ids + 7).all():
                raise RuntimeError("Wrong transformed feature values")
            ids.extend(sample_ids.tolist())
    if len(ids) != expected_rows:
        raise RuntimeError("The reader row count differs from its shard descriptor")
    return ids


def _train(name: str | Path, shards: list[Shard]) -> None:
    for epoch in (1, 2):
        ids = []
        for shard in shards:
            with _map_slot(name, shard["slot"], writable=False) as mapping:
                ids.extend(_read_shard(mapping, shard["size"], shard["rows"]))
        if sorted(ids) != list(range(ROWS)):
            raise RuntimeError("Training epoch has missing or duplicate sample IDs")
        print(f"Epoch {epoch}: verified {len(ids)} samples with zero-copy Arrow views", flush=True)


def _local_spark(comet_jar: Path | None) -> SparkSession:
    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    builder = (
        SparkSession.builder.master("local[2,2]")
        .appName("spark-trainer-shared-memory")
        .config("spark.api.mode", "classic")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.files.maxPartitionBytes", "4m")
    )
    if comet_jar is not None:
        builder = (
            builder.config("spark.jars", str(comet_jar.resolve(strict=True)))
            .config("spark.plugins", "org.apache.spark.CometPlugin")
            .config("spark.comet.enabled", "true")
            .config("spark.comet.exec.enabled", "true")
            .config("spark.comet.scan.enabled", "true")
            .config("spark.comet.shuffle.enabled", "false")
            .config("spark.memory.offHeap.enabled", "true")
            .config("spark.memory.offHeap.size", "128m")
        )
    return builder.getOrCreate()


def _publish(
    features: DataFrame,
    name: str | Path,
    reservations: Path,
    *,
    require_comet: bool,
    retry_once: bool,
) -> list[Shard]:
    staged = features.mapInArrow(
        partial(_cache_partition, name=name, reservations=str(reservations), retry_once=retry_once),
        schema="partition int, slot int, size long, rows long",
    )
    if require_comet:
        output = StringIO()
        with redirect_stdout(output):
            staged.explain()
        plan = output.getvalue()
        if "CometProject" not in plan:
            raise RuntimeError(f"Expected a native Comet projection in the write plan:\n{plan}")
        print(f"Comet write-input plan:\n{plan}", flush=True)
    return _commit_shards([row.asDict() for row in staged.collect()], ROWS)


def _write_source(source: Path) -> None:
    source.mkdir()
    for index in range(4):
        begin, end = index * (ROWS // 4), (index + 1) * (ROWS // 4)
        pq.write_table(
            pa.table({"sample_id": list(range(begin, end))}), source / f"{index}.parquet"
        )


def _run(comet_jar: Path | None, *, retry_once: bool) -> None:
    with TemporaryDirectory(prefix="spark-shared-cache-") as directory:
        root = Path(directory)
        source = root / "source"
        _write_source(source)
        reservations = root / "reservations"
        reservations.mkdir()

        cache = SharedMemory(create=True, size=SLOTS * SLOT_SIZE)
        try:
            spark = _local_spark(comet_jar)
            try:
                features = spark.read.parquet(str(source)).selectExpr(
                    "sample_id", "sample_id * 3 + 7 AS feature"
                )
                shards = _publish(
                    features,
                    cache.name,
                    reservations,
                    require_comet=comet_jar is not None,
                    retry_once=retry_once,
                )
                staged_count = len(list(reservations.iterdir()))
                if retry_once and staged_count != len(shards) + 1:
                    raise RuntimeError("Expected one abandoned task attempt")
                print(f"Committed {len(shards)} of {staged_count} staged RAM shards", flush=True)
            finally:
                spark.stop()

            print("Spark stopped. Starting a separate training reader.", flush=True)
            subprocess.run(
                [sys.executable, str(Path(__file__).resolve()), "--reader", cache.name],
                input=json.dumps(shards),
                text=True,
                check=True,
            )
        finally:
            cache.unlink()
            cache.close()


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--comet-jar", type=Path)
    parser.add_argument("--retry-once", action="store_true")
    parser.add_argument("--reader", help="Read committed shards from stdin", default=None)
    args = parser.parse_args()
    if args.reader:
        _train(args.reader, json.load(sys.stdin))
    else:
        _run(args.comet_jar, retry_once=args.retry_once)


if __name__ == "__main__":
    main()
