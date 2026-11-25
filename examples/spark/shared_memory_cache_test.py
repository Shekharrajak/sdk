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

import mmap
from pathlib import Path

from examples.spark import shared_memory_cache as cache
import pyarrow as pa
import pytest


def test_arrow_views_reuse_shared_mapping() -> None:
    first = pa.record_batch({"sample_id": [0, 1], "feature": [7, 10]})
    second = pa.record_batch({"sample_id": [2, 3], "feature": [13, 16]})

    with mmap.mmap(-1, cache.SLOT_SIZE) as mapping:
        size, rows = cache._write_batches(mapping, first, iter([second]))

        assert rows == 4
        assert cache._read_shard(mapping, size, rows) == [0, 1, 2, 3]
        assert cache._read_shard(mapping, size, rows) == [0, 1, 2, 3]


def test_shard_commit_rejects_two_attempts_for_one_partition() -> None:
    first: cache.Shard = {"partition": 0, "slot": 0, "size": 100, "rows": 2}
    second: cache.Shard = {"partition": 0, "slot": 1, "size": 100, "rows": 2}

    with pytest.raises(ValueError, match="Multiple committed attempts"):
        cache._commit_shards([first, second], expected_rows=4)


def test_read_only_file_mapping_reuses_written_arrow_slot(tmp_path: Path) -> None:
    cache_file = tmp_path / "shards.arrow"
    with cache_file.open("wb") as backing:
        backing.truncate(2 * cache.SLOT_SIZE)
    batch = pa.record_batch({"sample_id": [2, 3], "feature": [13, 16]})

    with cache._map_slot(cache_file, 1, writable=True) as writer:
        size, rows = cache._write_batches(writer, batch, iter(()))

    with cache._map_slot(cache_file, 1, writable=False) as reader:
        assert cache._read_shard(reader, size, rows) == [2, 3]


def test_slot_reservations_are_bounded(tmp_path: Path) -> None:
    assert [cache._reserve_slot(tmp_path) for _ in range(cache.SLOTS)] == list(range(cache.SLOTS))

    with pytest.raises(MemoryError, match="no space"):
        cache._reserve_slot(tmp_path)
