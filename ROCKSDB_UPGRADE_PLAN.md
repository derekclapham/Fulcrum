# RocksDB Upgrade Plan: v9.2.1 → v11.0.4

**Target:** RocksDB [v11.0.4](https://github.com/facebook/rocksdb/releases/tag/v11.0.4) (released 2026-03-11, latest stable)

Items are ordered by ROI. Phases 1–2 require no library change and should ship first. Phases 3–5 cover the library upgrade itself and the options that depend on it.

---

## Phase 1 — Ribbon filters + memory optimisation (no lib bump)

**Impact:** High. Ribbon filters are ~30% smaller than Bloom at the same false-positive rate, leaving more headroom in the shared 2 GB cache for data blocks. `optimize_filters_for_memory` recovers a further 15–20% of filter memory by accounting for internal fragmentation. Both options are available in the current v9.2.1 static lib.

**Files:** [`src/Storage.cpp`](src/Storage.cpp)

### 1a · Replace `NewBloomFilterPolicy` with `NewRibbonFilterPolicy`

There are two call sites, both inside the same lambda and its fallback branch.

**Change 1** — inside `SetupTwoLevelIndex` lambda (~line 1553):
```cpp
// Before:
topts.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10));

// After:
topts.filter_policy.reset(rocksdb::NewRibbonFilterPolicy(10, /*bloom_before_level=*/1));
```
`bloom_before_level = 1` means Bloom is used for L0 (fast flush path) and Ribbon everywhere deeper (where filter space is persistent). This is the recommended split for level-compaction workloads.

**Change 2** — fallback branch inside `OptimizeForPointLookup` (~line 1591):
```cpp
// Before:
block_based_options.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10));

// After:
block_based_options.filter_policy.reset(rocksdb::NewRibbonFilterPolicy(10, /*bloom_before_level=*/1));
```

Ribbon and Bloom filters are in the same read-compatibility family. Existing SST files with Bloom filters are read normally. New SST files written after this change use Ribbon. Compaction naturally migrates all files over time with no manual intervention required.

### 1b · Enable `optimize_filters_for_memory`

Add to every `BlockBasedTableOptions` construction site. There are three: the shared `tableOptions` block, and the `block_based_options` inside `SetupTwoLevelIndex`, and the one inside `OptimizeForPointLookup`.

After each call to `SetupTwoLevelIndex(topts)` / `SetupTwoLevelIndex(block_based_options)`, add:
```cpp
topts.optimize_filters_for_memory = true;           // shared tableOptions path
block_based_options.optimize_filters_for_memory = true; // OptimizeForPointLookup path
```

Inside `SetupTwoLevelIndex` itself, add at the end of the lambda body:
```cpp
topts.optimize_filters_for_memory = true;
```

This ensures the option is set regardless of which code path constructs the table options.

---

## Phase 2 — `ConcatOperator`: add `PartialMergeMulti` (no lib bump)

**Impact:** High during initial sync. Without partial merge, RocksDB cannot combine pending merge operands during compaction — they accumulate until a full merge is triggered, causing O(n²) copy work for long history keys. Adding `PartialMergeMulti` lets RocksDB collapse operand chains in the compaction pipeline before they grow large.

**Files:** [`src/Storage/ConcatOperator.h`](src/Storage/ConcatOperator.h), [`src/Storage/ConcatOperator.cpp`](src/Storage/ConcatOperator.cpp)

### 2a · Change base class

In `ConcatOperator.h`, change the inheritance from `rocksdb::AssociativeMergeOperator` to `rocksdb::MergeOperator`. The `MergeOperator` base exposes both `FullMergeV2` (the replacement for the `Merge` callback) and `PartialMergeMulti`.

```cpp
// Before:
struct ConcatOperator : rocksdb::AssociativeMergeOperator

// After:
struct ConcatOperator : rocksdb::MergeOperator
```

### 2b · Replace `Merge` declaration with `FullMergeV2` + `PartialMergeMulti`

Remove the existing `Merge` declaration and replace with:

```cpp
bool FullMergeV2(const MergeOperationInput& merge_in,
                 MergeOperationOutput* merge_out) const override;

bool PartialMergeMulti(const rocksdb::Slice& key,
                       const std::deque<rocksdb::Slice>& operand_list,
                       std::string* new_value,
                       rocksdb::Logger* logger) const override;

bool AllowSingleOperand() const override { return true; }
```

`AllowSingleOperand()` returning `true` makes single-operand partial merges eligible too, which matters for the common case of a single new-block append hitting the compaction path.

### 2c · Update `ConcatOperator.cpp`

Remove the old `Merge` implementation and add:

```cpp
bool ConcatOperator::FullMergeV2(const MergeOperationInput& merge_in,
                                  MergeOperationOutput* merge_out) const {
    ++merges;
    size_t total = merge_in.existing_value ? merge_in.existing_value->size() : 0;
    for (const auto& op : merge_in.operand_list) total += op.size();
    merge_out->new_value.clear();
    merge_out->new_value.reserve(total);
    if (merge_in.existing_value)
        merge_out->new_value.append(merge_in.existing_value->data(),
                                    merge_in.existing_value->size());
    for (const auto& op : merge_in.operand_list)
        merge_out->new_value.append(op.data(), op.size());
    return true;
}

bool ConcatOperator::PartialMergeMulti(const rocksdb::Slice& /*key*/,
                                        const std::deque<rocksdb::Slice>& operand_list,
                                        std::string* new_value,
                                        rocksdb::Logger* /*logger*/) const {
    new_value->clear();
    size_t total = 0;
    for (const auto& op : operand_list) total += op.size();
    new_value->reserve(total);
    for (const auto& op : operand_list)
        new_value->append(op.data(), op.size());
    return true;
}
```

**Critical:** `Name()` must remain `"ConcatOperator"` — this string is persisted in SST file metadata and must match across all database opens. Do not change it.

---

## Phase 3 — Build and integrate the v11.0.4 static library

**Context:** This fork is built as a Docker image via the `build-fulcrum` target in `~/Development/btc-node`. That target uses [`contrib/docker/Dockerfile`](contrib/docker/Dockerfile), which does not install `librocksdb-dev` from apt, so Fulcrum always falls back to the pre-built static lib committed at `staticlibs/rocksdb/bin/linux/librocksdb.a`. Replacing that file (and the headers) is all that is needed. macOS, aarch64, and Windows builds are deferred — the existing v9.2.1 `.a` files for those platforms are left in place.

All steps below are run from the root of this repository on macOS. The actual RocksDB compile happens inside a throwaway Docker container targeting Linux x86_64.

---

### 3a · Get the v11.0.4 full commit SHA

```bash
git ls-remote https://github.com/facebook/rocksdb.git refs/tags/v11.0.4
```

The output will look like:
```
<full-40-char-sha>    refs/tags/v11.0.4
```

Copy that SHA — it is used in the next two steps.

---

### 3b · Update the commit hash file

```bash
echo "<full-40-char-sha>" > contrib/build/linux/rocksdb-commit-hash
```

This file is read by [`contrib/build/rocksdb-staticlib.sh`](contrib/build/rocksdb-staticlib.sh) to determine which commit to check out.

---

### 3c · Build `librocksdb.a` and replace headers via Docker

The following single command runs entirely inside a throwaway Ubuntu 22.04 container. It mounts the repo root so the output is written directly into the right places on the host. The container needs network access to clone the RocksDB repo.

```bash
docker run --rm \
  -v "$(pwd):/repo" \
  ubuntu:22.04 \
  bash -c "
    set -e
    apt-get update -q
    apt-get install -y -q build-essential git
    cd /repo
    bash contrib/build/rocksdb-staticlib.sh
  "
```

When this completes, `staticlibs/rocksdb/bin/linux/librocksdb.a` on the host contains the v11.0.4 build.

Now replace the headers in a second container run (the build step cleans up its clone, so we need a fresh checkout):

```bash
docker run --rm \
  -v "$(pwd)/staticlibs/rocksdb/include:/output" \
  ubuntu:22.04 \
  bash -c "
    set -e
    apt-get update -q
    apt-get install -y -q git
    git clone --depth 1 --branch v11.0.4 \
      https://github.com/facebook/rocksdb.git /tmp/rocksdb
    rm -rf /output/*
    cp -r /tmp/rocksdb/include/. /output/
  "
```

Verify the new version header:

```bash
grep "ROCKSDB_MAJOR\|ROCKSDB_MINOR\|ROCKSDB_PATCH" \
  staticlibs/rocksdb/include/rocksdb/version.h
# Expected:
# #define ROCKSDB_MAJOR 11
# #define ROCKSDB_MINOR 0
# #define ROCKSDB_PATCH 4
```

---

### 3d · Update the build comment in Fulcrum.pro

Update the comment block at [Fulcrum.pro:226–228](Fulcrum.pro) to reflect the new version:

```qmake
# Currently this was built from github sources of the v11.0.4 rocksdb release:
#     https://github.com/facebook/rocksdb.git
# Commit tag v11.0.4, commit hash (<date>):
#     <full-sha>
```

Also update the per-platform command comments below it (lines ~236–265) to remove the `v9.2.1` references.

---

### 3e · Build the Fulcrum Docker image and deploy

From `~/Development/btc-node`:

```bash
# Build the image from your local fork
FULCRUM_SRC_DIR=~/Development/Fulcrum make build-fulcrum

# Confirm the image reports v11.0.4
docker run --rm local/btc-fulcrum:latest Fulcrum --version 2>&1 | grep -i rocksdb
# Expected: rocksdb: version 11.0.4-...

# Restart the Fulcrum service to pick up the new image
make fulcrum down
make fulcrum up
```

The `build-fulcrum` target copies your local fork into a temp directory (excluding build artifacts), then runs `contrib/docker/Dockerfile` against it with the Debian 13.1 base. The resulting image is tagged `local/btc-fulcrum:latest`, which is what the compose stack uses by default.

---

## Phase 4 — Fix v11 breaking change: raw `DB::Open` pointers removed

v11.0.4 permanently removes all `DB::Open` overloads that take a `rocksdb::DB**` output parameter. There are three call sites. All fixes follow the same pattern: replace the raw pointer intermediary with direct assignment into a `std::unique_ptr<rocksdb::DB>`.

### 4a · Main multi-CF open ([Storage.cpp:1672–1675](src/Storage.cpp))

`p->db.db` is already a `std::unique_ptr<rocksdb::DB>` (line 1164). The raw pointer intermediary is removed entirely. Note: the `Db` struct has `operator rocksdb::DB*()` (line 1209) so the shorthand `rocksdb::DB * const db = p->db;` at line 1680 continues to compile unchanged.

```cpp
// Before:
rocksdb::DB *db = nullptr;
s = rocksdb::DB::Open(opts, path.toStdString(), colFamDescs, &p->db.columnFamilies, &db);
p->db.db.reset(db);
if (!s.ok() || !db)
    throw DatabaseError(...);

// After:
s = rocksdb::DB::Open(opts, path.toStdString(), colFamDescs, &p->db.columnFamilies, &p->db.db);
if (!s.ok() || !p->db.db)
    throw DatabaseError(...);
```

### 4b · Legacy 1.x upgrade open ([Storage.cpp:1924–1928](src/Storage.cpp))

```cpp
// Before:
rocksdb::DB *dbin_raw{};
if (auto st = rocksdb::DB::Open(dbopts, fname.toStdString(), &dbin_raw); !st.ok()) {
    throw DatabaseError("rocksdb::DB::Open returned error for " + name + ": " + StatusString(st));
}
std::unique_ptr<rocksdb::DB> dbin(dbin_raw);

// After:
std::unique_ptr<rocksdb::DB> dbin;
if (auto st = rocksdb::DB::Open(dbopts, fname.toStdString(), &dbin); !st.ok()) {
    throw DatabaseError("rocksdb::DB::Open returned error for " + name + ": " + StatusString(st));
}
```

### 4c · DBRecordArray test helper ([Storage/DBRecordArray.cpp:512–518](src/Storage/DBRecordArray.cpp))

The test `db` variable uses a custom deleter (`DbDeleter`, line 490) that calls `db->Close()` before `delete`. A standard `unique_ptr<DB>` from the new API uses the default deleter. Bridge this with `release()`:

```cpp
// Before:
rocksdb::DB *dbptr{};
auto st = rocksdb::DB::Open(opts, tmpDir.path().toStdString(), &dbptr);
TEST_CHECK_MESSAGE(st.ok(), st.ToString());
db.reset(dbptr);

// After:
std::unique_ptr<rocksdb::DB> tmpDb;
auto st = rocksdb::DB::Open(opts, tmpDir.path().toStdString(), &tmpDb);
TEST_CHECK_MESSAGE(st.ok(), st.ToString());
db.reset(tmpDb.release()); // transfer to the custom-deleter unique_ptr
```

`db.reset(raw_ptr)` is valid on a `unique_ptr` with custom deleter — the stored deleter is not replaced, only the managed pointer.

---

## Phase 5 — Enable v11 performance options

With the v11.0.4 library in place, enable the options that either require v11 or became production-ready in v10/v11.

**File for all changes in this phase:** [`src/Storage.cpp`](src/Storage.cpp)

### 5a · HyperClockCache (replaces LRU cache)

HyperClockCache became production-ready and the default in v10.7.0. It offers O(1) amortised cache operations vs LRU's lock-contended O(log n), benefiting the many concurrent RPC clients hitting the shared point-lookup CFs (utxoset, history, tx lookups).

Add the include (already guarded by `__has_include` for `advanced_cache.h` — this is already included):
```cpp
// already present: #include <rocksdb/advanced_cache.h>
// already present: #include <rocksdb/cache.h>
```

In the shared block cache setup (~line 1546), replace `NewLRUCache` with `HyperClockCacheOptions`:

```cpp
// Before:
tableOptions.block_cache = rocksdb::NewLRUCache(
    options->db.maxMem, -1, false /* strict capacity limit=off ... */);

// After:
{
    rocksdb::HyperClockCacheOptions hcOpts(
        options->db.maxMem,
        0 /* estimated_entry_charge=0 means auto-sizing, production-ready since v10.7 */);
    hcOpts.strict_capacity_limit = false; // preserve existing behaviour
    tableOptions.block_cache = hcOpts.MakeSharedCache();
}
```

The existing `p->db.blockCache = tableOptions.block_cache;` line that saves the weak_ptr is unchanged.

### 5b · `format_version = 7`

format_version 7 has been supported since v10.4.0 and becomes the default in v10.11+. It is required for custom compression managers and adds stronger integrity guarantees. Explicitly set it on every `BlockBasedTableOptions` construction.

Add to `SetupTwoLevelIndex` lambda body (after the existing options):
```cpp
topts.format_version = 7;
```

Add to the `block_based_options` inside `OptimizeForPointLookup` (after `SetupTwoLevelIndex` call or in the `else` branch):
```cpp
block_based_options.format_version = 7;
```

Add to the shared `tableOptions` block:
```cpp
tableOptions.format_version = 7;
```

**Migration note:** `format_version` is a per-SST-file property, not a per-DB flag. Existing SST files remain readable at their original format version. Only newly flushed/compacted files are written in v7. All existing data is fully readable throughout the transition. If you want to force all files to v7 immediately (e.g. for a clean upgrade cut), run `--compact-dbs` once after the first startup with the new binary — this triggers a full manual compaction that rewrites every SST file. This step is optional; organic compaction will migrate all files within a few sync cycles.

**One-way door:** Once any SST file is written in format v7, a rollback to a RocksDB version older than v10.4.0 (e.g. back to v9.2.1) cannot read those files. Ensure you have a backup before enabling this in production.

### 5c · `memtable_batch_lookup_optimization`

Available in v11.1.0. Reduces per-key cost in MultiGet on skip-list memtables from O(log N) to O(log d) where d is the distance between consecutive keys. Affects the three MultiGet call sites in the codebase: `truncateForUndo`, `headersFromHeight` (in DBRecordArray), and `loadLargestTxNumSeen`. Approximately 7% improvement on those paths.

Add to `opts` after `OptimizeLevelStyleCompaction()`:
```cpp
opts.memtable_batch_lookup_optimization = true;
```

This is inherited by all per-CF options copies (`shistOpts = opts`, etc.) so no per-CF change is needed.

### 5d · `separate_key_value_in_data_block`

Stores keys and values in separate sections of each data block, improving CPU cache hit rates during seeks where keys are scanned but values are not immediately needed. Best suited to CFs with large values relative to keys.

Enable on the `OptimizeForPointLookup` path, which covers `utxoset`, `shunspent`, `shist`, and `txhash2txnum`:

```cpp
// Add inside OptimizeForPointLookup lambda after SetupTwoLevelIndex:
block_based_options.separate_key_value_in_data_block = true;
```

Also enable for the shared `tableOptions` (covers the remaining CFs):
```cpp
tableOptions.separate_key_value_in_data_block = true;
```

### 5e · `prepopulate_block_cache` for flush and compaction

Added in v11.1.0. After a compaction event, the newly produced SST's data blocks are pre-populated into the block cache, eliminating the cold-cache read spike that currently follows each compaction during initial sync.

Add to the shared `tableOptions` block:
```cpp
tableOptions.prepopulate_block_cache =
    rocksdb::BlockBasedTableOptions::PrepopulateBlockCache::kFlushOnly;
```

`kFlushOnly` limits pre-population to flush-produced SSTs (which are always read immediately after flush). Using `kFlushAndCompaction` is also valid but adds more cache churn for compaction-produced files that may not be read soon.

---

## Phase 6 — Testing checklist

Perform these steps in order after each phase lands.

### After Phase 1–2 (filter + merge operator changes)
- [ ] Full compile, all platforms
- [ ] Open an existing v9.2.1 database — confirm it reads correctly (no filter/merge operator incompatibility errors)
- [ ] Run the `DBRecordArray` test suite (`TEST_CASE` blocks in [`src/Storage/DBRecordArray.cpp`](src/Storage/DBRecordArray.cpp))
- [ ] Start a full initial sync from genesis against bitcoind and confirm sync throughput is equal or better
- [ ] Confirm `merges` counter on `ConcatOperator` increments as expected (logging it during sync is sufficient)

### After Phase 3 (library swap)
- [ ] Verify `staticlibs/rocksdb/include/rocksdb/version.h` shows `ROCKSDB_MAJOR 11`, `ROCKSDB_MINOR 0`, `ROCKSDB_PATCH 4`
- [ ] `FULCRUM_SRC_DIR=~/Development/Fulcrum make build-fulcrum` completes without errors in `~/Development/btc-node`
- [ ] `docker run --rm local/btc-fulcrum:latest Fulcrum --version` reports `rocksdb: version 11.0.4-...` in its output
- [ ] `make fulcrum down && make fulcrum up` in `~/Development/btc-node` starts cleanly — check `make logs fulcrum` for any RocksDB open errors
- [ ] Confirm the DB opens against the existing data directory with no format errors (existing v9.2.1 SSTs are readable by v11)
- [ ] Run a basic UTXO query, history query, and header fetch against the running stack to confirm read paths work

### After Phase 4 (API fixes)
- [ ] Confirm no compilation warnings about deprecated `DB::Open` overloads
- [ ] Run the `DBRecordArray` test cases
- [ ] Smoke test the legacy 1.x upgrade path if a v1 database fixture is available

### After Phase 5 (new options)
- [ ] Confirm clean open of an existing database with `format_version = 7` set — existing v6 SSTs must still be readable
- [ ] Run `--compact-dbs` on a test instance and confirm completion without errors; check that newly compacted SSTs show format v7 via `sst_dump --command=raw`
- [ ] Benchmark sync throughput: compare blocks/sec and wall-clock sync time against a baseline v9.2.1 build on identical hardware
- [ ] Monitor block cache hit rate via the `rocksdb.block.cache.hit` and `rocksdb.block.cache.miss` statistics properties — confirm hit rate is equal or improved after HyperClockCache switch
- [ ] Confirm UTXO set consistency via `--check-db` (or equivalent integrity check) after a full sync

---

## Summary table

| Phase | Change | Files | Effort | Version needed |
|-------|--------|-------|--------|----------------|
| 1a | Ribbon filters (`NewRibbonFilterPolicy`) | `Storage.cpp` | Trivial | v9.2.1 (now) |
| 1b | `optimize_filters_for_memory = true` | `Storage.cpp` | Trivial | v9.2.1 (now) |
| 2 | `PartialMergeMulti` in `ConcatOperator` | `ConcatOperator.h/cpp` | Small | v9.2.1 (now) |
| 3 | Build + integrate v11.0.4 static lib (Linux x86_64 only; macOS/aarch64/Windows deferred) | `staticlibs/`, `Fulcrum.pro` | Medium | — |
| 4 | Fix 3× raw `DB::Open` pointer API | `Storage.cpp`, `DBRecordArray.cpp` | Small | Required for v11 |
| 5a | HyperClockCache | `Storage.cpp` | Small | v10.7+ |
| 5b | `format_version = 7` | `Storage.cpp` | Trivial | v10.4+ |
| 5c | `memtable_batch_lookup_optimization` | `Storage.cpp` | Trivial | v11.1+ |
| 5d | `separate_key_value_in_data_block` | `Storage.cpp` | Trivial | v10.x |
| 5e | `prepopulate_block_cache` on flush | `Storage.cpp` | Trivial | v11.1+ |
