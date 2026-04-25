//
// Fulcrum - A fast & nimble SPV Server for Bitcoin Cash
// Copyright (C) 2019-2026 Calin A. Culianu <calin.culianu@gmail.com>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program (see LICENSE.txt).  If not, see
// <https://www.gnu.org/licenses/>.
//
#pragma once

#include "BitcoinD.h"
#include "BTC.h"
#include "BlockProc.h"
#include "Mixins.h"
#include "Options.h"
#include "Storage.h"
#include "SrvMgr.h"

#include <atomic>
#include <condition_variable>
#include <concepts> // for std::derived_from
#include <deque>
#include <functional> // for std::hash
#include <map>
#include <iterator> // for std::size
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <tuple>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>
#include <utility> // for std::pair
#include <vector>

class CtlTask;
class FastHistoryIndexBuilder;
class SSLCertMonitor;
class ZmqSubNotifier;

class Controller : public Mgr, public ThreadObjectMixin, public TimersByNameMixin, public ProcessAgainMixin
{
    Q_OBJECT
public:
    explicit Controller(const std::shared_ptr<const Options> & options, const SSLCertMonitor *certMon /* nullable */);
    ~Controller() override;

    void startup() override; ///< may throw
    void cleanup() override;

    const int polltimeMS; ///< the amount of time for polling bitcoind for new headers -- comes from options->pollTimeSecs

    inline bool isStopping() const { return stopFlag; }

    /// Returns a positive nonzero value if the calling download task should throttle because the backlog is too large.
    /// In that case the caller should try again in the returned value ms.
    /// If the return value is 0, the caller may proceed immediately to continue downloading headers.
    /// This function is not intended to be used by code outside this subsystem -- it is intended to be called by the
    /// internal DownloadBlocksTask only.
    unsigned downloadTaskRecommendedThrottleTimeMsec(unsigned forBlockHeight) const;

    QVariantMap statsDebug(const QMap<QString, QString> & params) const;

    struct PhaseARecoveryCheckpointSummary {
        std::optional<unsigned> checkpoint;
        std::optional<unsigned> firstGapHeight;
        std::optional<unsigned> maxRecoveredHeight;
        size_t inputHeights = 0;
        size_t uniqueHeights = 0;
        size_t duplicateHeights = 0;
    };
    /// Deterministic helper used by Phase A recovery and tests. Computes the highest contiguous checkpoint at/above
    /// baseFloor from the provided recovered block heights, while also reporting gap/duplicate metadata.
    static PhaseARecoveryCheckpointSummary computePhaseARecoveryCheckpoint(std::vector<unsigned> heights,
                                                                           unsigned baseFloor);

#ifdef ENABLE_TESTS
    struct PhaseAFrameRecoverResult {
        bool ok = true;
        bool truncated = false;
        quint64 validBytes = 0;
        quint64 validFrames = 0;
        std::vector<unsigned> recoveredHeights;
    };
    /// Test-only helper that builds a minimal valid Phase A frame for a given block height.
    static QByteArray buildPhaseATestFrame(unsigned height);
    /// Test-only helper that runs the same frame recovery/truncation logic used at startup.
    static PhaseAFrameRecoverResult recoverPhaseAFrameFileForTest(const QString &path);
#endif

    /// Helper for log printing mempool status. Called this instance (from a timer), also called from the SynchMempoolTask
    /// for debug printing when it receives new mempool tx's.
    static void printMempoolStatusToLog(size_t newSize, size_t numAddresses, double msec, bool useDebugLogger, bool force = false);

    /// Thread-safe, lock-free, returns true for BTC and LTC
    bool isSegWitCoin() const {
        auto const c = coinType.load(std::memory_order_relaxed);
        return c == BTC::Coin::BTC || c == BTC::Coin::LTC;
    }

    /// Thread-safe, lock-free, returns true for LTC
    bool isMimbleWimbleCoin() const { return coinType.load(std::memory_order_relaxed) == BTC::Coin::LTC; }

    /// Thread-safe, lock-free, returns true for BCH. Note: also returns true for "Unknown" coins since we "prefer" BCH
    /// if we happen to have a regression where the coin info is not propagated from BitcoinDMgr. This is to ensure
    /// that on BCH, CashTokens always deserialize correctly.
    bool isBCHCoin() const {
        const auto type = coinType.load(std::memory_order_relaxed);
        return type == BTC::Coin::BCH || type == BTC::Coin::Unknown;
    }

    /// Type used internally by the putRpaIndex signal
    struct RpaOnlyModeData {
        BlockHeight height{};
        BlockHash hash;
        QByteArray serializedPrefixTable;
        size_t nTx{}, nTxsIndexed{}, nIns{}, nInsIndexed{}, nOuts{}, rawBlockSizeBytes{};
    };
    using RpaOnlyModeDataPtr = std::shared_ptr<RpaOnlyModeData>;
    /// Type used internally by the putPhaseABlock signal (progressive Phase A fast capture path).
    struct PhaseABlockData {
        BlockHeight height{};
        BlockHash hash;
        QByteArray rawBlock;
        size_t rawBlockSizeBytes{};
    };
    using PhaseABlockDataPtr = std::shared_ptr<PhaseABlockData>;

signals:
    /// Emitted in Storage::startup(), after successful DB open
    void dbSuccessfullyOpened();

    /// Emitted whenever bitcoind is detected to be up-to-date, and everything (except mempool) is synched up.
    /// note this is not emitted during regular polling, but only after `synchronizing` was emitted previously.
    void upToDate();
    /// Emitted whenever we begin dl'ing blocks from bitcoind. After this completes successfully, upToDate will be
    /// emitted exactly once.
    /// This signal may be emitted multiple times if there were errors and we are periodically retrying.
    void synchronizing();
    /// Emitted whenever we failed to synchronize to bitcoind.
    void synchFailure();
    /// Emitted wheneever upToDate() is emitted. This is identical except the header info is also sent. This is used by
    /// blockchain.headers.subscribe system. See Servers.cpp.
    void newHeader(unsigned height, const QByteArray & header);

    /// "Private" signal, not intended to be used by outside code. Used internally to send blocks that are ready from
    /// any thread to to this object for processing in Controller's thread. Connected to the on_putBlock slot.
    /// This is typially called from the DownloadBlocksTask. (Note: we did it this way, using a signal/slot, rather
    /// than a more succinct and anonymous Util::AsyncOnObject() call, because on Linux, the timer events arrive
    /// *after* signal/slots do.. and they arrive out-of-order with respect to them -- and we want to make sure to
    /// get all the blocks *before* the DownloadBlocksTasks are removed after they finish).
    void putBlock(CtlTask *sender, PreProcessedBlockPtr);

    /// "Private" signal, not intended to be used by outside code. Used internally to send serialized processed prefix
    /// table data that is ready from any thread to to this object for processing in Controller's thread.
    void putRpaIndex(CtlTask *sender, Controller::RpaOnlyModeDataPtr);
    /// "Private" signal, not intended to be used by outside code. Used internally in progressive mode to hand off
    /// fetched raw blocks to the bounded Phase A worker pipeline.
    void putPhaseABlock(CtlTask *sender, Controller::PhaseABlockDataPtr);

    /// Emitted only iff the user specified --dump-sh on the CLI. This is emitted once the script hash dump has completed.
    void dumpScriptHashesComplete();

    /// "Private" signal, not intended to be used by outside code.  Used internally to mark a txHash as to be "ignored"
    /// and not downloaded from the mempool.  The private SynchMempoolTask emits this to add hashes to our mempoolIgnoreTxns
    /// set in a thread-safe manner
    void ignoreMempoolTxn(const QByteArray & txhash);

    /// Emitted whenever we begin downloading blocks, and whenever we end the last DownloadBlocksTask (for whatever reason)
    void downloadingBlocks(bool b);

    /// Emitted after a successful mempool synch. This is emitted more often than upToDate() (which is only emitted
    /// when new blocks arrive); this is emitted every time we successfully poll the mempool for new txns.
    void synchedMempool();

public:
    /// Concise phase/progress blob for the `/progress` HTTP endpoint. Thread-safe (dispatches
    /// onto Controller's thread via Util::LambdaOnObject). Returns a focused JSON-serialisable
    /// map: mode, phase, phase_markers, current_height, daemon_height, pct (0-100 or null).
    /// Unlike `statsSafe()` which returns the full internal state dump, this is a stable
    /// operator-facing surface intended for monitoring. Always available — the /progress
    /// HTTP endpoint starts with the stats server, independent of the RPC server gate
    /// (which now only binds at PHASE_C_READY).
    QVariantMap progressStatusSafe(int timeout_ms = 5000) const;

protected:
    Stats stats() const override; // from StatsMixin
    Stats debug(const StatsParams &) const override; // from StatsMixin

    /// Thread-local implementation of progressStatusSafe. Must be called on Controller's thread.
    QVariantMap progressStatus() const;

protected slots:
    void process(bool beSilentIfUpToDate); ///< generic callback to advance state
    void process() override { process(false); } ///< from ProcessAgainMixin

    /// Slot for putBlock signal. Runs in this thread, adds the block to the queue and kicks off block processing (if
    /// the supplied block was the next one by height).
    void on_putBlock(CtlTask *, PreProcessedBlockPtr);

    /// Slot for the BitcoinDMgr::bitcoinCoreDetection. This is compared to this->coinType and if there is a
    /// mismatch there, we may end up aborting the app and logging an error in this slot.
    void on_coinDetected(BTC::Coin); //< NB: Connected via DirectConnection and may run in the BitcoinDMgr thread!

    /// Slot for putRpaIndex signal. Runs in this thread, adds the supplied data to the RPA index.
    void on_putRpaIndex(CtlTask *, Controller::RpaOnlyModeDataPtr);
    /// Slot for putPhaseABlock signal. Runs in this thread and queues the fetched raw block into the bounded
    /// progressive Phase A decode/pack/flush pipeline.
    void on_putPhaseABlock(CtlTask *, Controller::PhaseABlockDataPtr);

private:
    friend class CtlTask;
    /// \brief newTask - Create a specific task using this template factory function. The task will be auto-started the
    ///        next time this thread enters the event loop, via a QTimer::singleShot(0,...).
    ///
    /// \param connectErroredSignal If true, auto-connect signal CtlTask::errored() to this->genericTaskErrored()
    /// \param args The rest of the args get passed to the c'tor of the concrete class specified (in the template arg).
    /// \return Returns the newly constructed CtrlTask* subclass. Note the task will start as soon as control returns
    ///         to this thread's event loop, and the task is already emplaced into the `tasks` map when this function
    ///         returns.
    template <std::derived_from<CtlTask> CtlTaskT, typename ...Args>
    CtlTaskT *newTask(bool connectErroredSignal, Args && ...args);
    /// remove and stop a task (called after task finished() signal fires)
    void rmTask(CtlTask *);
    /// returns true iff t is not in the tasks list
    bool isTaskDeleted(CtlTask *t) const;

    /// The default 'errored' handler used if a task was created with connectErroredSignal=true in newTask above.
    void genericTaskErrored();
    static constexpr auto pollTimerName = "pollForBlockchainChanges";

    const std::shared_ptr<const Options> options;
    const SSLCertMonitor * const sslCertMonitor;
    std::shared_ptr<Storage> storage; ///< shared with srvmgr, but we control its lifecycle
    std::shared_ptr<BitcoinDMgr> bitcoindmgr; ///< shared with srvmgr, but we control its lifecycle
    std::unique_ptr<SrvMgr> srvmgr; ///< NB: this may be nullptr if we haven't yet synched up and started listening.  Additionally, this should be destructed before storage or bitcoindmgr.
    /// Live only while the snapshot fast-sync PhaseC-HistoryIndexBuild orchestrator is running. Populated by
    /// runPhaseCFastPipeline, cleared by onFastC3Finished. Null at all other times.
    std::unique_ptr<FastHistoryIndexBuilder> fastC3Builder;

    /// True from the moment runPhaseCFastPipeline's dispatcher is entered until a terminal
    /// outcome is reached (fast-sync completed, permanently fell back, or fatal-exited). This
    /// covers the async orchestration window that fastC3Builder-alone misses: the ~0.1-45 min
    /// gap between "we've decided to attempt fast-sync" and "the builder is actually writing".
    /// The state machine's GetBlocks dispatcher checks this so it doesn't race with fast-sync
    /// orchestration and pollute the canonical DRAs via traditional addBlock(). See the
    /// interlock comment in Controller::process() around State::GetBlocks for background.
    bool fastSyncPipelineActive = false;

    /// Fast-sync per-run state. Populated when a fast-sync attempt starts, cleared when it
    /// finishes (success or failure). All fields are meaningful only while fastC3Builder is
    /// non-null or immediately after completion.
    struct FastSyncState {
        QString trigger;          ///< trigger string from the original runPhaseCFastPipeline caller
        QString snapshotPath;     ///< cached from options at launch time
        quint32 snapshotHeight{}; ///< resolved snapshot base-block height
        QByteArray snapshotBaseBlockHash; ///< 32 bytes, internal byte order — from snapshot header
        /// Stable per-run UUID minted at Phase C entry (no braces, lower-case
        /// hex). Pairs the Phase C progress manifest with the meta-CF sidecar
        /// so resume can detect "this manifest is from a prior run that got
        /// wiped" via run-id mismatch. Empty on smoke / synthetic test paths
        /// that don't go through `runPhaseCFastPipeline`.
        QString runId;
    };
    FastSyncState fastSyncState;

    struct StateMachine;
    std::unique_ptr<StateMachine> sm;
    mutable std::shared_mutex smLock;

    std::unordered_map<CtlTask *, std::unique_ptr<CtlTask>, Util::PtrHasher> tasks;
    int nDLBlocksTasks = 0;

    CtlTask * add_DLBlocksTask(unsigned from, unsigned to, size_t nTasks, bool isRpaOnlyMode);
    void process_DownloadingBlocks();
    bool process_VerifyAndAddBlock(PreProcessedBlockPtr); ///< helper called from within DownloadingBlocks state -- makes sure block is sane and adds it to db
    void process_PrintProgress(const QString &verb, unsigned height, size_t nTx, size_t nIns, size_t nOuts, size_t nSH,
                               size_t rawBlockSizeBytes, bool showRateBytes, std::optional<double> pctOverride = std::nullopt,
                               std::optional<quint32> blockTimeUnix = std::nullopt);
    void process_DoUndoAndRetry(); ///< internal -- calls storage->undoLatestBlock() and schedules a task death and retry.
    template <typename T>
    void on_putCommon(CtlTask *, const T &, int expectedState, const QString &expectedStateName); ///< internal. Called by on_putBlock and on_PutRpaIndex.

    size_t nBlocksDownloadedSoFar() const; ///< not 100% accurate. call this only from this thread
    std::tuple<size_t, size_t, size_t> nTxInOutSoFar() const; ///< not 100% accurate. call this only from this thread

    std::atomic_bool stopFlag = false;
    bool lostConn = true;
    /// Master subscription notification flag. Initially we don't do notifications. However, after we start the srvmgr,
    /// this gets set to true permanently, and future blocks/undoes/mempool changes notify the app-wide SubsMgr, which
    /// notifies subscribed clients (if any).
    std::atomic_bool masterNotifySubsFlag = false;

    /// Comes from DB. If DB had no entry (newly initialized DB), then we update this variable whe we first connect
    /// to the BitcoinD.  We look for "/Satoshi..." in the useragen to set BTC, otherwise everything else is BCH.
    std::atomic<BTC::Coin> coinType = BTC::Coin::Unknown;

    /// takes locks, prints to Log() every 30 seconds if there were changes
    void printMempoolStatusToLog() const;

    /// If --dump-sh was specified on CLI, this will execute at startup() time right after storage has been loaded. May throw.
    void dumpScriptHashes(const QString &fileName);

    /// Fast-sync crash-recovery helpers. If a prior fast-sync attempt crashed between
    /// `launchFastC3Builder` (which stamps FAST_SYNC_IN_PROGRESS) and `commitFastSyncReady`
    /// (which clears it), the marker is still set on boot. We auto-wipe partial state and retry
    /// once; a second crash with the same marker is a hard-fail. The retry counter lives in a
    /// small sidecar file outside the wipe radius.
    QString fastSyncRetrySidecarPath() const;
    int readFastSyncRetryCount() const;
    bool writeFastSyncRetryCount(int count);
    void clearFastSyncRetryCount();
    /// Close storage, wipe the DB subdir + Phase A segments + phase manifests + partial dump
    /// files, and re-open storage on a clean datadir. Does NOT touch the retry sidecar (callers
    /// persist and increment that themselves). Returns false if any unlink fails.
    bool performFastSyncCrashWipe();

    /// Progressive-mode artifact cleanup (see `keep_phase_build_artifacts` /
    /// `keep_fastsync_snapshot` config options):
    ///   - `cleanupAfterPhaseBReady`: deletes `phase_b_runs/`, `phase_b_merged/`, and their
    ///     manifests. Called once right after PHASE_B_READY flips true.
    ///   - `cleanupAfterPhaseCReady`: deletes `phase_a_segments/` and the `utxo.dat` fast-sync
    ///     snapshot under `fastsync_dump_dir`. Called once right after PHASE_C_READY flips true
    ///     (both the fast-sync commit path and the strict-fallback path).
    /// Both are no-ops if the corresponding `keep_*` option is true, or if the paths are
    /// already absent (e.g., pre-existing deletion, or never created).
    void cleanupAfterPhaseBReady();
    void cleanupAfterPhaseCReady();

    /// Progressive Phase A manifest/checkpoint helpers. The manifest lives in datadir/phase_manifest.json
    QString phaseAManifestPath() const;
    void loadPhaseAManifestFromDisk();
    void persistPhaseAManifest(const QString &state, std::optional<unsigned> checkpointHeight, bool phaseAReady,
                               bool forceWrite = false);
    QVariantMap phaseAManifestSnapshot() const;
    std::optional<unsigned> phaseAManifestCheckpointHeight() const;
    std::optional<unsigned> recoverPhaseACheckpointFromSegments();

    /// `phase_a_derived.bin` artefact (see `PhaseADerived.h`). Written once per Phase A
    /// run at the first `PHASE_A_READY` transition; preserves the prefix-sum + per-
    /// height hash tables so that (a) `[C-HistoryIndexBuild]` can skip the `.paseg`
    /// scan at startup, and (b) `.paseg` segments become safe to delete at
    /// `PHASE_B_READY` rather than `PHASE_C_READY`. Missing-but-PHASE_A_READY means
    /// an old-format datadir; `[C-HistoryIndexBuild]` will fall back to the segment
    /// scan. Removed by `performFastSyncCrashWipe` and by `cleanupAfterPhaseCReady`.
    QString phaseADerivedPath() const;
    /// `phase_c_progress_manifest.json` path under datadir. Written by
    /// `[C-HistoryIndexBuild]` checkpoint cadence; consumed by the resume
    /// path at boot. See `enhancements/04-phase-c-resumability-design.md`.
    QString phaseCProgressManifestPath() const;

    /// Resume-time inputs gathered synchronously at boot from
    /// `phase_c_progress_manifest.json` + meta-CF sidecar. Empty/absent on
    /// fresh boots and on boots where `fastsync_force_crash_wipe = true` or
    /// any validation step failed (the latter falls through to the existing
    /// crash-wipe path).
    struct FastSyncResumeContext {
        QString runId;
        quint32 snapshotBaseHeight = 0;
        QByteArray snapshotBaseHashHex;
        quint32 lastCompletedHeight = 0;
        QByteArray lastCompletedBlockHashHex;
        quint64 cumulativeTxsWritten = 0;
        quint64 lastTxNumAssigned = 0;
        QString existingSnapshotPath; ///< Absolute path to the leftover utxo.dat from the prior run.
    };
    std::optional<FastSyncResumeContext> fastSyncResumeContext;
    /// Synchronously evaluate whether resume from the on-disk checkpoint is
    /// viable. Sets `fastSyncResumeContext` on success. Returns:
    ///   * `true`  if a populated context was produced — caller must SKIP
    ///     the existing crash-wipe.
    ///   * `false` if no resume is possible — caller proceeds with the
    ///     existing crash-wipe (or a normal fresh boot if FAST_SYNC_IN_
    ///     PROGRESS isn't set).
    /// Throws `InternalError` on `Unknown` sidecar (downgrade safety): the
    /// caller is expected to let the exception propagate to operator-facing
    /// startup failure, NOT to fall through to a wipe.
    bool tryLoadFastSyncResumeContext();
    /// If `phase_a_derived.bin` doesn't already exist, scan `.paseg` segments to
    /// rebuild the prefix-sum + hash tables and write the artefact atomically.
    /// Idempotent — does nothing if the file already exists. Logs a warning on
    /// failure but does not fail the caller; an absent derived artefact just means
    /// later phases fall back to the slower segment-scan path.
    void writePhaseADerivedIfAbsent(unsigned endHeight);
    QString phaseBManifestPath() const;
    std::optional<unsigned> phaseBManifestCheckpointHeight() const;
    QString phaseCManifestPath() const;
    std::optional<unsigned> phaseCManifestCheckpointHeight() const;
    void persistPhaseBManifest(const QString &state, std::optional<unsigned> checkpointHeight,
                               bool phaseBReady, std::optional<quint64> framesProcessed = std::nullopt,
                               std::optional<quint64> txHashesSeen = std::nullopt,
                               std::optional<quint64> runRecords = std::nullopt,
                               std::optional<quint64> runFiles = std::nullopt,
                               std::optional<quint64> mergedRecords = std::nullopt,
                               std::optional<quint64> mergedFiles = std::nullopt,
                               std::optional<quint64> ingestedRecords = std::nullopt,
                               std::optional<quint64> ingestedFiles = std::nullopt,
                               std::optional<quint64> phaseASegmentFiles = std::nullopt,
                               std::optional<quint64> phaseASegmentBytes = std::nullopt,
                               std::optional<qint64> phaseASegmentMaxMtimeUtc = std::nullopt,
                               bool forceWrite = false);
    void persistPhaseCManifest(const QString &state, std::optional<unsigned> checkpointHeight,
                               bool phaseCReady, bool forceWrite = false);
    QVariantMap phaseCManifestSnapshot() const;
    void updatePhaseCProgressForStrictReplay(unsigned height, bool forceCommit = false, QStringView reason = {});
    void notePhaseCReorgEvent(unsigned priorTip, unsigned newTip);
    void collectPhaseCInvariantSamples(const PreProcessedBlockPtr &ppb);
    bool validatePhaseCReadiness(unsigned checkpointHeight, QString *failureReasonOut = nullptr);
    std::optional<unsigned> recoverPhaseBCheckpointFromSegments(quint64 *framesProcessedOut = nullptr,
                                                                quint64 *txHashesSeenOut = nullptr);
    QString phaseBRunDirPath() const;
    QString phaseBMergedDirPath() const;
    bool runPhaseBRunGeneration(std::optional<unsigned> *checkpointOut = nullptr,
                                quint64 *runRecordsOut = nullptr, quint64 *runFilesOut = nullptr);
    bool runPhaseBShardMerge(std::optional<unsigned> *checkpointOut = nullptr,
                             quint64 *mergedRecordsOut = nullptr, quint64 *mergedFilesOut = nullptr);
    bool runPhaseBBulkIngest(std::optional<unsigned> *checkpointOut = nullptr,
                             quint64 *ingestedRecordsOut = nullptr, quint64 *ingestedFilesOut = nullptr);
    bool runPhaseBProgressivePipeline(const QString &trigger, bool prepareResources);
    bool runPhaseCProgressivePipeline(const QString &trigger);
    /// Snapshot-based fast-sync orchestrator (see enhancements/01-snapshot-fast-sync-spec.md).
    ///
    /// Target end state: bulk-load the UTXO set from a caller-configured FSSS snapshot, then run
    /// the history-index and shist builders to produce the same final database state that
    /// traditional Phase C replay would produce.
    ///
    /// Behaviour: validates snapshot header/readability, then runs the full Phase C snapshot
    /// fast-sync pipeline: PhaseC-SnapshotAcquisition → PhaseC-HistoryIndexBuild →
    /// PhaseC-UtxoBulkLoad → PhaseC-ValidateAndCommit → PhaseC-TipCatchup. On success PHASE_C_READY
    /// is set atomically and the server binds. On failure the path falls back to traditional
    /// Phase C (strict replay) via the fallback routing in `onFastC3Finished`.
    ///
    /// Returns true if an async fast-sync task was launched (caller must NOT fall back immediately
    /// — the async completion handler will trigger fallback as appropriate). Returns false if
    /// fast-sync cannot start at all (bad config, missing snapshot, bad .paseg, etc.), in which
    /// case the caller falls back synchronously.
    bool runPhaseCFastPipeline(const QString &trigger);

    /// Does the path-using work of runPhaseCFastPipeline: opens the snapshot, validates its header,
    /// seeds fastSyncState, and launches PhaseC-HistoryIndexBuild (either via the smoke-override branch or via
    /// getblockheader-resolved branch). Factored out so both the explicit-path entry and the
    /// auto-dump RPC success callback share the same continuation. Returns true if an async task
    /// was launched; false if the caller must fall back synchronously.
    bool runPhaseCFastPipelineWithPath(const QString &snapshotPath, const QString &trigger);

    /// Drives the `dumptxoutset` RPC on behalf of the operator when fastsync_auto_dump=true and no
    /// explicit fastsync_snapshot_path was configured. Picks a path under {datadir}/fastsync/,
    /// clears any stale leftover, fires the RPC with the configured timeout, and on success invokes
    /// runPhaseCFastPipelineWithPath to continue. On failure (cross-host path, bitcoind version,
    /// transport) surfaces a fatal, actionable error and returns false synchronously — never
    /// silently degrades to traditional Phase C. Returns true if the RPC is in flight (caller must
    /// NOT fall back synchronously).
    bool beginAutoDumpForFastPipeline(const QString &trigger);

    /// Completion handler wired to `FastHistoryIndexBuilder::finished`. Logs the outcome, tears
    /// down the builder, and triggers a fallback to traditional Phase C if appropriate.
    void onFastC3Finished(bool ok, const QString &message, const QString &trigger);

    /// Construct + start the PhaseC-HistoryIndexBuild builder targeting [0, endHeight]. Factored out of
    /// runPhaseCFastPipeline so both the smoke-test-override path and the auto-resolve
    /// (getblockheader RPC) path can share it. `supplementalNTx` covers heights that are
    /// BEYOND the `.paseg` files' coverage — used by the Stage 2 auto-dump path to bridge
    /// the race where Phase A finished at M but the snapshot anchored at N > M. Empty map
    /// on the happy path where Phase A already covers endHeight. Returns false if
    /// construction/start failed.
    bool launchFastC3Builder(quint32 endHeight, const QString &trigger,
                             std::map<uint32_t, uint32_t> supplementalNTx,
                             QString *errorOut);

    /// Async helper: fetch `nTx` for every height in [startH, endH] (inclusive) from bitcoind
    /// via getblockhash + getblock verbosity=1 pairs. On success calls `onOk` with a populated
    /// (height -> nTx) map on the Controller thread. On failure calls `onFail` with a
    /// diagnostic string. Used by Stage 2 auto-dump to fill the race gap between Phase A's end
    /// and the snapshot's base height. Caller is responsible for ensuring bitcoindmgr is live.
    void fetchNTxGapFromBitcoind(quint32 startH, quint32 endH,
                                 std::function<void(std::map<uint32_t, uint32_t>)> onOk,
                                 std::function<void(const QString &)> onFail);

    /// Synchronous PhaseC-UtxoBulkLoad step: re-open the configured snapshot, stream through it
    /// with CoreUtxoSetReader::Reader, bulk-load UTXOs into the utxoset/shunspent CFs via
    /// Storage::bulkLoadUtxosFromSnapshot with a txhash→txNum resolver backed by the
    /// freshly-built (by PhaseC-HistoryIndexBuild) txhash2txnum CF. Returns false on any failure; caller is
    /// responsible for cleanup / fallback.
    bool runFastC2UtxoBulkLoad(QString *errorOut);
    bool maybeTransitionToPhaseCReady(unsigned checkpointHeight, QStringView trigger);
    bool shouldUseProgressivePhaseAFastPath() const;
    bool isProgressivePhaseACaughtUpTo(int daemonTipHeight) const;
    mutable std::mutex phaseAManifestMut;
    QVariantMap phaseAManifestCache;

    // Phase A append-only segment capture (initial implementation).
    QString phaseASegmentDirPath() const;
    QString phaseASegmentFilePath(quint32 segmentIndex) const;
    QString phaseASegmentFilePath() const;
    bool initPhaseASegmentCapture();
    bool recoverPhaseASegmentCapture();
    bool ensurePhaseASegmentActiveFile();
    bool flushPhaseASegmentCaptureFile();
    bool appendPhaseASegmentRecord(const PreProcessedBlockPtr &ppb);
    QString phaseAShardFilePath(size_t shard) const;
    void initPhaseAFastCapture(unsigned baseHeight, unsigned endHeight);
    void resetPhaseAFastCapture();
    bool enqueuePhaseAFastCapture(const PreProcessedBlockPtr &ppb);
    bool enqueuePhaseAFastCapture(const PhaseABlockDataPtr &rawBlockData);
    bool appendPhaseAShardFrame(size_t shard, const QByteArray &frame);
    void onPhaseAFastCaptureComplete(bool ok, unsigned height, size_t nTx, size_t nIns, size_t nOuts, size_t nSH,
                                     size_t rawBlockSizeBytes, double decodeMsec, double appendMsec,
                                     std::optional<quint32> blockTimeUnix = std::nullopt);
    void phaseAFastCaptureWorkerLoop();
    struct PhaseASegmentCaptureState {
        bool enabled = false;
        quint32 segmentIndex = 1;
        quint64 bytesWritten = 0;
        quint64 framesWritten = 0;
        quint64 bytesSinceLastFlush = 0;
        std::unique_ptr<QFile> activeFile;
    } phaseASegmentCapture;
    std::atomic_uint phaseAAdaptiveExtraThrottleMsec = 0;
    std::atomic_uint phaseAAdaptiveBacklogCap = 0; // 0 => disabled
    struct PhaseAFastCaptureState {
        struct ShardWriter {
            std::mutex mut;
            std::unique_ptr<QFile> file;
            quint64 bytesSinceFlush = 0;
        };
        struct Job {
            enum class Source : uint8_t { PreProcessed, RawFetched };
            Source source = Source::PreProcessed;
            size_t shard = 0u;
            BlockHash hash;
            QByteArray rawBlock;
            QByteArray frame;
            unsigned height = 0u;
            size_t nTx = 0u;
            size_t nIns = 0u;
            size_t nOuts = 0u;
            size_t nSH = 0u;
            size_t rawBlockSizeBytes = 0u;
            std::optional<quint32> blockTimeUnix{};
        };
        bool enabled = false;
        unsigned baseHeight = 0;
        unsigned endHeight = 0;
        unsigned totalBlocks = 0;
        unsigned completedBlocks = 0;
        qint64 contiguousHeight = -1; // last contiguous captured height (signed to avoid baseHeight=0 underflow)
        size_t shardCount = 0;
        int maxInFlight = 0;
        int minInFlight = 0;
        int inFlightTarget = 0;
        size_t maxQueuedBytes = 0u;
        std::vector<unsigned char> seen; // 1 byte per height, indexed from baseHeight
        std::vector<std::unique_ptr<ShardWriter>> shards;
        std::mutex queueMut;
        std::condition_variable queueCv;
        std::condition_variable slotsCv;
        std::deque<Job> queue;
        std::vector<std::thread> workers;
        bool stopWorkers = false;
        size_t activeJobs = 0u;
        size_t queuedBytes = 0u;
        double appendLatencyEwmaMsec = 0.0;
        double decodeLatencyEwmaMsec = 0.0;
        bool haveAppendLatencySample = false;
        bool haveDecodeLatencySample = false;
        unsigned adjustCounter = 0u;
        unsigned adaptivePressureLevel = 0u; // 0=low, 1=medium, 2=high
        int lastLoggedInFlightTarget = 0;
        unsigned lastBackpressureHeightLogged = std::numeric_limits<unsigned>::max();
        unsigned lastDrainBlockedHeightLogged = std::numeric_limits<unsigned>::max();
        qint64 lastDrainBlockedLogMsec = 0;
    } phaseAFastCapture;
    std::atomic_size_t phaseAFastCaptureQueuedBytesAtomic = 0u;

    struct PhaseCProgressState {
        bool active = false;
        unsigned inputHeight = 0u;
        unsigned checkpointHeight = 0u;
        quint64 commitSeq = 0u;
        quint64 reorgEpoch = 0u;
        unsigned blocksSinceCheckpoint = 0u;
        quint64 invariantChecks = 0u;
        quint64 invariantFailures = 0u;
        std::vector<HashX> invariantSampleHashXs;
    } phaseCProgress;

    /// Stores ZMQ notification state for "hashblock" and "hashtx" ZMQ topics from remote bitcoind.
    struct ZmqPvt {
        struct Topic {
            enum class Tag : uint8_t { HashBlock, HashTx };
            const Tag tag;
            // returns: "hashblock" or "hashtx"
            const char *str() const noexcept;
            constexpr auto operator<=>(const Topic &) const noexcept = default;
        };
        using enum Topic::Tag;
        static constexpr const Topic allTopics[] = { {HashBlock}, {HashTx}  /* very spammy, disabled unless zmq_allow_hashtx = true in config */ };
        static constexpr size_t nTopics() noexcept { return std::size(allTopics); }
        struct TopicHasher {
            std::hash<int> hasher;
            inline size_t operator()(Topic t) const noexcept { return hasher(static_cast<int>(t.tag)); }
        };

        struct TopicState {
            /// Will be nullptr if zmq disabled or bitcoind lacks this topic endpoint
            std::unique_ptr<ZmqSubNotifier> notifier;
            /// Populated from bitcoindmgr's zmqNotificationsChanged signal. If empty, remote has no notifications
            /// advertised in `getzmqnotifications` for this topic.
            QString lastKnownAddr;
            /// Permanently latched to true after the first time we start this ZMQ notifier (to suppress logging for subsequent re-starts)
            bool didLogStartup = false;
            /// The number of notifications received from bitcoind via ZMQ for this topic since app start.
            size_t notifCt = 0u;
            ~TopicState(); // must define d'tor in Controller.cpp translation unit due to incomplete ZmqSubNotifier type
        };

        std::unordered_map<Topic, TopicState, TopicHasher> map{nTopics()};

        TopicState & operator[](Topic t); // must define in Controller.cpp translation unit due to incomplete ZmqSubNotifier type
        TopicState *find(Topic t) noexcept { if (auto it = map.find(t); it != map.end()) return &it->second; return nullptr; }

        auto begin() { return map.begin(); }
        auto begin() const { return map.begin(); }
        auto end() { return map.end(); }
        auto end() const { return map.end(); }
        size_t erase(Topic t);

        ~ZmqPvt(); // must define d'tor in Controller.cpp translation unit due to incomplete ZmqSubNotifier type
    } zmqs;

    using ZmqTopic = ZmqPvt::Topic;

    /// (re)starts listening for notifications from the ZmqNotifier for this topic; called if we received a valid zmq
    /// address for this topic from BitcoinDMgr, after servers are started.
    void zmqTopicStart(ZmqTopic topic);

    /// Stops the ZmqNotifier for this topic; called if we received an empty address for this topic from BitcoinDMgr or
    /// when all connections to bitcoind are lost
    void zmqTopicStop(ZmqTopic topic);

    /// (re)starts all zmq notifiers that have a non-empty lastKnownAddr
    void zmqStartAllKnown();

    /// Stops all notifiers that are running. If cleanup==true also deletes all notifier instances.
    void zmqStopAll(bool cleanup = false);

    /// Litecoin only: Ignore these txhashes from mempool (don't download them). This gets cleared each time
    /// before the first SynchMempool after we receive a new block, then is persisted for all the SynchMempools
    /// for that block, until a new block arrives, then is cleared again.
    std::unordered_set<TxHash, HashHasher> mempoolIgnoreTxns;

    /// Used to update the mempool fee histogram early right after the synchedMempool() signal is emitted
    bool needFeeHistogramUpdate = true;

    /// Latched to true as soon as on_coinDetected is called at least once. This allows us to wait until bitcoind tells
    /// us what coin we are connected to before we proceed with initial synch. Also latched to true if we already have
    /// a "coin" defined in storage already.
    std::atomic_bool didReceiveCoinDetectionFromBitcoinDMgr = false;

    /// Used internally to decide if we need to skip the RPA is sane check or not
    bool skipRpaSanityCheck = false;

    /// Called by controller in its state machine processing function -- returns false normally, but if true is returned
    /// then the state machine has already advanced to GetBlocks_RPA and the controller should return early return from
    /// its current process() invocation.
    bool checkRpaIndexNeedsSync(int tipHeight);

protected:
    /// Called from the poll timer to restart the state machine and get latest blocks and mempool (process());
    /// Also called if we received a zmq hashblock or hashtx notification (in which case it will be called with the valid
    /// header or tx hash, already in big endian byte order).
    void on_Poll(std::optional<std::pair<ZmqTopic, QByteArray>> zmqNotifOpt = std::nullopt);
};

/// Abstract base class for our private internal tasks. Concrete implementations are in Controller.cpp.
class CtlTask : public QObject, public ThreadObjectMixin, public ProcessAgainMixin
{
    Q_OBJECT
public:
    CtlTask(Controller *ctl, const QString &name = "UnnamedTask");
    ~CtlTask() override;

    int errorCode = 0;
    QString errorMessage = "";

    std::atomic<double> lastProgress = 0.0;

    const Tic elapsed; ///< to keep track of when the task was created

    using ThreadObjectMixin::start;
    using ThreadObjectMixin::stop;

signals:
    void started();

    // the below 4 signals are all exit points. After they are emitted the task will stop.

    /// Emitted after one of: success(), errored() or retryRecommended() to indicate the task thread has stopped.
    /// The task has or will soon remove itself after this has been emitted.
    void finished();
    /// Emitted if the task has completed successfully. finished() will be emitted afterwards.
    void success();
    /// Emitted if the task has encountered an error. finished() will be emitted afterwards.
    void errored();
    /// Only the SynchMempoolTask emits this when it thinks that the mempool looks funny and like a new block may have
    /// arrived. After this is emitted the task will stop. The Controller listens for this and immediately retries
    /// a full poll cycle of bitcoind. finished() will be emitted afterwards.
    void retryRecommended();

    void progress(double); ///< some tasks emit this to indicate progress. may be a number from 0->1.0 or anything else (task specific)
protected:
    void on_started() override;
    void on_finished() override;

    void process() override = 0; ///< from ProcessAgainMixin -- here to illustrate it's still pure virtual

    void on_error(const RPC::Message &);
    void on_error_retry(const RPC::Message &, const char *msg);
    void on_failure(const RPC::Message::Id &, const QString &msg);

    using ResultsF = BitcoinDMgr::ResultsF;
    using ErrorF = BitcoinDMgr::ErrorF;
    quint64 submitRequest(const QString &method, const QVariantList &params, const ResultsF &resultsFunc,
                          const ErrorF &errorFunc = {});

    Controller * const ctl; ///< initted in c'tor. Is always valid since all tasks' lifecycles are managed by the Controller.
    int reqTimeout; ///< initted in c'tor, cached from ctl->options->bdTimeout. DownloadBlocksTask overrides this with a custom value if doing multi-block DL
};

Q_DECLARE_METATYPE(CtlTask *);
Q_DECLARE_METATYPE(PreProcessedBlockPtr);
Q_DECLARE_METATYPE(Controller::PhaseABlockDataPtr);
Q_DECLARE_METATYPE(Controller::RpaOnlyModeDataPtr);
