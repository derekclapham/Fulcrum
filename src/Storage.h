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

// ---
// See the large comment at the end of this file for an overview of the
// rocksdb database layout used by this program.
// ---


#include "BlockProc.h"
#include "Merkle.h"
#include "Mempool.h"
#include "Mgr.h"
#include "Mixins.h"
#include "Options.h"
#include "Span.h"
#include "TXO.h"

#include "bitcoin/amount.h"

#include <QByteArray>
#include <QFlags>
#include <QPointer>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <utility>
#include <vector>

// fwd decls used by Storage private(s)
namespace rocksdb {
class DB;
class ColumnFamilyHandle;
class WriteBatch;
}

namespace BTC { class HeaderVerifier; } // fwd decl used below. #include "BTC.h" to see this type
namespace Rpa { class Prefix; } // fwd decl, use "Rpa.h" to see this type
namespace CoreUtxoSetReader { class Reader; } // fwd decl, use "CoreUtxoSetReader.h" to see this type
namespace BlockScanner { struct ParsedBlock; } // fwd decl, use "BlockScanner.h" to see this type

/// Generic database error
struct DatabaseError : public Exception { using Exception::Exception; ~DatabaseError() override; };
/// Key was not found in the database
struct DatabaseKeyNotFound : public DatabaseError { using DatabaseError::DatabaseError; ~DatabaseKeyNotFound() override; };
/// Key was found but deserialization of key failed when reading from the db, or serializing to a db slice failed.
struct DatabaseSerializationError : public DatabaseError { using DatabaseError::DatabaseError; ~DatabaseSerializationError() override; };
/// The database appears to be of the wrong format / unrecognized.
struct DatabaseFormatError : public DatabaseError { using DatabaseError::DatabaseError; ~DatabaseFormatError() override; };

/// Thrown by addBlock if the block in question cannot be added because its prevoutHash does not match the latestTip.
/// The caller should probably rewind the chain if this is thrown by calling Storage::undoLatestBlock().
struct HeaderVerificationFailure : public Exception { using Exception::Exception; ~HeaderVerificationFailure() override; };
/// Thrown by undoLatestBlock() if undo info is missing from the db for said block (this would indicate we tried to
/// rewind too far back or some other unforeseen circumstance).
struct UndoInfoMissing : public Exception { using Exception::Exception; ~UndoInfoMissing() override; };
/// Thrown by internally by getHistory and listUnspent if the history is too large (larger than max_history from config).
struct HistoryTooLarge : public Exception { using Exception::Exception; ~HistoryTooLarge() override; };

class ScriptHashSubsMgr;
class DSProofSubsMgr;
class TransactionSubsMgr;

/// Manages the db and all storage-related facilities.  Most of its public methods are fully reentrant and thread-safe.
class Storage final : public Mgr, public ThreadObjectMixin
{
    Q_OBJECT
public:
    Storage(const std::shared_ptr<const Options> & options);
    ~Storage() override;

    // Mgr interface
    void startup() override;
    void cleanup() override;
    // /Mgr

    /// returns a string of the form "6.14.6-ed43161" for the rocksdb version that this application is compiled against
    /// NB: The version number is from headers (compile-time) but the commit hash comes from the lib itself (runtime).
    static QString rocksdbVersion();

    // locking types
    using RWLock = std::shared_mutex;
    using Lock = std::mutex;
    using ExclusiveLockGuard = std::unique_lock<RWLock>;
    using SharedLockGuard = std::shared_lock<RWLock>;
    using LockGuard = std::unique_lock<Lock>;

    // Public interface -- unless otherwise specified all functions below are thread-safe

    // -- Header-related
    using Header = QByteArray;
    using HeaderHash = QByteArray;

    /// 1 billion max headers. This limit is used in various sanity checks when reading parameters from RPC and when
    /// checking sanity of data read-in from DB and has no other bearing on the application in terms of memory or disk
    /// usage.
    static constexpr size_t MAX_HEADERS = 1'000'000'000;

    /// Hard-coded to 100 blocks of undo in older Fulcrum.  Now it can be configured from a conf file setting: max_reorg
    inline unsigned configuredUndoDepth() const { return options->maxReorg; }
    /// True if the DB contains any undo entries for blocks
    bool hasUndo() const;


    /// Thread safe. May hit the database (or touch a cache).  Returns the header for the given height or nothing if
    /// height > latestTip().first.  May also fail on low-level db error. Use the optional arg *err to see why if failed.
    /// On successful header retrieval, optional arg `hashOut` will contain the header hash.
    std::optional<Header> headerForHeight(BlockHeight height, QString *err = nullptr, HeaderHash *hashOut = nullptr) const;
    /// Convenient batched alias for above. Returns a set of headers starting at height. May return < count if not
    /// all headers were found. Thread safe.  This is potentially much faster than calling headerForHeight in a loop
    /// since it uses the RocksDB MultiGet API. Does not throw.
    std::vector<Header> headersFromHeight(BlockHeight height, unsigned count, QString *err = nullptr) const;

    /// Convenience. Given a block height, return the block hash.
    std::optional<HeaderHash> hashForHeight(BlockHeight height, QString *err = nullptr) const;

    /// Implicitly takes a lock to return this. Thread safe. Breakdown of info returned:
    ///   .first - the latest valid height we have synched or -1 if no headers.
    ///   .second - the latest valid chainTip 32-byte sha256 double hash of the header (the chainTip as it's called in
    ///             bitcoind parlance), in bitcoind REVERSED memory order (that is, big endian order, ready for json
    ///             sending/receiving). (Empty if no headers yet).
    std::pair<int, HeaderHash> latestTip(Header *header = nullptr) const;

    /// Returns the current block height, or an empty optional if no genesisHash and no blocks;
    std::optional<BlockHeight> latestHeight() const;

    /// eg 'main' or 'test' (or even possibly 'regtest') or may be empty string if new db (thread safe)
    QString getChain() const;
    void setChain(const QString &); // implicitly calls db save of 'meta' (thread safe)

    /// Will be one of: "BCH", "BTC" or "" on a newly initialized DB. Note Controller class must use this to match
    /// the coin with the bitcoind it is connected to.  It sets the Coin via setCoin on first connection to a bitcoind.
    QString getCoin() const;
    /// Controller calls this the first time it connects to a bitcoind if the current coin is Coin::Unknown in order
    /// to save the Coin to the DB.
    void setCoin(const QString &); // implicitly calls db save of 'meta' (thread safe)

    /// Thread-safe. Returns a reversed hash (ready for hex encoding) of block 0's header.  Always succeeds if we have
    /// block 0, never throws. (If we have not seen block 0, returns an empty HeaderHash).
    HeaderHash genesisHash() const;
    /// Thread-safe. If genesisHash() is currently empty and `hash` is valid (32 bytes), sets the in-memory genesis
    /// hash and returns true. Returns false otherwise.
    bool setGenesisHashIfEmpty(const HeaderHash &hash);

    enum class SaveItem : uint32_t {
        Meta = 0x1, ///< save Meta object to the meta table

        All = 0xffffffff, ///< save everything
        None = 0x00, ///< No-op
    };
    Q_DECLARE_FLAGS(SaveSpec, SaveItem)

    /// schedules updates to be written to disk immediately when control returns to this
    /// object's thread's event loop.
    void save(SaveSpec = SaveItem::All);

    // --- Block Processing

    /// Thread-safe. Call this from the Controller thread or any thread. Will return on success, or throw on failure.
    ///
    /// The most likely failure reason would be a HeaderVerificationFailure (due to a reorg).  If
    /// HeaderVerificationFailure is thrown, the db and Storage state is sane and the caller can/should proceed
    /// to try and rewind the blocks in the db via successive calls to undoLatestBlock().
    ///
    /// If any other exception is thrown, the db and Storage state is not guaranteed to be in a sane state and the
    /// user will probably have to resynch the entire chain. (TODO FIXME).
    ///
    /// This function will mutate the pased-in pre-processed block and fill in all the inputs from the utxo set,
    /// as well as modify the utxo set with spends / new outputs, and generate undo info for the block in the db if
    /// the block is accepted.  A successful return from this function without throwing indicates success.
    ///
    /// Note: you can only add blocks in serial sequence from 0 -> latest.
    void addBlock(PreProcessedBlockPtr ppb, bool alsoSaveUnfoInfo, unsigned num2ReserveAfter = 0, bool notifySubs = false,
                  bool trackRecentBlockTxHashes = false);

    /// Thread-safe.  Will attempt to undo the latest block that was previously added via a successfully completed call
    /// to addBlock().  This should be called if addBlock throws HeaderVerificationFailure. This function may throw
    /// on low-level database error or if undo information has been exhausted and the latest tip cannot be rolled back.
    /// At that point it's a fatal error (and the app should probably quit?).
    ///
    /// Returns the new BlockHeight .. which is the current height - 1 (after this call returns, this will be
    ///  the same int value as latestTip().first).
    BlockHeight undoLatestBlock(bool notifySubs = false);

    /// returns the "next" TxNum (thread safe, lock-free)
    TxNum getTxNum() const;
    /// convenience method  (thread safe, lock-free)
    bool isNewlyInitialized() const { return getTxNum() == 0; }

    /// Helper for TxNum. Resolve a 64-bit TxNum to a TxHash -- this may throw a DatabaseError if throwIfMissing=true (thread safe, takes no class-level locks)
    std::optional<TxHash> hashForTxNum(TxNum, bool throwIfMissng = false, bool *wasCached = nullptr, bool skipCache = false) const;
    /// Given a TxNum, returns the block height for the TxNum's block (if it exists).
    /// Used to resolve scripthash_history -> block height for get_history. (thread safe, takes blkInfo lock)
    std::optional<unsigned> heightForTxNum(TxNum) const;
    /// Given a block height and a position in the block (txIdx), return a TxHash.  Never throws. Returns !has_value if
    /// height/posInBlock pair is not found (or in very unlikely cases, if there was an underlying low-level error).
    /// Thread safe, takes class-level locks.
    /// @param existingBlocksLock - set to non-nullptr if you already took the class-level `blocksLock` from calling code (this param is for internal use only)
    std::optional<TxHash> hashForHeightAndPos(BlockHeight height, uint32_t posInBlock,
                                              const SharedLockGuard *existingBlocksLock = nullptr) const;

    /// Given a height and an array of positions in a block, returns a vector of the TxHashes for the positions in question.
    /// Never throws. Missing or not found positions are marked with an empty optional in the resultant vector.
    /// Returns an empty vector if height exceeds the chain tip height.
    /// Thread safe, takes class-level locks.
    /// @param existingBlocksLock - set to non-nullptr if you already took the class-level `blocksLock` from calling code (this param is for internal use only)
    std::vector<std::optional<TxHash>> hashesForHeightAndPosVec(BlockHeight height, Span<const uint32_t> positionsInBlock,
                                                                const SharedLockGuard *existingBlocksLock = nullptr) const;

    /// Given a block height, return all of the TxHashes in a block, in bitcoind memory order.
    ///
    /// NOTE: Unlike all of the other functions in this class, the returned hashes are in bitcoind memory order
    /// (rather than reversed hex-encode-ready memory order as we use everywhere else).  This is because this function
    /// is designed to be used with the "Merkle" set of functions directly.  It internally caches its results as well.
    ///
    /// Never throws. Returns an empty vector if height is not found (or in very unlikely cases, if there was an
    /// underlying low-level error).
    ///
    /// Thread safe, takes class-level locks.
    std::vector<TxHash> txHashesForBlockInBitcoindMemoryOrder(BlockHeight height) const;

    /// Returns the known size of the utxo set (for now this is a signed value -- to debug underflow errors)
    int64_t utxoSetSize() const;
    /// Returns the known size of the utxo set in millions of bytes
    double utxoSetSizeMB() const;

    //-- scritphash history
    struct HistoryItem {
        TxHash hash;
        int height = 0; ///< block height. 0 = unconfirmed, -1 = unconfirmed with unconfirmed parent. Note this is ambiguous with block 0 :(
        std::optional<bitcoin::Amount> fee; ///< fee, if known. this is only ever populated with a value for unconfirmed (mempool) tx's

        HistoryItem(const TxHash & h = {}, int ht = 0, const std::optional<bitcoin::Amount> & f = std::nullopt)
            : hash(h), height(ht), fee(f) {}

        // for sort & maps
        bool operator<(const HistoryItem &o) const noexcept;
        bool operator==(const HistoryItem &o) const noexcept;
    };
    using History = std::vector<HistoryItem>;

    /// Thread-safe. Will return an empty vector if the confirmed history size exceeds max_history, or a truncated
    /// vector if the confirmed + unconfirmed history exceeds max_history.
    History getHistory(const HashX &, bool includeConfirmed, bool includeMempool, BlockHeight fromHeight = 0,
                       std::optional<BlockHeight> optToHeight = std::nullopt) const;

    /// Thread-safe. Will return a truncated vector if the history size exceeds rpa_max_history. Range is [from, end)
    History getRpaHistory(const Rpa::Prefix &prefix, bool includeConfirmed, bool includeMempool,
                          BlockHeight fromHeight = 0, std::optional<BlockHeight> endHeight = std::nullopt) const;

    struct UnspentItem : HistoryItem {
        IONum tx_pos = 0;
        bitcoin::Amount value;
        TxNum txNum = 0; ///< the global txNum. This + tx_pos defines the order
        bitcoin::token::OutputDataPtr tokenDataPtr; ///< may be null, not null for outputs containing tokens

        // for sort & maps
        bool operator<(const UnspentItem &o) const noexcept;
        bool operator==(const UnspentItem &o) const noexcept;
    };
    using UnspentItems = std::vector<UnspentItem>;

    enum class TokenFilterOption { IncludeTokens, ExcludeTokens, OnlyTokens };

    /// Thread-safe. Will return an empty vector if the confirmed unspent size exceeds MaxHistory items. It may also
    /// return a truncated vector if the overflow is as a result of confirmed+unconfirmed exceeding MaxHistory.
    UnspentItems listUnspent(const HashX &, TokenFilterOption) const;

    /// thread safe -- returns confirmd, unconfirmed balance for a scripthash
    std::pair<bitcoin::Amount, bitcoin::Amount> getBalance(const HashX &, TokenFilterOption) const;

    //-- scriptHash first use
    struct FirstUse {
        TxHash txHash;
        int height; ///< block height. 0 = unconfirmed, -1 = unconfirmed with unconfirmed parent. Note this is ambiguous with block 0 :(
        BlockHash blockHash; ///< the hash of the block at `height`. Will be 32-bytes of 0 for mempool txn.
        FirstUse(const TxHash &th, int h, const BlockHash &bh) : txHash(th), height(h), blockHash(bh) {}
    };

    /// Thread-safe. Will return the first time a scripthash was used (as an output) either from the blockchain or
    /// in mempool if never seen in a confirmed block, or a std::nullopt if the scriptHash in question was never used
    /// as an output to a txn.
    std::optional<FirstUse> getFirstUse(const HashX & scriptHash) const;

    /// thread safe, called from controller when we are up-to-date
    void updateMerkleCache(unsigned height);

    /// thread safe, returns a BranchAndRootPair for headers from height, cp_height. May throw in rare circumstances
    /// if there was a reorg and cp_height is no longer <= chain height.
    Merkle::BranchAndRootPair headerBranchAndRoot(unsigned height, unsigned cp_height);

    /// Caller must hold the returned SharedLockGuard for as long as they use the reference otherwise bad things happen!
    std::pair<const Mempool &, SharedLockGuard> mempool() const;
    /// Caller must hold the returned ExclusiveLockGuard for as long as they use the reference otherwise bad things happen!
    std::pair<Mempool &, ExclusiveLockGuard> mutableMempool();

    /// Returns true if txhash is in the mempool or in a recent block, false otherwise. Note that "recent block"
    /// tracking is not always enabled, so a false result may not necessarily mean the txn is not in the latest block.
    /// Thread-safe (takes mempool shared lock and/or blocks lock internally).
    bool isMaybeRecentlySeenTx(const TxHash &txhash) const;

    /// Thread-safe. Query db (but not mempool) for a UTXO, and return its info if found.  May throw on database error.
    /// (Does not take the blocks lock)
    std::optional<TXOInfo> utxoGetFromDB(const TXO &, bool throwIfMissing = false);

    /// Thread-safe. Query the mempool and the DB for a TXO. If the TXO is unspent, will return a valid
    /// optional.  If the TXO is spent or non-existant, will return a !has_value optional. May throw on internal
    /// or database error. (Does not take the blocks lock)
    ///
    /// If the returned optional has a value, then check its TXOInfo::confirmedHeight member to determine if it is a
    /// mempool or confirmed UTXO (mempool UTXOs will have an invalid optional for TXOInfo::confirmedHeight).
    std::optional<TXOInfo> utxoGet(const TXO &);

    /// This pointer is guaranteed to always be valid once this instance has been constructed. It points to the
    /// subsmgr unique_ptr which this instance owns.
    ///
    /// It is exposed this way publicly because other classes that hold references to Storage need to access
    /// the shared SubsMgr (which itself exposes a public thread-safe interface intented to be called from multiple
    /// subsystems and multiple threads).
    ScriptHashSubsMgr * subs() const { return subsmgr.get(); }
    /// Identical to above, but points to the DSProofSubsMgr for this instance.
    DSProofSubsMgr * dspSubs() const { return dspsubsmgr.get(); }
    /// Identical to above, but points to the TransactionSubsMgr for this instance.
    TransactionSubsMgr * txSubs() const { return txsubsmgr.get(); }

    /// called from a timer periodically from Controller (see Controller.cpp)
    /// -- takes locks, updates compact fee histogram for the mempool
    void refreshMempoolHistogram();

    /// Takes a shared lock and returns the cached mempool histogram (calculated periodically in refreshMempoolHistogram above)
    Mempool::FeeHistogramVec mempoolHistogram() const;

    // -- Tx Hash index based methods
    using TxHeightsResult = std::vector<std::optional<BlockHeight>>;

    /// Thread-safe. Does take mempool, blkInfo, and blocksLock locks in shared mode. Returns an array whose length is
    /// equal to txHashes.size(), and for each element: if the optional is valid, then BlockHeight=0 means mempool, and
    /// >0 means a confirmed height. If a particular TxHash was not found in the mempool or blockchain, that element
    /// will have a std::nullopt.
    ///
    /// May throw DatabaseError (unlikely) or some other Exception subclass. Note that txHashes should contain 0 or
    /// more 32-byte hashes in big-endian (JSON) memory order, otherwise this may throw if the hashes are of the wrong
    /// length.
    TxHeightsResult getTxHeights(const std::vector<TxHash> &txHashes) const;
    /// Convenience function. Same as above but optimized to query a single txhash.
    std::optional<BlockHeight> getTxHeight(const TxHash &) const;

    /// Thread-safe. Retrieve the block header and block height for a confirmed transaction.
    std::optional<std::pair<BlockHeight, Header>> getConfirmedTxBlockHeightAndHeader(const TxHash &) const;

    // --- DUMP methods --- (used for debugging, largely)

    using DumpProgressFunc = std::function<void(size_t)>;
    /// Thread-safe. Call this from any thread, but ideally call it from a threadPool worker thread, since it may take
    /// a while. Dumps all scripthashes as JSON data to output device outDev as an array of hex-encoded JSON strings,
    /// optionally indented by `indent*indentLevel` spaces. If indent is 0, the output will all be on 1 line with no
    /// padding.
    size_t dumpAllScriptHashes(QIODevice *outDev, unsigned indent=0, unsigned indentLevel=0, const DumpProgressFunc & = {}, size_t progInterval = 100000) const;

    struct UTXOSetStats {
        BlockHeight block_height;
        BlockHash block_hash;
        size_t utxo_db_ct{}, shunspent_db_ct{};
        size_t utxo_db_size_bytes{}, shunspent_db_size_bytes{};
        QByteArray utxo_db_shasum, shunspent_db_shasum; // sha256d sum of all key/value pairs in both dbs
    };
    /// Thread-safe. Call this from any thread, but ideally call it from a threadPool worker thread, since it may take
    /// a while. Will iterate over the entire utxoset db and scripthash_unspent db and return some stats. Used by
    /// the /debug HTTP endpoint.
    UTXOSetStats calcUTXOSetStats(const DumpProgressFunc & = {}, size_t progInterval = 100000) const;

    /// Thread-safe. Returns true if RPA index is enabled, false otherwise. May return false before app is fully
    /// initted and if the requested RPA mode is "auto" and we haven't yet decided if on or off based on "Coin".
    bool isRpaEnabled() const;

    /// Thread-safe. Returns the height from which user wants to begin indexing RPA data, or -1 if RPA is disabled.
    /// Note: this doesn't necessarily indicate we *have* this height indexed (yet!); it's just what the user wants.
    int getConfiguredRpaStartHeight() const;

    /// Type used only by getRpaDBHeightRange() but maybe useful in the future for other methods, hence the typedef.
    using HeightRange = std::pair<BlockHeight, BlockHeight>;
    /// Thread-safe. Returns a pair of {fromHeight, toHeight} which is the current inclusive range of heights that the
    /// RPA index covers in the DB. Will return a nullopt if either: (1) RPA indexing is disabled, or (2) The index is
    /// enabled but the index is empty (which can happen if the configured start height > current tip height, for
    /// instance).  As the DB synchs with RPA enabled the results of this call will be current to reflect the latest DB
    /// state.
    ///
    /// Note: This function is intended only to be called from the Controller thread. Calling it from other code may
    /// risk a potentially inconsistent view since it just reads 2 atomic ints separately with no locks held.
    std::optional<HeightRange> getRpaDBHeightRange() const;

    /// Called by Controller as it does its independent RPA synch. Thread-safe (takes blocksLock).
    void addRpaDataForHeight(BlockHeight height, const BlockHash &blockHash, const QByteArray &serializedRpaPrefixTable);

    /// Called by Controller. Ensures the RPA db doesn't have entries outside the range [from, to]. In other words,
    /// deletes all entries < from and all entries > to.
    void clampRpaEntries(BlockHeight from, BlockHeight to);

    /// Called by Controller. Sets the "rpaNeedsFullCheck" flag to true
    void flagRpaIndexAsPotentiallyInconsistent();

    /// Called by Controller. If the "rpaNeedsFullCheck" flag was somehow set at some point, will do the slow DB health
    /// checks with a lock held.  Returns true if it did such slow checks, false otherwise. Note: do not call this
    /// unless the RPA index is definitely enabled in the app (Controller respects this criterion).
    bool runRpaSlowCheckIfDBIsPotentiallyInconsistent(BlockHeight configuredStartHeight, BlockHeight tipHeight);

    /// Persistent boot readiness markers used by progressive indexing orchestration.
    /// These map to keys in the Meta DB:
    /// - "PHASE_A_READY"
    /// - "PHASE_B_READY"
    /// - "PHASE_C_READY"
    bool isPhaseAReady() const;
    bool isPhaseBReady() const;
    bool isPhaseCReady() const;
    void setPhaseAReady(bool val = true);
    void setPhaseBReady(bool val = true);
    void setPhaseCReady(bool val = true);
    struct PhaseBTxHashHeightRecord {
        QByteArray txHash;
        quint32 height = 0;
    };
    /// Initial Phase B bulk-ingest API: batch ingest txhash->height rows emitted from merged shard outputs.
    /// Returns true on successful DB write (or no-op empty input), false on failure.
    bool ingestPhaseBTxHashHeightBatch(const std::vector<PhaseBTxHashHeightRecord> &records,
                                       quint64 *rowsWrittenOut = nullptr, QString *errorOut = nullptr);
    struct PhaseBCompactionStats {
        quint64 pendingCompactionBytes = 0;
        quint64 level0Files = 0;
        bool memtableFlushPending = false;
        bool writeStopped = false;
    };
    /// Read-only compaction-pressure snapshot for adaptive Phase B ingest throttling.
    PhaseBCompactionStats phaseBCompactionStats() const;

    // ----- Snapshot-based fast-load API (see enhancements/01-snapshot-fast-sync-spec.md) -----

    /// Callback that resolves a transaction hash to its assigned TxNum (the monotonic
    /// index Fulcrum uses as the global transaction identifier). Used by bulkLoadUtxosFromSnapshot
    /// because snapshot entries carry txHash but not txNum — the txNum is assigned by Fulcrum
    /// when it indexes the block containing the transaction.
    ///
    /// Return `std::nullopt` to signal "txHash not known" — the bulk loader treats this as a
    /// fatal error and aborts. An error txt can be provided via the `missingErr` out-parameter
    /// for reporting.
    using TxNumResolver = std::function<std::optional<TxNum>(const QByteArray &txHash, QString *missingErr)>;

    /// Optional progress hook. Called periodically during bulk load with the number of entries
    /// written so far and the total declared by the snapshot header.
    using LoadProgressCb = std::function<void(quint64 entriesLoaded, quint64 entriesTotal)>;

    /// Bulk-load a UTXO set from a CoreUtxoSetReader::Reader (Bitcoin Core's native dumptxoutset
    /// format) into the utxoset + shunspent column families, and persist the resulting utxoCount
    /// to the meta CF.
    ///
    /// Preconditions:
    ///   - The reader must have already had `readHeader()` called successfully.
    ///   - `resolveTxNum` must return valid TxNums for every txHash present in the snapshot.
    ///     Typically the txhash2txnum CF has been populated (directly or via a helper in-memory
    ///     map) as part of PhaseC-HistoryIndexBuild before this method is called. See the spec for orchestration.
    ///
    /// Guarantees:
    ///   - Writes are performed with `disableWAL=true` for throughput; crash recovery during this
    ///     window is driven by the caller's manifest (same pattern as Phase C replay).
    ///   - Entries are written in batches (batch size is internal, bounded).
    ///   - On any error the function returns false, populates `*errorOut`, and leaves partial state
    ///     in the DB. The caller is responsible for cleanup (typically: invalidate markers and
    ///     fall back to traditional Phase C).
    ///   - On success, `storage->utxoSetSize()` matches the snapshot's entry count and the utxo
    ///     count is persisted to the meta CF via `saveUtxoCt`. Note: Core's dumptxoutset format
    ///     carries NO trailing integrity checksum — callers that want defense-in-depth against
    ///     bit-rot should hash the source file independently before invoking this method.
    ///
    /// Thread safety: caller must ensure no concurrent writers touch utxoset / shunspent / utxoCt
    /// while this runs. Typically called from the Controller's fast-sync orchestrator between
    /// PHASE_B_READY and PHASE_C_READY, with strict replay blocked.
    bool bulkLoadUtxosFromSnapshot(::CoreUtxoSetReader::Reader &reader,
                                   const TxNumResolver &resolveTxNum,
                                   const LoadProgressCb &progressCb,
                                   QString *errorOut);

    /// Apply a single parsed block (as produced by BlockScanner from a `getblock v=3` response)
    /// to a WriteBatch, populating the CFs that traditional addBlock() would populate for the
    /// non-utxoset pieces: `headers`, `blkinfo`, `txhash2txnum`, `txnum2txhash`, plus `shist`
    /// merge-ops. Used by PhaseC-HistoryIndexBuild of the snapshot-fast-sync pipeline to replay the full
    /// history-index state from bitcoind's verbosity=3 block responses, bypassing the utxoset
    /// lookups that dominate traditional Phase C.
    ///
    /// Preconditions:
    ///   - `height` must equal the next expected block height: `headersDRA->numRecords()`
    ///     and `txNumsDRA->numRecords() == txNum0`. Violations indicate an orchestrator bug
    ///     and are rejected. Callers must issue blocks in strict height-ascending order.
    ///   - `parsed.height` must equal `height` (sanity check).
    ///   - `parsed.header.size()` must equal 80 bytes.
    ///   - `parsed.txs` must be non-empty.
    ///
    /// Guarantees:
    ///   - On success, the provided `batch` has been populated with all the CF writes for this
    ///     block. The caller is responsible for committing the batch.
    ///   - The in-memory `blkInfos` cache and `txNumNext` counter are NOT updated here. The
    ///     caller should invoke `finalizeFastSync()` after the last block's batch commits to
    ///     reload those caches in one pass.
    ///   - On failure, returns false and sets `*errorOut`. Some writes may already have been
    ///     enqueued to `batch` — it's the caller's responsibility to discard the batch.
    ///
    /// Thread safety: the method takes `blocksLock` exclusively for the duration; callers
    /// should not hold it. Typically invoked from a single PhaseC-HistoryIndexBuild writer thread.
    bool applyFastSyncBlock(BlockHeight height,
                            TxNum txNum0,
                            const ::BlockScanner::ParsedBlock &parsed,
                            rocksdb::WriteBatch &batch,
                            QString *errorOut);

    /// Commit a WriteBatch built up by applyFastSyncBlock. Uses the same WAL-disabled write
    /// options as bulkLoadUtxosFromSnapshot / Phase C replay, because recovery during the
    /// fast-sync window is driven by the caller's manifest rather than RocksDB's WAL.
    ///
    /// Returns false on RocksDB error; `*errorOut` set. The batch is NOT cleared by this
    /// method — the caller should `batch.Clear()` on success before reusing it.
    bool commitFastSyncBatch(rocksdb::WriteBatch &batch, QString *errorOut);

    /// Switch the hot CFs that PhaseC-HistoryIndexBuild + PhaseC-UtxoBulkLoad write into a write-heavy tuning profile:
    ///   - write_buffer_size                  bumped to 256 MiB per CF (was ~64 MiB default)
    ///   - max_write_buffer_number            bumped to 6 (more parallel memtable flushes)
    ///   - level0_file_num_compaction_trigger bumped to 8 (from default 4) so background
    ///                                        compaction runs incrementally without thrashing
    ///   - level0_slowdown_writes_trigger     bumped to 40 (from default ~20)
    ///   - level0_stop_writes_trigger         bumped to 80 (from default ~36)
    ///   - disable_auto_compactions           false (incremental compactions allowed)
    ///
    /// All options are RocksDB-mutable via SetOptions at runtime, no DB reopen required.
    /// Called once at the start of PhaseC-HistoryIndexBuild (`launchFastC3Builder` success path); paired
    /// with `disableFastSyncWriteMode` which restores defaults AND triggers a catch-up
    /// compaction on every affected CF before the commit window.
    ///
    /// Affected CFs (where fast-sync concentrates writes):
    ///   [C-HistoryIndexBuild]: headers (DRA), txhash2txnum, txnum2txhash (DRA), blkinfo, shist
    ///   [C-UtxoBulkLoad]:      utxoset, shunspent, meta (utxoCount)
    ///
    /// Returns false on any CF-level SetOptions failure; `*errorOut` set. A partial failure
    /// leaves whichever CFs did change in write-heavy mode; caller should treat this as a
    /// hard error and not proceed with fast-sync.
    bool enableFastSyncWriteMode(QString *errorOut);
    bool disableFastSyncWriteMode(QString *errorOut);

    /// Reload the in-memory caches (`blkInfos`, `blkInfosByTxNum`, `txNumNext`) from disk after
    /// PhaseC-HistoryIndexBuild has finished writing all per-block CF data. Call exactly once at the end of the
    /// fast-sync pipeline, before publishing any state that reads those caches.
    ///
    /// Performs consistency validation:
    ///   - `headersDRA->numRecords()` == `blkinfo` CF row count
    ///   - `txNumsDRA->numRecords()` == sum(blkinfo[h].nTx)
    ///   - `blkInfos.size()` == `headersDRA->numRecords()`
    /// Returns false on any invariant violation; `*errorOut` describes which.
    bool finalizeFastSync(QString *errorOut);

    /// Resolve a transaction hash to its assigned TxNum using the canonical `txhash2txnum` CF.
    /// Returns nullopt if the hash is not in the index. Thread-safe.
    ///
    /// Used by PhaseC-UtxoBulkLoad's bulk loader as the `TxNumResolver` callback — after PhaseC-HistoryIndexBuild has
    /// populated txhash2txnum for every tx in the indexed range, every snapshot entry's txHash
    /// should resolve via this call.
    std::optional<TxNum> resolveTxNum(const QByteArray &txHash) const;

    /// PhaseC-ValidateAndCommit atomic commit: flip `PHASE_C_READY` in the meta CF AND `DeleteRange` the
    /// `phase_b_txh:*` temp index that Phase B populated and fast-sync no longer needs, AND
    /// clear the `FAST_SYNC_IN_PROGRESS` marker. All three writes go into a single
    /// `rocksdb::WriteBatch`, so either all land or none do — if Fulcrum crashes mid-commit,
    /// startup sees PHASE_C_READY unset, `phase_b_txh` still intact, and the
    /// FAST_SYNC_IN_PROGRESS marker still set. The operator can choose to wipe + retry.
    ///
    /// Preconditions:
    ///   - `PHASE_B_READY` must be set (we enforce this, not the caller).
    ///   - All prior fast-sync CFs (headers, blkinfo, txhash2txnum, txnum2txhash, utxoset,
    ///     shunspent, shist) must already be consistent — call this AFTER bulkLoadUtxosFromSnapshot
    ///     and finalizeFastSync have returned success.
    ///
    /// Returns false on DB error or precondition violation.
    bool commitFastSyncReady(QString *errorOut);

    /// Write the `FAST_SYNC_IN_PROGRESS` marker to meta CF. Called by
    /// Controller::runPhaseCFastPipeline BEFORE launching the PhaseC-HistoryIndexBuild builder. If Fulcrum
    /// crashes before PhaseC-ValidateAndCommit commits, the marker stays set — the next boot's
    /// isFastSyncInProgress() check surfaces that the DB is in a half-complete fast-sync state
    /// and the operator must wipe before retrying.
    ///
    /// Deliberately NOT idempotent at the RocksDB level: every call writes unconditionally,
    /// even if already set. Call once per fast-sync attempt.
    void setFastSyncInProgress(bool val);

    /// Query the FAST_SYNC_IN_PROGRESS marker. Returns true if a prior fast-sync attempt wrote
    /// the marker and did not subsequently clear it via commitFastSyncReady. Thread-safe.
    bool isFastSyncInProgress() const;

    /// Sidecar describing the fast-sync run for resumability purposes (see
    /// `enhancements/04-phase-c-resumability-design.md` §4.3). Stored in the
    /// meta CF as a JSON blob alongside the legacy boolean
    /// `FAST_SYNC_IN_PROGRESS` flag — old binaries see and act on the legacy
    /// flag and ignore the sidecar; new binaries read the sidecar on startup
    /// to decide between resume vs crash-wipe.
    enum class FastSyncSidecarMode {
        Clean,      ///< Phase C is or was running; no resumable manifest exists yet (legacy semantics).
        Resumable,  ///< A `phase_c_progress_manifest.json` was successfully written and validated; safe to attempt resume on restart.
    };
    struct FastSyncSidecar {
        FastSyncSidecarMode mode = FastSyncSidecarMode::Clean;
        QString runId;                    ///< UUID without braces, lower-case hex.
        quint32 minFulcrumSchema = 1;     ///< Bump on incompatible schema changes; reader refuses too-new.
    };

    /// Write the sidecar to the meta CF, atomic via a single batched Put.
    /// Idempotent — every call writes unconditionally. The legacy
    /// `FAST_SYNC_IN_PROGRESS` bool is a separate concern; callers should
    /// continue to use `setFastSyncInProgress(true)` when entering Phase C.
    bool writeFastSyncSidecar(const FastSyncSidecar &sidecar, QString *errorOut);

    /// Read the sidecar. Returns:
    ///   * true with `*hasSidecar = true` if a parseable sidecar exists.
    ///   * true with `*hasSidecar = false` if no sidecar key is present in
    ///     meta CF (legacy datadir, or never-written-yet on this boot).
    ///   * false if the sidecar exists but is corrupt OR carries a
    ///     `min_fulcrum_schema` newer than this binary supports — `*errorOut`
    ///     is set with an actionable message and the controller refuses to
    ///     start (downgrade safety).
    bool readFastSyncSidecar(FastSyncSidecar *out, bool *hasSidecar, QString *errorOut) const;

    /// Remove the sidecar from meta CF. Called by `commitFastSyncReady` (on
    /// PHASE_C_READY success) and by the crash-wipe path before re-opening
    /// the DB clean.
    bool clearFastSyncSidecar(QString *errorOut);

    /// Force a synchronous flush of the hot CFs that
    /// `enableFastSyncWriteMode` tunes — same set used by checkpoint writes
    /// in `[C-HistoryIndexBuild]`. Required so that on-disk state is durable
    /// before `phase_c_progress_manifest.json` gets renamed into place;
    /// without this, a post-checkpoint power loss could leave the manifest
    /// pointing at heights whose memtable contents never landed on disk.
    bool flushHotFastSyncCFs(QString *errorOut);

    /// High-level fast-sync state at boot. Computed from the meta-CF sidecar
    /// + legacy `FAST_SYNC_IN_PROGRESS` boolean. Used by the Controller's
    /// startup path to decide between "fresh boot", "crash-wipe and retry",
    /// "attempt resume", or "refuse to start" (downgrade safety).
    enum class FastSyncBootState {
        /// No fast-sync state present (clean datadir, or post-PHASE_C_READY
        /// after cleanup). Normal boot.
        Absent,
        /// Legacy `FAST_SYNC_IN_PROGRESS = true` flag set, but no extended
        /// sidecar with `mode = resumable`. Existing crash-wipe path applies.
        Clean,
        /// Sidecar mode = `resumable`. Caller should attempt to load and
        /// validate `phase_c_progress_manifest.json`; if anything fails, fall
        /// through to crash-wipe (this state alone isn't a guarantee that
        /// resume will succeed — the manifest, derived artefact, and
        /// snapshot file all need to be intact).
        Resumable,
        /// Sidecar exists but its schema or `mode` value is newer/unknown
        /// than this binary supports. Caller MUST refuse to start with an
        /// actionable error rather than silently wipe — protects operators
        /// from accidental data-loss on Fulcrum downgrades.
        Unknown,
    };
    /// Compute the fast-sync boot state. On `Unknown`, `*errorOut` (if non-
    /// null) is populated with a descriptive message that can be surfaced to
    /// the operator. On any other state, `*sidecarOut` (if non-null) is
    /// populated when present (`Clean` / `Resumable`).
    FastSyncBootState inspectFastSyncBootState(FastSyncSidecar *sidecarOut, QString *errorOut) const;

signals:
    /// Emitted as one of the last things in startup(), after the DB has been fully opened and is ready to go.
    void dbSuccessfullyOpened();

protected:
    virtual Stats stats() const override; ///< from StatsMixin

    // -- Header and misc

    /// Keep the returned LockGuard in scope while you use the HeaderVerifier
    std::pair<BTC::HeaderVerifier &, ExclusiveLockGuard> headerVerifier();
    /// Keep the returned LockGuard in scope while you use the HeaderVerifier
    std::pair<const BTC::HeaderVerifier &, SharedLockGuard> headerVerifier() const;


    // -- the below are used inside addBlock (and undoLatestBlock) to maintain the UTXO set & Headers
    class UTXOCache;

    /// Used to manage updates to a rocksdb::WriteBatch; used for updating the db in an abstracted fashion so as to support
    /// UTXOCache. Called internally from addBlock and undoLatestBlock().
    struct UTXOBatch {
        UTXOBatch(rocksdb::WriteBatch &batch, rocksdb::ColumnFamilyHandle &utxoset, rocksdb::ColumnFamilyHandle &shunspent,
                  std::atomic_int64_t &utxoCtr);
        UTXOBatch(UTXOBatch &&);
        /// Enqueue an add of a utxo -- does not take effect in db until p->batch is written to db (for non-UTXOCache mode),
        /// or until the cache is written to db if in UTXOCache mode -- may throw.
        void add(TXO &&, TXOInfo &&, const CompactTXO &);
        /// Enqueue a removal -- does not take effect in db until p->batch is committed to db (for non-UTXOCache mode),
        /// or until the cache is written to db if in UTXOCache mode -- may throw.
        void remove(const TXO &, const HashX &, const CompactTXO &);

    private:
        friend class Storage;
        UTXOBatch(const UTXOBatch &) = delete;
        UTXOBatch & operator=(const UTXOBatch &) = delete;
        struct P;
        std::unique_ptr<P> p;
    };

    /// Internally called by addBlock. Call this with the heaverVerifier lock held.
    /// Appends header h to the database at height. Note that it is undefined to call this function
    /// if height already exists in the database or if height is more than 1+ latestTip().first. For internal use
    /// in addBlock, basically.
    void appendHeader(rocksdb::WriteBatch &batch, const Header &h, BlockHeight height);
    /// Internally called by undoLatestBlock. Call this with the headerVerifier lock held.
    /// Rewinds the headers until the latest header is at the specified height.  May throw on error.
    void deleteHeadersPastHeight(rocksdb::WriteBatch &batch, BlockHeight height);

    /// Internally called by LoadCheckRpaDB and undoLatestBlock. Call this with the blocksLock held if in multi-threaded
    /// mode, to ensure DB consistency. Deletes any rpa entries >= height. Returns true on success, false on failure.
    bool deleteRpaEntriesFromHeight(rocksdb::WriteBatch *batch, BlockHeight height, bool flush = false, bool force = false);

    /// Internally called. Call this with the blocksLock held if in multi-threaded mode, to ensure DB consistency.
    /// Deletes any rpa entries <= height. Returns true on success, false on failure.
    bool deleteRpaEntriesToHeight(rocksdb::WriteBatch *batch, BlockHeight height, bool flush = false, bool force = false);

    void clampRpaEntries_nolock(rocksdb::WriteBatch *batch, BlockHeight from, BlockHeight to);

    /// This is set in addBlock and undoLatestBlock while we do a bunch of updates, then cleared when updates are done,
    /// for each block. Thread-safe, may throw.
    void setDirty(rocksdb::WriteBatch &batch, bool dirtyFlag);
    /// If this is true on startup, we know the db must be inconsistent and we refuse to continue, exiting with an
    /// error. Thread-safe, may throw.
    bool isDirty() const;

    /// Called by addBlock and undoLatestBlock to update the utxo_count in the Meta db. Thread-safe, may throw.
    void saveUtxoCt(rocksdb::WriteBatch &batch);
    /// Reads the UtxoCt from the meta db. If they key is missing it will return 0.  May throw on low-level db error.
    int64_t readUtxoCtFromDB() const;

    /// This is set in addBlock and in other places if we find the RPA database may be inconsistent, and should
    /// be checked (possibly on next app startup). Immediately saves a bool to the DB meta table. Thread-safe, may throw.
    void setRpaNeedsFullCheck(bool b);
    /// If this is true on startup, we know the RPA index must be inconsistent and we will run a full health check on
    /// the rpa table and attempt to fix it. Thread-safe, may throw.
    bool isRpaNeedsFullCheck() const;

private:
    const std::shared_ptr<const Options> options;
    const std::unique_ptr<ScriptHashSubsMgr> subsmgr;
    const std::unique_ptr<DSProofSubsMgr> dspsubsmgr;
    const std::unique_ptr<TransactionSubsMgr> txsubsmgr;

    struct Pvt;
    const std::unique_ptr<Pvt> p;

    void save_impl(SaveSpec override = SaveItem::None); ///< may abort app on database failure (unlikely).
    void saveMeta_impl(); ///< This may throw if db error. Caller should hold locks or be in single-threaded mode.

    bool isDirty_impl(rocksdb::DB *db, rocksdb::ColumnFamilyHandle *cf) const;

    bool checkFulc1xUpgradeDB(); ///< may throw -- must be called from startup() before the below... returns true if it did do the upgrade
    void loadCheckHeadersInDB(); ///< may throw -- called from startup()
    void loadCheckUTXOsInDB(); ///< may throw -- called from startup()
    void loadCheckShunspentInDB(); ///< may throw -- called from startup()
    void loadCheckRpaDB(); ///< may throw -- called from startup()
    void loadCheckTxNumsDRAAndBlkInfo(); ///< may throw -- called from startup()
    void loadCheckTxHash2TxNumMgr(); ///< may throw -- called from startup()
    void loadCheckEarliestUndo(); ///< may throw -- called from startup()
    void checkUpgradeDBVersion(); ///< may throw -- called from startup()

    // Called from startup() to warn the user there was an unclean shutdown detected and attempt to undo the last 6 blocks
    void uncleanShutdownDetectedUndoSomeBlocks();

    std::optional<Header> headerForHeight_nolock(BlockHeight height, QString *errMsg = nullptr) const;
    std::vector<Header> headersFromHeight_nolock_nocheck(BlockHeight height, unsigned count, QString *errMsg = nullptr) const;

    /// thread-safe helper that returns hashed headers starting from start up until count (hashes are in bitcoin memory order)
    std::vector<QByteArray> merkleCacheHelperFunc(unsigned start, unsigned count, QString *err);

    /// Called from startup. Opens and/or creates the DB and sets up all column families, etc.
    /// Safe to call multiple times at the very beginning of startup but not entirely safe to call
    /// after startup has commenced to phases where it starts to populate some Storage::Pvt structures.
    /// Will throw if it's called in such a context (defensive programming).
    /// NOTE: If bulkLoad is true, the existing DB will be *completely deleted*, so do not use this flag lightly.
    ///       Currently used by `checkFulc1xUpgradeDB()`.
    void openOrCreateDB(bool bulkLoad = false);
    /// Called from cleanup. Does some flushing and gently closes all open column families and closes the DB.
    void gentlyCloseDB();

    /// Only does something if options->compactDBs is true (iff --compact-dbs specified on CLI)
    void compactAllDBs();

    // Called by heightForTxNum which calls this with the blockInfo lock held
    std::optional<unsigned> heightForTxNum_nolock(TxNum) const;

    /// Writes to the RPA table. Called from addBlock()
    void addRpaDataForHeight_nolock(rocksdb::WriteBatch &batch, BlockHeight height, const BlockHash &blockHash,
                                    const QByteArray &serializedRpaPrefixTable);
};

Q_DECLARE_OPERATORS_FOR_FLAGS(Storage::SaveSpec)

/**

Data model for Fulcrum:  (120 column editor width recommended here)

Notes: Everything is endian-safe and the database data should be cross-platform safe.

RocksDB: "meta" √
  Key: "dirty" Value: if present and value is single byte 0x01, database is in an inconsistent state
  Key: "rpa_needs_full_check" - Value: single byte 0x01 or 0x00
  Key: "meta" - Serialize struct Meta. Purpose: metadata and sanity checks (see Storage.cpp)

RocksDB: "headers" √
  Purpose:  Data store for headers.
  Key: Bucket number (VarIntBE encoding)
  Data layout:  Each header is 80 bytes and they are laid out 1 after the other in buckets of size 8. See
                DBRecordArray.cpp for how this data layout works.

RocksDB: "txnum2txhash" √
  Purpose:  Mapping of TxNum -> TxId(hash)
  Key: Bucket number (VarIntBE encoding)
  Data layout: Each TxHash is 32 bytes and the hashes are laid out one after another in buckets of size 16.
               See DBRecordArray.cpp.
  Purpose: Maps a "txnum" to its 32-byte txid. Each tx on the blockchain has a monotonically increasing txnum based on
           where it appeared on the blockchain. Block 0, tx 0 has "txnum" 0, up until the last tx N in block 0, which
           has "txnum" N. Tx 0 in block 1 then follows with "txnum" N+1, and so on.

RocksDB: "blkinfo" √
  Purpose:  Allow for undoing on reorg and store some metadata for each block
  Key:  block_height (serialized uint32 of the height in question, big endian) -> values:  txNum0, nTx

  Discussion:  Undoing involves going to the height to undo, getting the list of scripthashes, then hitting the
    scripthash_history table (and other scripthash related tables) for each one touched and removing the history entry
    for this block.  TODO: Finish this section...

RocksDB: "undo" √
  We store max 10-1000 of these or so for undoing on reorg
  Key: block_height (uint32, big endian) (see Storage.cpp)
  Value: a serialized structure that captures the undo info (see struct UnfoInfo in Storage.cpp).. such as
         scripthashes, txo outs, txo ins (spends), etc.  The idea is to be able to roll back the utxoset to the state
         it had before this block occurred, as well as roll back the scripthash history and the txids

RocksDB: "scripthash_history" √
  Purpose: the place where the history is stored for eg scripthash_status and get_history
  Key: scripthash_raw_bytes (32 bytes)
  Value: An ordered list of unique txNums: 6-byte txNums (txNum [uint48] , ... ), for all tx's spending from or to
         a scripthash.

RocksDB: "utxoset" √
  Purpose: Store unspent coins to be able to track scripthash history properly.
  Key: "prevoutHash+outN (see struct TXO) (34 or 35 bytes)
  Value:  8-byte amount , 32-byte hashX .. see struct TXOInfo.

RocksDB: "scripthash_unspent" √
  Key: scripthash_raw_bytes + serialized CompactTXO (big endian) (41 bytes)
  Value: 8-byte amount field (64-bit signed integer), plus optional tokenData (prefixed by 0xef)

  Comments: It turns out scanning by prefix over a table is blazingly fast in rocksdb, so we can easily do listunspent
    using this scheme. I tried a read-modify-write approach (keying off just HashX) and it was painfully slow on synch.
    This is much faster to synch.

RocksDB: "txhash2txnum" √
  Key: The last 6 bytes of the txhash in question (txhash bytes being in big endian byte order, i.e. JSON byte order).
  Value: One or more serialized VarInts. Each VarInt represents a "TxNum" (which tells us where the actual hash lives
         in the txnum2txhash table).

  Comments: This table is basically a hash table of txhash -> txNum and it allows us to answer questions such as whether
    a particular tx exists in the blockchain, and if so, which block it was confirmed in.  Used by some of the newer
    RPCs. Note that to save space the keys of our hash table are just the last 6 bytes of the txhash, which is fine
    since collisions will be relatively rare for quite some time in the future. If there is a collision then simply
    there will be more than 1 VarInt(TxNum) in that particular bucket, and we have to check each txNum in the bucket
    for that key in series versus the txnum2txhash table. The performance penalty for this is extremely small since the
    txnum2txhash is extremely fast to query given a txNum.

RocksDB: "rpa" √
  Purpose: Store tx indices referenced by prefix in the Rpa::PrefixTable structure for allowing for reusable address
           queries.
  Key: 32-bit height (big endian byte order)
  Value: A 4-byte "short blockHash" followed by the compressed serialized Rpa::PrefixTable for this block height.

  Comments: The Rpa::PrefixTable stores 24-bit txIdx values in a table containing 65536 (possibly empty) rows for
    supporting up to 16-bit integer prefixes. See Rpa.h.

---

A note about ACID: (atomic, consistent, isolated, durable)

Abrupt program termination is ok (becasue rocksdb uses journaling internally), so long as we didn't experience a
complete OS crash or abrupt power off. In order to guard against OS crashes, one would have to enable rocksdb synch
flushing on writes, which degrades performance. Instead, we accept rocksdb guarantees that data can be rolled-back
to a consistent previous state, even on corrupted WAL file, which means so long as we stick to using a single
WriteBatch for all column families when updating the DB, we will be fine.

*/
