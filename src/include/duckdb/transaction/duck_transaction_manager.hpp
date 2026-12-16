//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/transaction/duck_transaction_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/transaction/transaction_manager.hpp"
#include "duckdb/storage/storage_lock.hpp"
#include "duckdb/common/enums/checkpoint_type.hpp"
#include "duckdb/common/queue.hpp"

#include <condition_variable>

namespace duckdb {
class DataTable;
class DuckTransactionManager;
class DuckTransaction;
struct UndoBufferProperties;

//! CleanupInfo collects transactions awaiting cleanup.
//! This ensures we can clean up after releasing the transaction lock.
struct DuckCleanupInfo {
	//! All transactions in a cleanup info share the same lowest_visibility_bound.
	VisibilityBound lowest_visibility_bound;
	vector<unique_ptr<DuckTransaction>> transactions;

	void Cleanup();
	bool ScheduleCleanup() noexcept;
};

//! The Transaction Manager is responsible for creating and managing
//! transactions
class DuckTransactionManager : public TransactionManager {
public:
	explicit DuckTransactionManager(AttachedDatabase &db);
	~DuckTransactionManager() override;

public:
	static DuckTransactionManager &Get(AttachedDatabase &db);

	//! Start a new transaction
	Transaction &StartTransaction(Context &context, MetaTransaction &meta_transaction) override;
	//! Commit the given transaction
	ErrorData CommitTransaction(ClientContext &context, Transaction &transaction) override;
	//! Rollback the given transaction
	void RollbackTransaction(ClientContext &context, Transaction &transaction) override;

	void Checkpoint(ClientContext &context, bool force = false) override;

	VisibilityBound LowestVisibilityBound() const {
		return lowest_visibility_bound;
	}
	transaction_t GetLastCommit() const {
		return last_commit;
	}
	//! Wait until every published commit is durable. Called under the commit lock, so no new commit can
	//! enter its sync window and the wait is bounded by the syncs in flight
	void WaitForDurability();
	optional_idx GetActiveCheckpoint() const {
		auto id = active_checkpoint.load();
		return id == 0 ? optional_idx() : optional_idx(id);
	}
	idx_t NextCheckpointId() {
		return ++next_checkpoint_id;
	}
	void SetActiveCheckpoint(idx_t checkpoint_id);
	//! Ends the checkpoint. If it succeeded, frees the tables that drops handed over to it
	void ResetActiveCheckpoint(bool checkpoint_succeeded);
	//! Hands dropped tables over to the running checkpoint, which frees them. False if none runs: the commit does
	bool DeferDroppedTables(const vector<shared_ptr<DataTable>> &tables);
	//! The next start time, and the earliest of the active transactions: the same if none, 0 if a cleanup waits
	void GetStartTimes(transaction_t &next_start, transaction_t &lowest_active_start);

	bool IsDuckTransactionManager() override {
		return true;
	}
	//! Begins the read-only checkpoint transaction on checkpoint_context, exempting it from awaiting_checkpoint_commit
	DuckTransaction &BeginCheckpointTransaction(ClientContext &checkpoint_context);
	//! Returns the pre-opened internal connection context for a WAL-skipping commit's checkpoint, if any
	optional_ptr<ClientContext> GetPreopenedCheckpointContext();
	//! Exempts checkpoint_context's read-only index bind transaction from awaiting_checkpoint_commit
	bool BindIndexesWithCheckpointExemption(const std::function<bool()> &bind_fn,
	                                        optional_ptr<ClientContext> checkpoint_context);

	//! Obtains a shared lock to the checkpoint lock
	StorageLockKey SharedCheckpointLock();
	//! Try to obtain an exclusive checkpoint lock
	StorageLockKey TryGetCheckpointLock();
	StorageLockKey TryUpgradeCheckpointLock(StorageLockKey &lock);
	StorageLockKey SharedVacuumLock();
	StorageLockKey TryGetVacuumLock();

	//! Returns the current version of the catalog (incremented whenever anything changes, not stored between restarts)
	DUCKDB_API idx_t GetCatalogVersion(Transaction &transaction);

	void PushCatalogEntry(Transaction &transaction_p, CatalogEntry &entry, data_ptr_t extra_data = nullptr,
	                      idx_t extra_data_size = 0);
	void PushAttach(Transaction &transaction_p, AttachedDatabase &db);

protected:
	struct CheckpointDecision {
		explicit CheckpointDecision(string reason_p);
		explicit CheckpointDecision(CheckpointType type);
		~CheckpointDecision();

		bool can_checkpoint;
		string reason;
		CheckpointType type;
	};

private:
	//! Generates a new commit timestamp
	transaction_t GetCommitTimestamp();
	//! Remove the given transaction from the list of active transactions and return any cleanup work.
	//! Reserves all required space before mutating the transaction lists so allocation failures leave them intact.
	unique_ptr<DuckCleanupInfo> RemoveTransaction(DuckTransaction &transaction, bool store_transaction);
	//! Move the committed transactions below the cleanup info's lowest visibility bound into it.
	//! Caller holds the transaction lock; must not allocate
	void SweepCommittedTransactions(DuckCleanupInfo &cleanup_info) noexcept;
	//! Hand a cleanup to the background cleanup thread, if it has anything to do
	void QueueCleanup(unique_ptr<DuckCleanupInfo> cleanup_info);

	//! Whether or not we can checkpoint
	CheckpointDecision CanCheckpoint(DuckTransaction &transaction, StorageLockKey &checkpoint_lock,
	                                 const UndoBufferProperties &properties);
	//! Get the checkpoint type of an automatic checkpoint
	CheckpointDecision GetCheckpointType(DuckTransaction &transaction, const UndoBufferProperties &undo_properties);

	bool HasOtherTransactions(DuckTransaction &transaction);
	void CleanupTransactions();
	//! Lets the block manager reuse the blocks that checkpoints freed before every active transaction started
	void ReuseFreedBlocks(transaction_t lowest_start) noexcept;
	//! The earliest start time of the active transactions, checkpoints aside. Caller holds the transaction lock
	transaction_t LowestActiveStart();

	//! Whether a commit that needed a WAL sync is still in its commit path, possibly inside SyncUpTo
	bool HasUnsyncedCommits();
	struct DurableSnapshot {
		//! Every commit before this bound is durable
		VisibilityBound visibility_bound = VisibilityBound::IncludingUncommitted();
		//! The catalog version that snapshot observes
		idx_t catalog_version = DConstants::INVALID_INDEX;
	};
	//! The most recent snapshot that contains only durable commits; unbounded when none is pending
	DurableSnapshot GetDurableSnapshot();

	void BeginAwaitingCheckpoint();
	void ClearAwaitingCheckpointLocked() noexcept;
	void FinishAwaitingCheckpoint(bool checkpoint_succeeded, const string &failure_reason);
	bool HasAwaitingCheckpointCommit();
	bool AnyDatabaseAwaitingCheckpointCommit();

private:
	//! The current start timestamp used by transactions
	transaction_t current_start_timestamp;
	//! The current transaction ID used by transactions
	transaction_t current_transaction_id;
	//! The lowest bound any active transaction reads at. A version preceding it is visible to
	//! every active transaction, so whatever it supersedes can be cleaned up or compacted
	atomic<VisibilityBound> lowest_visibility_bound;
	//! Guards the dropped tables that are handed over to a checkpoint
	mutex deferred_tables_lock;
	//! The dropped tables that the running checkpoint frees once it has written its header
	vector<shared_ptr<DataTable>> deferred_tables;
	//! The lowest start time of the transactions that stayed active when the last one ended, checkpoints aside
	atomic<transaction_t> lowest_remaining_start;
	//! The last commit timestamp
	atomic<transaction_t> last_commit;
	//! The currently active checkpoint, zero when none is running
	atomic<idx_t> active_checkpoint;
	//! Source of checkpoint identities
	atomic<idx_t> next_checkpoint_id = {0};
	//! Declared before transaction containers so locks outlive any DuckTransaction holding a StorageLockKey
	//! The checkpoint lock
	StorageLock checkpoint_lock;
	//! The vacuum lock - necessary to start vacuum operations
	StorageLock vacuum_lock;
	//! Set of currently running transactions
	vector<unique_ptr<DuckTransaction>> active_transactions;
	//! Set of recently committed transactions
	vector<unique_ptr<DuckTransaction>> recently_committed_transactions;
	//! The lock used for transaction operations
	mutex transaction_lock;
	//! Lock necessary to start transactions only - used by FORCE CHECKPOINT to prevent new transactions from starting
	mutex start_transaction_lock;

	//! Every commit before this bound is durable; it only ever advances. A transaction stays in
	//! active_transactions until its commit is durable, so new snapshots are bounded below commits
	//! that are not yet durable
	VisibilityBound durable_bound;
	//! Context currently starting the checkpoint's own read-only transaction (exempt from awaiting_checkpoint_commit)
	optional_ptr<Context> starting_checkpoint_context;
	//! Internal checkpoint connection opened before publishing a WAL-skipping commit and closed after the stall ends
	optional_ptr<ClientContext> preopened_checkpoint_context;
	//! True while a published WAL-skipping commit's automatic checkpoint has not yet completed; stalls new transactions
	bool awaiting_checkpoint_commit = false;
	//! Signalled (under transaction_lock) when no active transaction awaits its WAL sync or WAL-skipping checkpoint
	std::condition_variable durability_cv;

	atomic<idx_t> last_uncommitted_catalog_version = {TRANSACTION_ID_START};
	idx_t last_committed_version = 0;

	//! Only one cleanup can be active at any time.
	mutex cleanup_lock;
	//! Changes to the cleanup queue must be synchronized.
	mutex cleanup_queue_lock;
	//! Cleanups have to happen in-order.
	//! E.g., if one transaction drops a table, and another creates a table,
	//! inverting the cleanup order can result in catalog errors.
	queue<unique_ptr<DuckCleanupInfo>> cleanup_queue;

protected:
	virtual void OnCommitCheckpointDecision(const CheckpointDecision &decision, DuckTransaction &transaction) {
	}
};

} // namespace duckdb
