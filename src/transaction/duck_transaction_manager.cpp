#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "duckdb/logging/log_manager.hpp"

#include "duckdb/main/client_data.hpp"

#include "duckdb/catalog/catalog_set.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/dependency_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/transaction/commit_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/transaction_data.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckdb/main/settings/storage.hpp"
#include "duckdb/main/settings/debug.hpp"
#include "duckdb/storage/checkpoint/checkpoint_options.hpp"
#include "duckdb/storage/write_ahead_log.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/executor.hpp"

namespace duckdb {

static ErrorData BuildAutocheckpointError(AttachedDatabase &db, const std::exception &ex) {
	ErrorData original(ex);
	string recovery = db.IsInitialDatabase() ? "Reopen the database instance to recover."
	                                         : "Detach and reattach the database to recover.";
	string msg = StringUtil::Format("Transaction COMMIT succeeded and is durable, but the autocheckpoint failed. %s %s",
	                                recovery, original.RawMessage());
	return ErrorData(original.Type(), msg);
}

void DuckCleanupInfo::Cleanup() {
	for (auto &transaction : transactions) {
		if (transaction->awaiting_cleanup) {
			transaction->Cleanup(lowest_visibility_bound);
			transaction->awaiting_cleanup = false;
		}
	}
}

bool DuckCleanupInfo::ScheduleCleanup() noexcept {
	return !transactions.empty();
}

DuckTransactionManager::DuckTransactionManager(AttachedDatabase &db) : TransactionManager(db) {
	// the first timestamp a real transaction can draw: one past the bootstrap stamp, which is also
	// the bound the system transaction reads at
	current_start_timestamp = SYSTEM_TRANSACTION_TIMESTAMP + 1;
	lowest_remaining_start = current_start_timestamp;
	last_commit = SYSTEM_TRANSACTION_TIMESTAMP;
	// transaction ID starts very high:
	// it should be much higher than the current start timestamp
	// if transaction_id < start_timestamp for any set of active transactions
	// uncommitted data could be read by
	current_transaction_id = TRANSACTION_ID_START;
	lowest_visibility_bound = VisibilityBound::IncludingUncommitted();
	active_checkpoint = 0;
	if (!db.GetCatalog().IsDuckCatalog()) {
		// Specifically the StorageManager of the DuckCatalog is relied on, with `db.GetStorageManager`
		throw InternalException("DuckTransactionManager should only be created together with a DuckCatalog");
	}
}

DuckTransactionManager::~DuckTransactionManager() {
	D_ASSERT(!HasUnsyncedCommits());
}

DuckTransactionManager &DuckTransactionManager::Get(AttachedDatabase &db) {
	auto &transaction_manager = TransactionManager::Get(db);
	if (!transaction_manager.IsDuckTransactionManager()) {
		throw InternalException("Calling DuckTransactionManager::Get on non-DuckDB transaction manager");
	}
	return reinterpret_cast<DuckTransactionManager &>(transaction_manager);
}

Transaction &DuckTransactionManager::StartTransaction(Context &context, MetaTransaction &meta_transaction) {
	// obtain the transaction lock during this function
	unique_lock<mutex> start_lock(start_transaction_lock, std::defer_lock);
	if (!meta_transaction.IsReadOnly()) {
		start_lock.lock();
	}
	lock_guard<mutex> lock(transaction_lock);
	if (current_start_timestamp >= TRANSACTION_ID_START) { // LCOV_EXCL_START
		throw InternalException("Cannot start more transactions, ran out of "
		                        "transaction identifiers!");
	} // LCOV_EXCL_STOP

	// obtain the start time and transaction ID of this transaction
	transaction_t start_time = current_start_timestamp++;
	transaction_t transaction_id = current_transaction_id++;
	// snapshots must not observe commits that are not yet durable, nor a newer catalog version
	auto durable = GetDurableSnapshot();
	// the transaction sees its own writes, and every durable commit before its start time
	SnapshotView view(transaction_id,
	                  VisibilityBound::Min(VisibilityBound::Before(start_time), durable.visibility_bound));
	auto catalog_version = MinValue<idx_t>(last_committed_version, durable.catalog_version);
	if (active_transactions.empty()) {
		lowest_visibility_bound = view.visibility_bound;
	} else {
		// new unsynced commits get commit_id > prior start_times and durable_bound only advances,
		// so visibility_bound is non-decreasing across active_transactions
		D_ASSERT(active_transactions.back()->start_time < start_time);
		D_ASSERT(VisibilityBound::Min(active_transactions.back()->view.visibility_bound, view.visibility_bound) ==
		         active_transactions.back()->view.visibility_bound);
	}

	// create the actual transaction
	auto transaction = make_uniq<DuckTransaction>(*this, context, start_time, view, catalog_version);
	auto &transaction_ref = *transaction;

	// store it in the set of active transactions
	active_transactions.push_back(std::move(transaction));
	return transaction_ref;
}

void DuckTransactionManager::SetActiveCheckpoint(idx_t checkpoint_id) {
	// called under the commit lock: a commit's flush and its commit or revert are entirely before or after this
	active_checkpoint = checkpoint_id;
}

void DuckTransactionManager::ResetActiveCheckpoint(bool checkpoint_succeeded) {
	vector<shared_ptr<DataTable>> dropped;
	{
		lock_guard<mutex> guard(deferred_tables_lock);
		active_checkpoint = 0;
		dropped = std::move(deferred_tables);
		deferred_tables.clear();
	}
	if (!checkpoint_succeeded || dropped.empty()) {
		// a failed checkpoint invalidates the database: the WAL replays the drops when it is opened again
		return;
	}
	// the checkpoint no longer writes them: the next checkpoint frees the blocks
	CommitDropState drop_state(&db.GetStorageManager().GetBlockManager());
	drop_state.FreeTables(dropped);
	drop_state.FinalizeCommit();
}

bool DuckTransactionManager::DeferDroppedTables(const vector<shared_ptr<DataTable>> &tables) {
	lock_guard<mutex> guard(deferred_tables_lock);
	if (active_checkpoint == 0) {
		return false;
	}
	// the checkpoint started before the drops committed: its catalog still has the tables
	deferred_tables.insert(deferred_tables.end(), tables.begin(), tables.end());
	return true;
}

void DuckTransactionManager::GetStartTimes(transaction_t &next_start, transaction_t &lowest_active_start) {
	lock_guard<mutex> t_lock(transaction_lock);
	next_start = current_start_timestamp;
	lowest_active_start = LowestActiveStart();
	// a cleanup that has not run counts as a transaction older than all others: it comes before any reuse
	lock_guard<mutex> q_lock(cleanup_queue_lock);
	if (!cleanup_queue.empty()) {
		lowest_active_start = 0;
	}
}

transaction_t DuckTransactionManager::LowestActiveStart() {
	// active_transactions is ordered by start_time, so the first non-checkpoint entry has the minimum
	for (auto &transaction : active_transactions) {
		if (transaction->IsCheckpointTransaction()) {
			// reads nothing that its own header frees
			continue;
		}
		return transaction->start_time;
	}
	return current_start_timestamp;
}

void DuckTransactionManager::ReuseFreedBlocks(transaction_t lowest_start) noexcept {
	if (!db.HasStorageManager()) {
		return;
	}
	try {
		// transactions that started since then started later: the true lowest start is not below this
		db.GetStorageManager().GetBlockManager().ReuseFreedBlocks(lowest_start);
	} catch (std::exception &ex) {
		// e.g. the file could not be trimmed: a rollback, which destructors run, must not throw
		DUCKDB_LOG_WARNING(db.GetDatabase(), "Failed to release freed blocks of database %s for reuse: %s",
		                   db.GetName(), ErrorData(ex).RawMessage());
	}
}

DuckTransactionManager::CheckpointDecision::CheckpointDecision(string reason_p)
    : can_checkpoint(false), reason(std::move(reason_p)) {
}

DuckTransactionManager::CheckpointDecision::CheckpointDecision(CheckpointType type) : can_checkpoint(true), type(type) {
}

DuckTransactionManager::CheckpointDecision::~CheckpointDecision() {
}

bool DuckTransactionManager::HasOtherTransactions(DuckTransaction &transaction) {
	for (auto &active_transaction : active_transactions) {
		if (!RefersToSameObject(*active_transaction, transaction)) {
			return true;
		}
	}
	return false;
}

DuckTransactionManager::CheckpointDecision
DuckTransactionManager::CanCheckpoint(DuckTransaction &transaction, StorageLockKey &lock,
                                      const UndoBufferProperties &undo_properties) {
	if (db.IsSystem()) {
		return CheckpointDecision("system transaction");
	}
	if (transaction.IsReadOnly()) {
		return CheckpointDecision("transaction is read-only");
	}
	auto &storage_manager = db.GetStorageManager();
	if (!storage_manager.IsLoaded()) {
		return CheckpointDecision("cannot checkpoint while loading");
	}
	if (!transaction.AutomaticCheckpoint(db, undo_properties)) {
		return CheckpointDecision("no reason to automatically checkpoint");
	}
	if (Settings::Get<DebugSkipCheckpointOnCommitSetting>(db.GetDatabase())) {
		return CheckpointDecision("checkpointing on commit disabled through configuration");
	}
	// try to lock the checkpoint lock
	lock = transaction.TryGetCheckpointLock();
	if (!lock) {
		return CheckpointDecision("Failed to obtain checkpoint lock - another thread is writing/checkpointing or "
		                          "another read transaction relies on data that is not yet committed");
	}
	return CheckpointDecision(CheckpointType::FULL_CHECKPOINT);
}

DuckTransactionManager::CheckpointDecision
DuckTransactionManager::GetCheckpointType(DuckTransaction &transaction, const UndoBufferProperties &undo_properties) {
	auto &storage_manager = db.GetStorageManager();
	auto checkpoint_type = CheckpointType::FULL_CHECKPOINT;
	bool has_other_transactions = HasOtherTransactions(transaction);
	if (has_other_transactions) {
		if (undo_properties.has_updates || undo_properties.has_dropped_entries) {
			// if we have made updates/catalog changes in this transaction we cannot checkpoint
			// in the presence of other transactions
			static constexpr idx_t MAX_REPORTED_TRANSACTIONS = 8;
			string other_transactions;
			idx_t reported = 0;
			for (auto &active_transaction : active_transactions) {
				if (RefersToSameObject(*active_transaction, transaction)) {
					continue;
				}
				if (reported == MAX_REPORTED_TRANSACTIONS) {
					D_ASSERT(active_transactions.size() > reported + 1);
					idx_t remaining = active_transactions.size() - 1 - reported;
					other_transactions += ", ... (" + to_string(remaining) + " more)";
					break;
				}
				if (!other_transactions.empty()) {
					other_transactions += ", ";
				}
				other_transactions += "[" + to_string(active_transaction->GetTransactionId()) + "]";
				reported++;
			}
			if (!other_transactions.empty()) {
				// there are other transactions!
				// these active transactions might need data from BEFORE this transaction
				// we might need to change our strategy here based on what changes THIS transaction has made
				if (undo_properties.has_dropped_entries) {
					// this transaction has changed the catalog - we cannot checkpoint
					return CheckpointDecision(
					    "Transaction has dropped catalog entries and there are other transactions "
					    "active\nActive transactions: " +
					    other_transactions);
				}
				// this transaction has performed updates - we cannot checkpoint
				return CheckpointDecision(
				    "Transaction has performed updates and there are other transactions active\nActive transactions: " +
				    other_transactions);
			}
		}
		// otherwise - we need to do a concurrent checkpoint
		checkpoint_type = CheckpointType::CONCURRENT_CHECKPOINT;
	}
	if (storage_manager.InMemory() && !storage_manager.CompressionIsEnabled()) {
		if (checkpoint_type == CheckpointType::CONCURRENT_CHECKPOINT) {
			return CheckpointDecision("Cannot vacuum, and compression is disabled for in-memory table");
		}
		return CheckpointDecision(CheckpointType::VACUUM_ONLY);
	}
	return CheckpointDecision(checkpoint_type);
}

void DuckTransactionManager::Checkpoint(ClientContext &context, bool force) {
	if (ValidChecker::IsInvalidated(db)) {
		throw IOException("%s", ValidChecker::InvalidatedMessage(db));
	}
	auto &storage_manager = db.GetStorageManager();
	auto current = Transaction::TryGet(context, db);
	if (current) {
		if (force) {
			throw TransactionException(
			    "Cannot FORCE CHECKPOINT: the current transaction has been started for this database");
		} else {
			auto &duck_transaction = current->Cast<DuckTransaction>();
			if (duck_transaction.ChangesMade()) {
				throw TransactionException("Cannot CHECKPOINT: the current transaction has transaction local changes");
			}
		}
	}

	StorageLockKey lock;
	if (!force) {
		// not a force checkpoint
		// try to get the checkpoint lock
		lock = checkpoint_lock.TryGetExclusiveLock();
		if (!lock) {
			// we could not manage to get the lock - cancel
			throw TransactionException("Cannot CHECKPOINT: there are other write transactions active. Try using FORCE "
			                           "CHECKPOINT to wait until all active transactions are finished");
		}

	} else {
		// force checkpoint - wait to get an exclusive lock
		// grab the start_transaction_lock to prevent new transactions from starting
		lock_guard<mutex> start_lock(start_transaction_lock);
		// wait until any active transactions are finished
		while (!lock) {
			context.FastInterruptCheck();
			lock = checkpoint_lock.TryGetExclusiveLock();
		}
	}
	CheckpointOptions options;
	if (GetLastCommit() >= LowestVisibilityBound()) {
		// we cannot do a full checkpoint if any transaction needs to read old data
		options.type = CheckpointType::CONCURRENT_CHECKPOINT;
	}

	storage_manager.CreateCheckpoint(context, options, &context);
}

StorageLockKey DuckTransactionManager::SharedCheckpointLock() {
	return checkpoint_lock.GetSharedLock();
}

StorageLockKey DuckTransactionManager::TryUpgradeCheckpointLock(StorageLockKey &lock) {
	return checkpoint_lock.TryUpgradeCheckpointLock(lock);
}

StorageLockKey DuckTransactionManager::TryGetCheckpointLock() {
	return checkpoint_lock.TryGetExclusiveLock();
}

StorageLockKey DuckTransactionManager::SharedVacuumLock() {
	return vacuum_lock.GetSharedLock();
}

StorageLockKey DuckTransactionManager::TryGetVacuumLock() {
	return vacuum_lock.TryGetExclusiveLock();
}

transaction_t DuckTransactionManager::GetCommitTimestamp() {
	return current_start_timestamp++;
}

bool DuckTransactionManager::HasUnsyncedCommits() {
	D_ASSERT(bool(unsynced_head) == bool(unsynced_tail));
	return bool(unsynced_head);
}

void DuckTransactionManager::AddUnsyncedCommit(DuckTransaction &transaction) noexcept {
	D_ASSERT(transaction.wal_sync_offset != 0 && !transaction.prev_unsynced && !transaction.next_unsynced);
	D_ASSERT(!unsynced_tail || (unsynced_tail->commit_id < transaction.commit_id &&
	                            unsynced_tail->wal_sync_offset < transaction.wal_sync_offset));
	transaction.prev_unsynced = unsynced_tail;
	if (unsynced_tail) {
		unsynced_tail->next_unsynced = &transaction;
	} else {
		unsynced_head = &transaction;
	}
	unsynced_tail = &transaction;
}

void DuckTransactionManager::RemoveUnsyncedCommit(DuckTransaction &transaction) noexcept {
	D_ASSERT(transaction.wal_sync_offset != 0);
	if (transaction.prev_unsynced) {
		transaction.prev_unsynced->next_unsynced = transaction.next_unsynced;
	} else {
		D_ASSERT(unsynced_head.get() == &transaction);
		unsynced_head = transaction.next_unsynced;
	}
	if (transaction.next_unsynced) {
		transaction.next_unsynced->prev_unsynced = transaction.prev_unsynced;
	} else {
		D_ASSERT(unsynced_tail.get() == &transaction);
		unsynced_tail = transaction.prev_unsynced;
	}
	transaction.prev_unsynced = nullptr;
	transaction.next_unsynced = nullptr;
	transaction.wal_sync_offset = 0;
}

DuckTransactionManager::DurableSnapshot DuckTransactionManager::GetDurableSnapshot() {
	DurableSnapshot durable;
	if (!unsynced_tail || unsynced_tail->commit_id < durable_bound) {
		return durable;
	}
	// Linked in commit_id order, so the first entry >= durable_bound is the earliest not yet durable
	for (auto tx = unsynced_head; tx; tx = tx->next_unsynced) {
		if (tx->commit_id >= durable_bound) {
			durable.visibility_bound = VisibilityBound::Before(tx->commit_id);
			durable.catalog_version = tx->catalog_version_before_commit;
			break;
		}
	}
	return durable;
}

void DuckTransactionManager::WaitForDurability() {
	unique_lock<mutex> guard(transaction_lock);
	durability_cv.wait(guard, [&]() { return !HasUnsyncedCommits(); });
}

void DuckTransactionManager::CleanupTransactions() {
	unique_lock<mutex> c_lock(cleanup_lock);
	// read before the cleanups run: every cleanup that this start time allows is queued by now
	transaction_t lowest_start = lowest_remaining_start;
	while (true) {
		DuckCleanupInfo *top_cleanup_info = nullptr;
		{
			lock_guard<mutex> q_lock(cleanup_queue_lock);
			if (cleanup_queue.empty()) {
				// all transactions have been cleaned up - done
				break;
			}
			top_cleanup_info = cleanup_queue.front().get();
		}
		try {
			top_cleanup_info->Cleanup();
		} catch (FatalException &) {
			throw;
		} catch (std::exception &) {
			return;
		}
		{
			lock_guard<mutex> q_lock(cleanup_queue_lock);
			cleanup_queue.pop();
		}
	}
	// after the cleanups, so that none of them reads a reused block, and outside the lock: it can trim the file
	c_lock.unlock();
	ReuseFreedBlocks(lowest_start);
}

ErrorData DuckTransactionManager::CommitTransaction(ClientContext &context, Transaction &transaction_p) {
	// The commit is no work of the query that issued it, so its task executors stay off that query's driver
	Executor::TaskScope no_query_task(nullptr);
	auto &transaction = transaction_p.Cast<DuckTransaction>();
	// flush the transaction-local blocks of bulk appends before taking any commit locks (see PreFlushOptimisticBlocks)
	ErrorData error = transaction.PreFlushOptimisticBlocks(context, db);
	unique_lock<mutex> t_lock(transaction_lock);
	if (!db.IsSystem() && !db.IsTemporary()) {
		if (transaction.ChangesMade()) {
			if (transaction.IsReadOnly()) {
				throw InternalException("Attempting to commit a transaction that is read-only but has made changes - "
				                        "this should not be possible");
			}
		}
	}

	// check if we can checkpoint
	StorageLockKey lock;
	auto undo_properties = transaction.GetUndoProperties();
	auto checkpoint_decision = CanCheckpoint(transaction, lock, undo_properties);
	// orders this commit's append and commit or revert against checkpoints; read-only transactions commit without it
	unique_lock<mutex> held_commit_lock;
	unique_ptr<StorageCommitState> commit_state;
	optional_ptr<WriteAheadLog> commit_wal;
	bool skip_wal_write_due_to_checkpoint = false;
	bool wal_written = false;
	if (checkpoint_decision.can_checkpoint) {
		// we can perform an automatic checkpoint
		// we have two options:
		// either we write to the WAL, in which case we can perform concurrent commits while running
		// OR we skip writing to the WAL, in which case we cannot perform concurrent commits
		// the reason for this is that if we don't write this transactions' changes to the WAL
		// any failure during checkpoint will cause this transactions' changes to be lost,
		// while later concurrent commits will not be
		// this can cause undefined state, as those commits were made assuming this one was already committed
		// we must write the WAL if an unbound index has buffered replays: the checkpoint may be skipped
		if (undo_properties.estimated_size >= Settings::Get<AutoCheckpointSkipWalThresholdSetting>(context) &&
		    !db.GetStorageManager().HasBufferedIndexReplays()) {
			skip_wal_write_due_to_checkpoint = true;
		}
	}
	bool has_changes = !error.HasError() && transaction.ChangesMade() && db.HasStorageManager();
	bool should_write_to_wal = has_changes && transaction.ShouldWriteToWAL(db);
	if (has_changes) {
		// appending the local storage and writing the WAL can take long: other transactions run meanwhile
		// the appended rows stay invisible until the commit below
		// note: if we are checkpointing, we have already made certain decisions (e.g. the CheckpointType)
		t_lock.unlock();
		// grab the commit lock and hold it until the entire commit is finished
		held_commit_lock = db.GetStorageManager().GetCommitLock();
		// a commit that failed while we waited for the commit lock may have invalidated the database
		error = db.InvalidationError("commit");

		if (!error.HasError()) {
			error = transaction.AppendLocalStorage(context, db, commit_state);
			if (!error.HasError() && should_write_to_wal && !skip_wal_write_due_to_checkpoint) {
				// Commit the changes to the WAL.
				error = transaction.WriteToWAL(context, db, commit_state);
				wal_written = true;
			}
		}

		// after we finish writing we grab the transaction lock again
		t_lock.lock();
	}
	if (!error.HasError() && checkpoint_decision.can_checkpoint) {
		// now that we have the transaction lock again, new transactions can't start
		// figure out the checkpoint type now
		checkpoint_decision = GetCheckpointType(transaction, undo_properties);
		if (should_write_to_wal && skip_wal_write_due_to_checkpoint && !checkpoint_decision.can_checkpoint) {
			// we have not written to the WAL but we have now realized we can't checkpoint after all
			// in order to commit we need to backpedal and write to the WAL after all
			D_ASSERT(held_commit_lock.owns_lock());
			// unlock the transaction lock while we are writing to the WAL
			t_lock.unlock();
			error = transaction.WriteToWAL(context, db, commit_state);
			wal_written = true;
			t_lock.lock();
			skip_wal_write_due_to_checkpoint = false;
		}
	}
	// in-memory databases don't have a WAL - we estimate how large their changeset is based on the undo properties
	if (!db.IsSystem()) {
		auto &storage_manager = db.GetStorageManager();
		if (storage_manager.InMemory() || db.GetRecoveryMode() == RecoveryMode::NO_WAL_WRITES) {
			storage_manager.AddWALSize(undo_properties.estimated_size);
		}
	}
	// obtain a commit id for the transaction
	CommitInfo info;
	info.commit_id = GetCommitTimestamp();

	// commit the UndoBuffer of the transaction
	if (!error.HasError()) {
		if (HasOtherTransactions(transaction)) {
			info.active_transactions = ActiveTransactionState::OTHER_TRANSACTIONS;
		} else {
			info.active_transactions = ActiveTransactionState::NO_OTHER_TRANSACTIONS;
		}
		error = transaction.Commit(db, info, std::move(commit_state));
	}

	if (error.HasError()) {
		DUCKDB_LOG(context, TransactionLogType, db, "Rollback (after failed commit)", info.commit_id);

		// COMMIT not successful: ROLLBACK.
		checkpoint_decision = CheckpointDecision(error.Message());
		transaction.commit_id = 0;
		if (lock) {
			skip_wal_write_due_to_checkpoint = false;
			lock.Reset();
		}

		// Roll back outside transaction_lock. If acquired, held_commit_lock still serializes storage/index reverts.
		t_lock.unlock();
		auto rollback_error = transaction.Rollback();
		if (rollback_error.HasError()) {
			throw FatalException(
			    "Failed to rollback transaction. Cannot continue operation.\nOriginal Error: %s\nRollback Error: %s",
			    error.Message(), rollback_error.Message());
		}
		t_lock.lock();
	} else {
		DUCKDB_LOG(context, TransactionLogType, db, "Commit", info.commit_id);
		last_commit = info.commit_id;
		if (wal_written && info.wal_sync_offset > 0) {
			// published but not yet durable: the transaction stays active until the sync below. An offset
			// of 0 means nothing reached the WAL, or the commit synced under the lock already
			commit_wal = db.GetStorageManager().GetWAL();
			if (commit_wal) {
				// the catalog version is recorded before this commit's own bump below
				D_ASSERT(info.commit_id >= durable_bound);
				transaction.wal_sync_offset = info.wal_sync_offset;
				transaction.catalog_version_before_commit = last_committed_version;
				AddUnsyncedCommit(transaction);
			}
		}

		// check if catalog changes were made
		if (transaction.catalog_version >= TRANSACTION_ID_START) {
			transaction.catalog_version = ++last_committed_version;
		}
	}
	OnCommitCheckpointDecision(checkpoint_decision, transaction);

	if (!checkpoint_decision.can_checkpoint && lock) {
		// we won't checkpoint after all due to an error during commit: unlock the checkpoint lock again
		skip_wal_write_due_to_checkpoint = false;
		lock.Reset();
	}

	// commit successful: remove the transaction id from the list of active transactions
	// potentially resulting in garbage collection
	bool store_transaction = undo_properties.has_updates || info.has_index_deletes ||
	                         undo_properties.has_catalog_changes || error.HasError();

	if (!commit_wal) {
		// Remove the transaction from the list of active transactions and gather cleanup information.
		// A commit that needs a WAL sync stays active until the sync below has completed.
		QueueCleanup(RemoveTransaction(transaction, store_transaction));
	}

	// We do not need to hold the transaction lock during cleanup of transactions,
	// as they (1) have been removed, or (2) enter cleanup_info.
	t_lock.unlock();
	// if we have skipped the WAL write due to checkpoint, we keep the commit lock while checkpointing
	// this prevents any concurrent transactions from happening during this time
	if (!skip_wal_write_due_to_checkpoint && held_commit_lock.owns_lock()) {
		held_commit_lock.unlock();
	}

	if (commit_wal) {
		// make the commit durable before acknowledging it; one fsync can cover many commits
		D_ASSERT(!error.HasError());
		bool synced = false;
		try {
			commit_wal->SyncUpTo(info.wal_sync_offset);
			synced = true;
		} catch (std::exception &ex) {
			// published and no longer revertable, but not durable: invalidate. The WAL keeps the
			// bytes; whether a restart replays them is in doubt
			error = ErrorData(ex);
			db.Invalidate("syncing the WAL after a commit failed", error.RawMessage());
			// no checkpoint after a failed commit, as on the rollback path above
			checkpoint_decision = CheckpointDecision(error.Message());
			lock.Reset();
		}
		// durable, or durability has failed: now leave the list of active transactions
		t_lock.lock();
		if (synced && transaction.commit_id >= durable_bound) {
			// WAL commits serialize under commit_lock, so commit_id and wal_sync_offset increase together;
			// every commit with commit_id <= transaction.commit_id is therefore durable once SyncUpTo returns
			durable_bound = VisibilityBound::Through(transaction.commit_id);
		}
		QueueCleanup(RemoveTransaction(transaction, store_transaction));
		bool notify_others = !HasUnsyncedCommits();
		t_lock.unlock();
		if (notify_others) {
			durability_cv.notify_all();
		}
	}

	CleanupTransactions();

	if (checkpoint_decision.can_checkpoint && (undo_properties.has_updates || undo_properties.has_dropped_entries) &&
	    GetLastCommit() >= LowestVisibilityBound()) {
		// GetCheckpointType does not checkpoint while another transaction might still need the state
		// from before this commit. That check ran before the sync; transactions that started during
		// the sync are bounded below this commit and need that state too, so check again here
		D_ASSERT(!skip_wal_write_due_to_checkpoint);
		checkpoint_decision = CheckpointDecision("snapshots bounded below this commit need its pre-commit state");
		lock.Reset();
	}

	// A failed commit rolls back inline, queueing teardowns as RollbackTransaction does. Drain here too,
	// so the call that fills the queue is the one that empties it.
	DatabaseManager::Get(db.GetDatabase()).DrainPendingTeardowns();

	// now perform a checkpoint if (1) we are able to checkpoint, and (2) the WAL has reached sufficient size to
	// checkpoint
	if (checkpoint_decision.can_checkpoint) {
		if (!lock || lock.GetType() != StorageLockType::EXCLUSIVE) {
			throw InternalException("Checkpointing requires an exclusive lock to be held");
		}
		// we can unlock the transaction lock while checkpointing
		// checkpoint the database to disk
		CheckpointOptions options;
		options.action = CheckpointAction::ALWAYS_CHECKPOINT;
		options.type = checkpoint_decision.type;
		options.commit_lock = held_commit_lock.owns_lock() ? &held_commit_lock : nullptr;
		auto &storage_manager = db.GetStorageManager();
		try {
			storage_manager.CreateCheckpoint(context, options);
		} catch (std::exception &ex) {
			if (wal_written) {
				context.transaction.SetAutocheckpointError(BuildAutocheckpointError(db, ex));
			} else {
				error.Merge(ErrorData(ex));
			}
		}
	}

	return error;
}

void DuckTransactionManager::RollbackTransaction(ClientContext &, Transaction &transaction_p) {
	auto &transaction = transaction_p.Cast<DuckTransaction>();

	DUCKDB_LOG(db.GetDatabase(), TransactionLogType, db, "Rollback", transaction.GetTransactionId());

	// Roll back outside transaction_lock so concurrent transactions are not stalled; writers touching unreverted
	// rows or catalog entries may still see normal optimistic write-write conflicts until rollback finishes.
	ErrorData error = transaction.Rollback();

	{
		// Remove the transaction from the list of active transactions and gather cleanup information.
		lock_guard<mutex> t_lock(transaction_lock);
		QueueCleanup(RemoveTransaction(transaction, transaction.ChangesMade()));
	}

	CleanupTransactions();

	// Run external-resource teardowns the rollback queued (see RollbackState): they execute SQL, so
	// they can only run here, after rollback finishes and the transaction is removed.
	DatabaseManager::Get(db.GetDatabase()).DrainPendingTeardowns();

	if (error.HasError()) {
		throw FatalException("Failed to rollback transaction. Cannot continue operation.\nError: %s", error.Message());
	}
}

static idx_t CountSweepableTransactions(const vector<unique_ptr<DuckTransaction>> &recently_committed_transactions,
                                        VisibilityBound bound) noexcept {
	if (recently_committed_transactions.empty() || recently_committed_transactions.front()->commit_id >= bound) {
		return 0;
	}
	if (recently_committed_transactions.back()->commit_id < bound) {
		return recently_committed_transactions.size();
	}
	auto it = std::lower_bound(
	    recently_committed_transactions.begin(), recently_committed_transactions.end(), bound,
	    [](const unique_ptr<DuckTransaction> &entry, VisibilityBound b) { return entry->commit_id < b; });
	return static_cast<idx_t>(it - recently_committed_transactions.begin());
}

unique_ptr<DuckCleanupInfo> DuckTransactionManager::RemoveTransaction(DuckTransaction &transaction,
                                                                      bool store_transaction) {
	// Compute the new lowest visibility bound and exact cleanup size before allocating or mutating anything,
	// so that an allocation failure leaves the transaction lists untouched.
	auto it = std::lower_bound(active_transactions.begin(), active_transactions.end(), transaction.start_time,
	                           [](const unique_ptr<DuckTransaction> &entry, transaction_t start_time) {
		                           return entry->start_time < start_time;
	                           });
	if (it == active_transactions.end() || it->get() != &transaction) {
		throw InternalException("RemoveTransaction called on a transaction that is not active");
	}
	idx_t t_index = static_cast<idx_t>(it - active_transactions.begin());

	auto new_lowest_visibility_bound = VisibilityBound::AllCommitted();
	if (active_transactions.size() > 1) {
		new_lowest_visibility_bound = active_transactions[t_index == 0 ? 1 : 0]->view.visibility_bound;
	}

	bool store_committed = store_transaction && transaction.commit_id != 0;
	idx_t cleanup_count = CountSweepableTransactions(recently_committed_transactions, new_lowest_visibility_bound);
	if (store_committed) {
		if (transaction.commit_id < new_lowest_visibility_bound) {
			cleanup_count++;
		}
		if (recently_committed_transactions.size() == recently_committed_transactions.capacity()) {
			recently_committed_transactions.reserve(
			    MaxValue<idx_t>(recently_committed_transactions.capacity() * 2, 16));
		}
	} else if (store_transaction || transaction.ChangesMade()) {
		cleanup_count++;
	}

	unique_ptr<DuckCleanupInfo> cleanup_info;
	if (cleanup_count > 0) {
		cleanup_info = make_uniq<DuckCleanupInfo>();
		cleanup_info->lowest_visibility_bound = new_lowest_visibility_bound;
		cleanup_info->transactions.reserve(cleanup_count);
	}

	// Nothing below this point may allocate: all required capacity has been reserved above.
	lowest_visibility_bound = new_lowest_visibility_bound;
	if (transaction.wal_sync_offset != 0) {
		RemoveUnsyncedCommit(transaction);
	}

	// Decide if we need to store the transaction, or if we can schedule it for cleanup.
	auto current_transaction = std::move(active_transactions[t_index]);
	if (store_committed) {
		// The transaction was committed and made changes we need to keep around.
		// Add it to recently_committed_transactions, which is ordered on commit_id.
		// Commits that awaited a WAL sync leave the active set in the order their threads wake up, so
		// the position is not necessarily the end.
		D_ASSERT(recently_committed_transactions.size() < recently_committed_transactions.capacity());
		if (recently_committed_transactions.empty() ||
		    recently_committed_transactions.back()->commit_id < transaction.commit_id) {
			recently_committed_transactions.push_back(std::move(current_transaction));
		} else {
			auto position = std::upper_bound(recently_committed_transactions.begin(),
			                                 recently_committed_transactions.end(), transaction.commit_id,
			                                 [](transaction_t commit_id, const unique_ptr<DuckTransaction> &entry) {
				                                 return commit_id < entry->commit_id;
			                                 });
			recently_committed_transactions.insert(position, std::move(current_transaction));
		}
	} else if (store_transaction) {
		// The transaction was aborted.
		D_ASSERT(cleanup_info && cleanup_info->transactions.size() < cleanup_info->transactions.capacity());
		cleanup_info->transactions.push_back(std::move(current_transaction));
	} else if (transaction.ChangesMade()) {
		// We do not need to store the transaction, directly schedule it for cleanup.
		D_ASSERT(cleanup_info && cleanup_info->transactions.size() < cleanup_info->transactions.capacity());
		current_transaction->awaiting_cleanup = true;
		cleanup_info->transactions.push_back(std::move(current_transaction));
	}

	// Remove the transaction from the list of active transactions.
	active_transactions.unsafe_erase_at(t_index);

	// Move the committed transactions that no snapshot can still see to the cleanup info.
	if (cleanup_info) {
		SweepCommittedTransactions(*cleanup_info);
	} else {
		D_ASSERT(recently_committed_transactions.empty() ||
		         recently_committed_transactions.front()->commit_id >= new_lowest_visibility_bound);
	}

	return cleanup_info;
}

void DuckTransactionManager::SweepCommittedTransactions(DuckCleanupInfo &cleanup_info) noexcept {
#ifdef DEBUG
	// the early break below relies on this order
	for (idx_t k = 1; k < recently_committed_transactions.size(); k++) {
		D_ASSERT(recently_committed_transactions[k - 1]->commit_id < recently_committed_transactions[k]->commit_id);
	}
#endif
	idx_t i = 0;
	for (; i < recently_committed_transactions.size(); i++) {
		D_ASSERT(recently_committed_transactions[i]);
		if (recently_committed_transactions[i]->commit_id >= cleanup_info.lowest_visibility_bound) {
			// recently_committed_transactions is ordered on commit_id.
			// Thus, if the current commit_id is greater than
			// lowest_visibility_bound, any subsequent commit IDs are also greater.
			break;
		}

		D_ASSERT(cleanup_info.transactions.size() < cleanup_info.transactions.capacity());
		recently_committed_transactions[i]->awaiting_cleanup = true;
		cleanup_info.transactions.push_back(std::move(recently_committed_transactions[i]));
	}

	if (i > 0) {
		// We moved these transactions to the list of transactions awaiting GC.
		auto start = recently_committed_transactions.begin();
		auto end = recently_committed_transactions.begin() + static_cast<int64_t>(i);
		recently_committed_transactions.erase(start, end);
	}
}

void DuckTransactionManager::QueueCleanup(unique_ptr<DuckCleanupInfo> cleanup_info) {
	if (cleanup_info && cleanup_info->ScheduleCleanup()) {
		lock_guard<mutex> q_lock(cleanup_queue_lock);
		cleanup_queue.emplace(std::move(cleanup_info));
	}
	// under the transaction lock, and only after the cleanup that this start time allows is queued
	lowest_remaining_start = LowestActiveStart();
}

idx_t DuckTransactionManager::GetCatalogVersion(Transaction &transaction_p) {
	auto &transaction = transaction_p.Cast<DuckTransaction>();
	return transaction.catalog_version;
}

void DuckTransactionManager::PushCatalogEntry(Transaction &transaction_p, duckdb::CatalogEntry &entry,
                                              duckdb::data_ptr_t extra_data, duckdb::idx_t extra_data_size) {
	auto &transaction = transaction_p.Cast<DuckTransaction>();
	if (!db.IsSystem() && !db.IsTemporary() && transaction.IsReadOnly()) {
		throw InternalException("Attempting to do catalog changes on a transaction that is read-only - "
		                        "this should not be possible");
	}
	transaction.catalog_version = ++last_uncommitted_catalog_version;
	transaction.PushCatalogEntry(entry, extra_data, extra_data_size);
}

void DuckTransactionManager::PushAttach(Transaction &transaction_p, AttachedDatabase &attached_db) {
	auto &transaction = transaction_p.Cast<DuckTransaction>();
	if (!db.IsSystem()) {
		throw InternalException("Can only ATTACH in the system catalog");
	}
	transaction.catalog_version = ++last_uncommitted_catalog_version;
	transaction.PushAttach(attached_db);
}

} // namespace duckdb
