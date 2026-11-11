#include "duckdb/storage/sorted/sort_observation.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckdb/storage/table/data_table_info.hpp"

#include <chrono>

namespace duckdb {

uint64_t SortMaintenanceNow() {
	return NumericCast<uint64_t>(
	    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch())
	        .count());
}

struct SortObservedTable {
	weak_ptr<DataTableInfo> table;
	uint64_t version = 0;
	SortTableMetrics metrics;
};

struct SortObservedDatabase {
	weak_ptr<AttachedDatabase> database;
	SortCheckpointMetrics checkpoints;
	unordered_map<hugeint_t, SortObservedTable> tables;
};

class SortObservationCache : public ObjectCacheEntry {
public:
	static string ObjectType() {
		return "duckdb_sort_observation";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}
	static shared_ptr<SortObservationCache> Get(AttachedDatabase &db) {
		return db.GetDatabase().GetObjectCache().GetOrCreate<SortObservationCache>(ObjectType());
	}
	SortObservedDatabase &GetDatabase(AttachedDatabase &db) {
		for (auto it = databases.begin(); it != databases.end();) {
			if (it->second.database.expired()) {
				it = databases.erase(it);
			} else {
				++it;
			}
		}
		auto &result = databases[db.oid];
		result.database = db.shared_from_this();
		return result;
	}

	mutex lock;
	unordered_map<idx_t, SortObservedDatabase> databases;
};

struct SortRuleIdentity {
	hugeint_t id;
	uint64_t version;
};

static void RecordSortTable(AttachedDatabase &db, const shared_ptr<DataTableInfo> &info, const SortRuleIdentity &rule,
                            const SortTableMetrics &delta) noexcept {
	try {
		auto cache = SortObservationCache::Get(db);
		lock_guard<mutex> guard(cache->lock);
		auto &tables = cache->GetDatabase(db).tables;
		if (tables.find(rule.id) == tables.end()) {
			for (auto it = tables.begin(); it != tables.end();) {
				auto previous = it->second.table.lock();
				// A delayed transaction callback must not replace a newer rule's observation.
				if (previous && previous.get() == info.get() &&
				    it->second.metrics.attempt_start > delta.attempt_start) {
					return;
				}
				if (!previous || previous.get() == info.get()) {
					it = tables.erase(it);
				} else {
					++it;
				}
			}
		}
		auto &entry = tables[rule.id];
		if (entry.version > rule.version) {
			return;
		}
		if (entry.version != rule.version) {
			entry.metrics = SortTableMetrics();
		}
		entry.version = rule.version;
		entry.table = info;
		auto &metrics = entry.metrics;
		metrics.vacuum_tasks += delta.vacuum_tasks;
		metrics.explicit_sorts += delta.explicit_sorts;
		metrics.rows_rewritten += delta.rows_rewritten;
		metrics.maintenance_us += delta.maintenance_us;
		metrics.art_us += delta.art_us;
		metrics.wait_us += delta.wait_us;
		if (metrics.attempt_start <= delta.attempt_start) {
			metrics.attempt_start = delta.attempt_start;
			metrics.last_attempt = delta.last_attempt;
			metrics.status = delta.status;
			metrics.skip_reason = delta.skip_reason;
			metrics.last_error = delta.last_error;
		}
	} catch (...) { // NOLINT
	}
}

void SortObservation::RecordTable(DuckTableEntry &table, const TableSortRule &rule,
                                  const SortTableMetrics &delta) noexcept {
	try {
		RecordSortTable(table.catalog.GetAttached(), table.GetStorage().GetDataTableInfo(), {rule.id, rule.version},
		                delta);
	} catch (...) { // NOLINT
	}
}

struct PendingExplicitSortObservation {
	shared_ptr<AttachedDatabase> database;
	weak_ptr<DataTableInfo> table;
	optional<SortRuleIdentity> previous_rule;
	SortRuleIdentity rule;
	SortTableMetrics metrics;
};

class ExplicitSortObservationState : public ClientContextState {
public:
	unique_ptr<PendingExplicitSortObservation> pending;

	void TransactionCommit(MetaTransaction &, ClientContext &) override {
		auto entry = std::move(pending);
		if (!entry) {
			return;
		}
		auto table = entry->table.lock();
		if (table) {
			RecordSortTable(*entry->database, table, entry->rule, entry->metrics);
		}
	}

	void TransactionRollback(MetaTransaction &, ClientContext &, optional_ptr<ErrorData> error) override {
		auto entry = std::move(pending);
		if (!entry || !entry->previous_rule) {
			return;
		}
		try {
			auto table = entry->table.lock();
			if (!table) {
				return;
			}
			SortTableMetrics failed;
			failed.attempt_start = entry->metrics.attempt_start;
			failed.last_attempt = entry->metrics.last_attempt;
			failed.maintenance_us = entry->metrics.maintenance_us;
			failed.wait_us = entry->metrics.wait_us;
			failed.status = "ERROR";
			failed.last_error = "Full sort transaction failed: ";
			failed.last_error += error && error->HasError() ? error->RawMessage() : "transaction rolled back";
			RecordSortTable(*entry->database, table, *entry->previous_rule, failed);
		} catch (...) { // NOLINT
		}
	}
};

void SortObservation::QueueExplicitSort(ClientContext &context, DuckTableEntry &table,
                                        const optional<TableSortRule> &previous_rule, const TableSortRule &rule,
                                        const SortTableMetrics &metrics) noexcept {
	try {
		auto entry = make_uniq<PendingExplicitSortObservation>();
		entry->database = table.catalog.GetAttached().shared_from_this();
		entry->table = table.GetStorage().GetDataTableInfo();
		if (previous_rule) {
			entry->previous_rule = SortRuleIdentity {previous_rule->id, previous_rule->version};
		}
		entry->rule = {rule.id, rule.version};
		entry->metrics = metrics;
		auto state = context.GetContext().GetRegisteredState().GetOrCreate<ExplicitSortObservationState>(
		    "duckdb_sort_observation");
		state->pending = std::move(entry);
	} catch (...) { // NOLINT
	}
}

void SortObservation::ProgressError(AttachedDatabase &db, const TableSortRule &rule, uint64_t attempt_start,
                                    const string &error) noexcept {
	try {
		auto cache = SortObservationCache::Get(db);
		lock_guard<mutex> guard(cache->lock);
		auto &tables = cache->GetDatabase(db).tables;
		auto entry = tables.find(rule.id);
		if (entry != tables.end() && entry->second.version == rule.version &&
		    entry->second.metrics.attempt_start == attempt_start) {
			entry->second.metrics.status = "PROGRESS_ERROR";
			entry->second.metrics.last_error = error;
		}
	} catch (...) { // NOLINT
	}
}

SortTableMetrics SortObservation::ReadTable(AttachedDatabase &db, const TableSortRule &rule) {
	auto cache = SortObservationCache::Get(db);
	lock_guard<mutex> guard(cache->lock);
	auto &tables = cache->GetDatabase(db).tables;
	auto entry = tables.find(rule.id);
	if (entry == tables.end() || entry->second.version != rule.version) {
		return SortTableMetrics();
	}
	return entry->second.metrics;
}

vector<SortTableObservation> SortObservation::ReadTables(AttachedDatabase &db) {
	auto cache = SortObservationCache::Get(db);
	lock_guard<mutex> guard(cache->lock);
	vector<SortTableObservation> result;
	auto &tables = cache->GetDatabase(db).tables;
	for (auto it = tables.begin(); it != tables.end();) {
		if (it->second.table.expired()) {
			it = tables.erase(it);
		} else {
			result.push_back({it->first, it->second.version, it->second.metrics});
			++it;
		}
	}
	return result;
}

void SortObservation::RecordCheckpoint(AttachedDatabase &db, CheckpointType type, uint64_t elapsed_us, uint64_t wait_us,
                                       const string &error) noexcept {
	try {
		auto cache = SortObservationCache::Get(db);
		lock_guard<mutex> guard(cache->lock);
		auto &metrics = cache->GetDatabase(db).checkpoints;
		metrics.full_checkpoints += type == CheckpointType::FULL_CHECKPOINT;
		metrics.concurrent_checkpoints += type == CheckpointType::CONCURRENT_CHECKPOINT;
		metrics.failed_checkpoints += !error.empty();
		metrics.checkpoint_us += elapsed_us;
		metrics.wait_us += wait_us;
		metrics.last_error = error;
	} catch (...) { // NOLINT
	}
}

SortCheckpointMetrics SortObservation::ReadCheckpoint(AttachedDatabase &db) {
	auto cache = SortObservationCache::Get(db);
	lock_guard<mutex> guard(cache->lock);
	return cache->GetDatabase(db).checkpoints;
}

} // namespace duckdb
