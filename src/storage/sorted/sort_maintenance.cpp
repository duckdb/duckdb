#include "duckdb/storage/sorted/sort_maintenance.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/sorted/sort_key.hpp"
#include "duckdb/storage/sorted/vacuum_sort.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

namespace duckdb {

static constexpr idx_t SORT_VACUUM_TARGET_GROUPS = 32;

void LogSortMaintenanceError(ClientContext &context, const string &message) noexcept {
	try {
		DUCKDB_LOG_WARNING(context, "SORTED BY maintenance: " + message);
	} catch (...) { // NOLINT
	}
}

struct PendingSortProgress {
	shared_ptr<AttachedDatabase> database;
	QualifiedName table_name;
	TableSortRule rule;
	uint64_t attempt_start;
	row_t range_start;
	row_t range_end;
	vector<SortGroupProgress> groups;
};

// Only accept the exact group occupying the recorded interval in this snapshot.
static string CurrentProgressFingerprint(ClientContext &context, RowGroupSegmentTree &groups,
                                         const vector<column_t> &dependencies, const SortGroupProgress &progress,
                                         SortFingerprintState &fingerprints) {
	auto start = NumericCast<idx_t>(progress.row_start);
	auto node = groups.GetSegment(start);
	if (!node || node->GetRowStart() != start || node->GetNode().count != progress.row_count) {
		return {};
	}
	return fingerprints.Fingerprint(context, node->GetNode(), progress.row_start, dependencies);
}

class SortMaintenanceState : public ClientContextState {
public:
	vector<PendingSortProgress> pending;

	void TransactionRollback(MetaTransaction &, ClientContext &) override {
		pending.clear();
	}

	void TransactionCommit(MetaTransaction &, ClientContext &context) override {
		auto completed = std::move(pending);
		pending.clear();
		for (auto &entry : completed) {
			try {
				Flush(entry);
			} catch (std::exception &ex) {
				SortObservation::ProgressError(*entry.database, entry.rule, entry.attempt_start, ex.what());
				LogSortMaintenanceError(context, ex.what());
			} catch (...) { // NOLINT
				LogSortMaintenanceError(context, "could not persist advisory progress");
			}
		}
	}

private:
	static void Flush(PendingSortProgress &entry) {
		auto &db = *entry.database;
		if (ValidChecker::IsInvalidated(db) || ValidChecker::IsInvalidated(db.GetDatabase()) || db.IsReadOnly()) {
			return;
		}
		auto con = Connection::CreateInternal(db.GetDatabase());
		con.context->RunFunctionInTransaction([&]() {
			auto &context = *con.context;
			auto attached = DatabaseManager::Get(context).GetDatabase(context, db.GetName());
			if (!attached || attached.get() != entry.database.get()) {
				return;
			}
			MetaTransaction::Get(context).ModifyDatabase(context, db,
			                                             DatabaseModificationType::CREATE_CATALOG_ENTRY |
			                                                 DatabaseModificationType::INSERT_DATA |
			                                                 DatabaseModificationType::DELETE_DATA);
			DuckTransaction::Get(context, db).DisableAutomaticCheckpoint();
			auto &catalog = db.GetCatalog();
			auto transaction = catalog.GetCatalogTransaction(context);
			auto schema = catalog.GetSchema(transaction, entry.table_name.SchemaPath(), OnEntryNotFound::RETURN_NULL);
			if (!schema) {
				return;
			}
			auto table_entry = schema->GetEntry(transaction, CatalogType::TABLE_ENTRY, entry.table_name.Name());
			if (!table_entry || table_entry->type != CatalogType::TABLE_ENTRY) {
				return;
			}
			auto &table = table_entry->Cast<DuckTableEntry>();
			auto rule = SortMetadata::GetRule(context, table);
			if (!rule || rule->id != entry.rule.id || rule->version != entry.rule.version ||
			    rule->keys != entry.rule.keys) {
				return;
			}
			auto table_lock = table.GetStorage().TryLockSortLayout();
			if (!table_lock.owns_lock()) {
				return;
			}
			auto keys = BindSortKeySQL(context, table.GetColumns(), rule->keys);
			SortFingerprintState fingerprint_state(db);
			auto groups = table.GetStorage().GetRowGroupCollection()->GetRowGroups();
			auto matches = [&](const SortGroupProgress &group) {
				return SortFingerprintState::IsCurrent(group.fingerprint) &&
				       group.fingerprint ==
				           CurrentProgressFingerprint(context, *groups, keys.dependencies, group, fingerprint_state);
			};
			auto &valid = entry.groups;
			valid.erase(std::remove_if(valid.begin(), valid.end(),
			                           [&](const SortGroupProgress &group) { return !matches(group); }),
			            valid.end());
			if (valid.empty()) {
				return;
			}
			// Only prior groups outside the new window can be retained.
			for (auto &group : SortMetadata::ReadProgress(context, table, *rule)) {
				if ((group.row_start < entry.range_start || group.row_start >= entry.range_end) && matches(group)) {
					valid.push_back(std::move(group));
				}
			}
			SortMetadata::WriteProgress(context, table, *rule, valid);
		});
	}
};

VacuumSortMaintenance::VacuumSortMaintenance(ClientContext &context_p, DuckTableEntry &table_p, TableSortRule rule_p,
                                             BoundSortKeys keys_p, bool remap_indexes_p)
    : context(context_p), table(table_p), rule(std::move(rule_p)), keys(std::move(keys_p)),
      remap_indexes(remap_indexes_p) {
	metrics.attempt_start = SortMaintenanceNow();
	metrics.last_attempt = Timestamp::GetCurrentTimestamp();
}

unique_ptr<VacuumSortMaintenance> VacuumSortMaintenance::TryCreate(ClientContext &context, DuckTableEntry &table,
                                                                   const TableSortRule &rule, bool full_checkpoint) {
	if (table.temporary || table.internal || table.catalog.InMemory() || SortMetadata::IsMetadataTable(table)) {
		return nullptr;
	}
	SortTableMetrics skipped;
	skipped.attempt_start = SortMaintenanceNow();
	skipped.last_attempt = Timestamp::GetCurrentTimestamp();
	skipped.status = "SKIPPED";
	if (!full_checkpoint) {
		skipped.skip_reason = "CONCURRENT_CHECKPOINT";
	} else if (!Settings::Get<EnableVacuumSortSetting>(context)) {
		skipped.skip_reason = "DISABLED";
	} else if (Settings::Get<MaxVacuumTasksSetting>(context) == 0 ||
	           Settings::Get<VacuumSortMaxTasksSetting>(context) == 0 ||
	           Settings::Get<VacuumSortMaxRowGroupsSetting>(context) == 0) {
		skipped.skip_reason = "BUDGET_DISABLED";
	}
	if (!skipped.skip_reason.empty()) {
		SortObservation::RecordTable(table, rule, skipped);
		return nullptr;
	}
	try {
		auto keys = BindSortKeySQL(context, table.GetColumns(), rule.keys);
		table.GetStorage().BindIndexes(context);
		auto strategy = table.GetStorage().GetRowGroupCollection()->GetVacuumIndexStrategy(table.catalog.GetAttached());
		if (strategy != VacuumIndexStrategy::NO_INDEXES && strategy != VacuumIndexStrategy::REMAP) {
			skipped.skip_reason = "UNSUPPORTED_INDEX";
			SortObservation::RecordTable(table, rule, skipped);
			return nullptr;
		}
		return make_uniq<VacuumSortMaintenance>(context, table, rule, std::move(keys),
		                                        strategy == VacuumIndexStrategy::REMAP);
	} catch (std::exception &ex) {
		skipped.status = "ERROR";
		skipped.last_error = ex.what();
		SortObservation::RecordTable(table, rule, skipped);
		throw;
	}
}

struct SortVacuumUnit {
	idx_t first_segment;
	idx_t end_segment;
	idx_t groups;
	idx_t rows;
	idx_t live_rows;
	idx_t row_start;
	idx_t row_end;
	optional<hugeint_t> run_id;
	Value minimum;
	Value maximum;
	bool range_known = false;
};

static bool IsFiniteSortBound(const Value &value) {
	if (value.IsNull()) {
		return false;
	}
	switch (value.type().id()) {
	case LogicalTypeId::FLOAT:
		return Value::IsFinite(FloatValue::Get(value));
	case LogicalTypeId::DOUBLE:
		return Value::IsFinite(DoubleValue::Get(value));
	case LogicalTypeId::DATE:
		return Value::IsFinite(DateValue::Get(value));
	case LogicalTypeId::TIMESTAMP:
		return Value::IsFinite(TimestampValue::Get(value));
	case LogicalTypeId::TIMESTAMP_SEC:
		return Value::IsFinite(TimestampSValue::Get(value));
	case LogicalTypeId::TIMESTAMP_MS:
		return Value::IsFinite(TimestampMSValue::Get(value));
	case LogicalTypeId::TIMESTAMP_NS:
		return Value::IsFinite(TimestampNSValue::Get(value));
	case LogicalTypeId::TIMESTAMP_TZ:
		return Value::IsFinite(TimestampTZValue::Get(value));
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return Value::IsFinite(TimestampTZNSValue::Get(value));
	default:
		return true;
	}
}

static void ReadSortRange(RowGroup &group, const BoundSortKeys &keys, SortVacuumUnit &unit) {
	auto &expression = *keys.orders[0].expression;
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_REF) {
		return;
	}
	auto column = expression.Cast<BoundReferenceExpression>().Index();
	auto stats = group.GetStatistics(column);
	if (stats->CanHaveNull()) {
		return;
	}
	if (stats->GetStatsType() == StatisticsType::NUMERIC_STATS && NumericStats::HasMinMax(*stats)) {
		unit.minimum = NumericStats::Min(*stats);
		unit.maximum = NumericStats::Max(*stats);
	} else if (stats->GetType().id() == LogicalTypeId::VARCHAR && StringStats::HasMinMax(*stats)) {
		unit.minimum = StringStats::TryGetValidMin(*stats);
		unit.maximum = StringStats::TryGetValidMax(*stats);
	}
	unit.range_known = IsFiniteSortBound(unit.minimum) && IsFiniteSortBound(unit.maximum);
}

static vector<SortVacuumUnit> ReadSortVacuumUnits(ClientContext &context, RowGroupCollection &collection,
                                                  const BoundSortKeys &keys, const vector<SortGroupProgress> &previous,
                                                  SortFingerprintState &fingerprints) {
	unordered_map<row_t, reference<const SortGroupProgress>> progress;
	for (auto &entry : previous) {
		progress.emplace(entry.row_start, entry);
	}
	vector<SortVacuumUnit> units;
	for (auto &entry : collection.GetRowGroups()->SegmentNodes()) {
		auto &group = entry.GetNode();
		auto live = group.GetCommittedRowCount();
		if (!live) {
			continue;
		}
		auto row_start = entry.GetRowStart();
		auto rows = group.count.load();
		SortVacuumUnit unit {entry.GetIndex(),
		                     entry.GetIndex() + 1,
		                     1,
		                     rows,
		                     live,
		                     row_start,
		                     row_start + rows,
		                     {},
		                     Value(),
		                     Value(),
		                     false};
		auto found = progress.find(NumericCast<row_t>(unit.row_start));
		if (found != progress.end()) {
			auto &record = found->second.get();
			if (record.row_count == unit.rows && SortFingerprintState::IsCurrent(record.fingerprint) &&
			    record.fingerprint == fingerprints.Fingerprint(context, group, record.row_start, keys.dependencies)) {
				unit.run_id = record.run_id;
			}
		}
		ReadSortRange(group, keys, unit);
		if (!units.empty() && unit.run_id && units.back().run_id && *units.back().run_id == *unit.run_id) {
			auto &last = units.back();
			last.end_segment = unit.end_segment;
			last.groups++;
			last.rows += unit.rows;
			last.live_rows += unit.live_rows;
			last.row_end = unit.row_end;
			last.range_known = last.range_known && unit.range_known;
			if (last.range_known) {
				last.minimum = MinValue(last.minimum, unit.minimum);
				last.maximum = MaxValue(last.maximum, unit.maximum);
			}
		} else {
			units.push_back(std::move(unit));
		}
	}
	return units;
}

SortLayoutSummary InspectSortLayout(ClientContext &context, DuckTableEntry &table, const TableSortRule &rule,
                                    const BoundSortKeys &keys, SortFingerprintState &fingerprints) {
	SortLayoutSummary result;
	auto &collection = *table.GetStorage().GetRowGroupCollection();
	auto groups = SortMetadata::ReadProgress(context, table, rule);
	result.progress_records = groups.size();
	auto units = ReadSortVacuumUnits(context, collection, keys, groups, fingerprints);
	result.row_groups = collection.GetRowGroups()->GetSegmentCount();
	vector<pair<Value, bool>> endpoints;
	for (auto &unit : units) {
		result.rows += unit.live_rows;
		if (unit.run_id) {
			result.valid_groups += unit.groups;
			result.ordered_rows += unit.live_rows;
			result.runs++;
		}
		if (!unit.range_known) {
			result.unknown_ranges++;
		} else {
			endpoints.emplace_back(unit.minimum, true);
			endpoints.emplace_back(unit.maximum, false);
		}
	}
	std::sort(endpoints.begin(), endpoints.end(), [](const pair<Value, bool> &left, const pair<Value, bool> &right) {
		return left.first == right.first ? left.second > right.second : left.first < right.first;
	});
	idx_t depth = 0;
	for (auto &endpoint : endpoints) {
		if (endpoint.second) {
			result.max_overlap_depth = MaxValue(result.max_overlap_depth, ++depth);
		} else {
			depth--;
		}
	}
	result.max_overlap_depth += result.unknown_ranges;
	return result;
}

void VacuumSortMaintenance::Prepare(RowGroupCollection &collection, SortFingerprintState &fingerprints) {
	auto units = ReadSortVacuumUnits(context, collection, keys, SortMetadata::ReadProgress(context, table, rule, true),
	                                 fingerprints);
	auto target_rows = SORT_VACUUM_TARGET_GROUPS * collection.GetRowGroupSize();
	auto remaining_groups = MinValue<idx_t>(Settings::Get<VacuumSortMaxRowGroupsSetting>(context),
	                                        idx_t(MAX_ROW_ID) / collection.GetRowGroupSize());
	auto remaining_rows = remaining_groups * collection.GetRowGroupSize();
	auto max_tasks = MinValue<idx_t>(Settings::Get<VacuumSortMaxTasksSetting>(context),
	                                 Settings::Get<MaxVacuumTasksSetting>(context));
	metrics.skip_reason = units.empty() ? "EMPTY_TABLE" : "NO_BENEFICIAL_RANGE";
	for (idx_t begin = 0; begin < units.size() && windows.size() < max_tasks; begin++) {
		auto &first = units[begin];
		auto cleanup = first.rows - first.live_rows >= (first.rows + 3) / 4;
		const bool over_budget = first.rows > remaining_rows || first.groups > remaining_groups;
		if (over_budget || (first.run_id && first.live_rows >= target_rows && !cleanup)) {
			metrics.skip_reason = over_budget ? "BUDGET_EXHAUSTED" : "TARGET_REACHED";
			continue;
		}
		idx_t end = begin + 1;
		idx_t rows = first.rows;
		idx_t live = first.live_rows;
		idx_t groups = first.groups;
		bool unknown = !first.run_id;
		bool overlaps = !first.range_known;
		Value minimum = first.minimum;
		Value maximum = first.maximum;
		while (end < units.size() && live < target_rows) {
			auto &next = units[end];
			const bool next_over_budget = next.rows > remaining_rows - rows || next.groups > remaining_groups - groups;
			if (next_over_budget || (next.run_id && next.live_rows >= target_rows)) {
				metrics.skip_reason = next_over_budget ? "BUDGET_EXHAUSTED" : "TARGET_REACHED";
				break;
			}
			if (!next.range_known || minimum.IsNull() || maximum.IsNull()) {
				overlaps = true;
			} else {
				overlaps |= !(maximum < next.minimum || next.maximum < minimum);
				minimum = MinValue(minimum, next.minimum);
				maximum = MaxValue(maximum, next.maximum);
			}
			rows += next.rows;
			live += next.live_rows;
			groups += next.groups;
			unknown |= !next.run_id;
			end++;
		}
		auto output_groups = (live + collection.GetRowGroupSize() - 1) / collection.GetRowGroupSize();
		if (output_groups > groups || (!unknown && end == begin + 1 && !cleanup) ||
		    (!unknown && !overlaps && output_groups >= groups && !cleanup) ||
		    (end == begin + 1 && !first.run_id && live < collection.GetRowGroupSize() && !cleanup) ||
		    (first.run_id && end > begin + 1 && !cleanup && live < MinValue(first.live_rows * 2, target_rows))) {
			continue;
		}
		VacuumSortWindow window;
		window.first_segment = first.first_segment;
		window.end_segment = units[end - 1].end_segment;
		window.input_groups = groups;
		window.output_groups = output_groups;
		window.range_start = NumericCast<row_t>(first.row_start);
		window.range_end = NumericCast<row_t>(units[end - 1].row_end);
		window.run_id = UUIDv4::GenerateRandomUUID();
		try {
			window.progress.reserve(output_groups);
			window.input = make_uniq<VacuumSortInput>(context, keys.orders, table.GetTypes(), remap_indexes);
			window.input->Prepare(collection, window.first_segment, window.end_segment);
			if (window.input->Count() != live) {
				throw InternalException("Vacuum sort range changed while preparing input");
			}
			windows.push_back(std::move(window));
		} catch (std::exception &ex) {
			ErrorData error(ex);
			if (Exception::InvalidatesDatabase(error.Type()) || error.Type() == ExceptionType::INTERNAL) {
				throw;
			}
			LogSortMaintenanceError(context, error.Message());
			metrics.last_error = error.RawMessage();
			metrics.skip_reason = "SORT_PREPARATION_FAILED";
		}
		remaining_rows -= rows;
		remaining_groups -= groups;
		begin = end - 1;
	}
}

optional_ptr<VacuumSortWindow> VacuumSortMaintenance::FindWindow(idx_t segment_idx) {
	// Prepared windows are ordered and disjoint, including any fully deleted groups between live inputs.
	auto it = std::partition_point(windows.begin(), windows.end(),
	                               [&](const VacuumSortWindow &window) { return window.end_segment <= segment_idx; });
	if (it == windows.end() || segment_idx < it->first_segment) {
		return nullptr;
	}
	return *it;
}

void VacuumSortMaintenance::RecordGroup(idx_t segment_idx, row_t row_start, RowGroup &group) {
	auto window = FindWindow(segment_idx);
	if (!window || segment_idx - window->first_segment >= window->output_groups) {
		return;
	}
	auto rows = group.count.load();
	window->progress.push_back({window->run_id, row_start, rows, string()});
	window->range_start = MinValue(window->range_start, row_start);
	window->range_end = MaxValue(window->range_end, row_start + NumericCast<row_t>(rows));
}

void VacuumSortMaintenance::ReleaseInputs() {
	for (auto &window : windows) {
		metrics.vacuum_tasks++;
		metrics.rows_rewritten += window.input->Count();
		window.input.reset();
	}
	metrics.maintenance_us = SortMaintenanceNow() - metrics.attempt_start - metrics.wait_us;
	metrics.art_us = art_us.load();
	metrics.status = metrics.last_error.empty() ? (windows.empty() ? "SKIPPED" : "COMPLETED")
	                                            : (windows.empty() ? "ERROR" : "PARTIAL");
	if (!windows.empty() && metrics.last_error.empty()) {
		metrics.skip_reason.clear();
	}
}

void VacuumSortMaintenance::QueueProgress(ClientContext &owner, SortFingerprintState &fingerprints) {
	auto groups = table.GetStorage().GetRowGroupCollection()->GetRowGroups();
	shared_ptr<SortMaintenanceState> state;
	for (auto &window : windows) {
		auto &entries = window.progress;
		for (auto &entry : entries) {
			entry.fingerprint = CurrentProgressFingerprint(context, *groups, keys.dependencies, entry, fingerprints);
		}
		entries.erase(std::remove_if(entries.begin(), entries.end(),
		                             [](const SortGroupProgress &entry) { return entry.fingerprint.empty(); }),
		              entries.end());
		if (entries.empty()) {
			continue;
		}
		if (!state) {
			state =
			    owner.GetContext().GetRegisteredState().GetOrCreate<SortMaintenanceState>("duckdb_sort_maintenance");
		}
		state->pending.push_back({table.catalog.GetAttached().shared_from_this(),
		                          table.schema.GetQualifiedName(table.name), rule, metrics.attempt_start,
		                          window.range_start, window.range_end, std::move(entries)});
	}
	SortObservation::RecordTable(table, rule, metrics);
}

void VacuumSortMaintenance::AddWaitTime(uint64_t elapsed_us) {
	metrics.wait_us += elapsed_us;
}

void VacuumSortMaintenance::AddARTTime(uint64_t elapsed_us) {
	art_us.fetch_add(elapsed_us);
}

void VacuumSortMaintenance::ReportSkipped(const string &reason) {
	metrics.status = "SKIPPED";
	metrics.skip_reason = reason;
	SortObservation::RecordTable(table, rule, metrics);
}

void VacuumSortMaintenance::ReportError(const string &error) {
	metrics.status = "ERROR";
	metrics.last_error = error;
	SortObservation::RecordTable(table, rule, metrics);
}

} // namespace duckdb
