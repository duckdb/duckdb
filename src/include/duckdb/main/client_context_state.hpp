//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/client_context_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/enums/prepared_statement_mode.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/planner/expression/bound_parameter_data.hpp"
#include <mutex>

namespace duckdb {
class ClientContext;
class Context;
class ErrorData;
class MetaTransaction;
class PreparedStatementData;
class SQLStatement;
class RegisteredStateManager;

enum class RebindQueryInfo { DO_NOT_REBIND, ATTEMPT_TO_REBIND };

struct BindPreparedStatementCallbackInfo {
	PreparedStatementData &prepared_statement;
	optional_ptr<identifier_map_t<BoundParameterData>> parameters;
};

//! ClientContextState is virtual base class for ClientContext-local (or Query-Local, using QueryEnd callback) state
//! e.g. caches that need to live as long as a ClientContext or Query.
class ClientContextState {
public:
	virtual ~ClientContextState() = default;
	//! Identifies the kind of state for code that only sees the base class, null when not set
	virtual const void *GetStateTag() const {
		return nullptr;
	}
	virtual void QueryBegin(ClientContext &context) {
	}
	virtual void QueryEnd() {
	}
	virtual void QueryEnd(ClientContext &context) {
		QueryEnd();
	}
	virtual void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) {
		QueryEnd(context);
	}
	//! A statement of the active query starts, after QueryBegin and before it is planned. A statement that expands
	//! into several runs them as one query, with a StatementBegin and StatementEnd for each
	virtual void StatementBegin(ClientContext &context) {
	}
	//! A statement of the active query released its executor and plan, before the next one starts
	virtual void StatementEnd(ClientContext &context) {
	}
	virtual void StatementEnd(ClientContext &context, optional_ptr<ErrorData> error) {
		StatementEnd(context);
	}
	virtual void TransactionBegin(MetaTransaction &transaction, ClientContext &context) {
	}
	virtual void TransactionCommit(MetaTransaction &transaction, ClientContext &context) {
	}
	virtual void TransactionRollback(MetaTransaction &transaction, ClientContext &context) {
	}
	virtual void TransactionRollback(MetaTransaction &transaction, ClientContext &context,
	                                 optional_ptr<ErrorData> error) {
		TransactionRollback(transaction, context);
	}
	virtual bool CanRequestRebind() {
		return false;
	}
	virtual RebindQueryInfo OnPlanningError(ClientContext &context, SQLStatement &statement, ErrorData &error) {
		return RebindQueryInfo::DO_NOT_REBIND;
	}
	virtual RebindQueryInfo OnFinalizePrepare(ClientContext &context, PreparedStatementData &prepared_statement,
	                                          PreparedStatementMode mode) {
		return RebindQueryInfo::DO_NOT_REBIND;
	}
	virtual RebindQueryInfo OnRebindPreparedStatement(ClientContext &context, BindPreparedStatementCallbackInfo &info,
	                                                  RebindQueryInfo current_rebind) {
		return RebindQueryInfo::DO_NOT_REBIND;
	}
	virtual void WriteProfilingInformation(std::ostream &ss) {
	}
	virtual void OnTaskStart(Context &context) {
	}
	virtual void OnTaskStop(Context &context) {
	}
	//! An interrupt or the max_execution_time deadline (see context.query_deadline) is about to fail the query.
	//! Returning true handles it instead, e.g. for a query that executes elsewhere and should only fail if it is
	//! interrupted there: the query does not fail on it, and interrupts are suppressed for the rest of it. The executor
	//! stopping its own tasks, after a task error or for a closed result, never calls this.
	//! This runs on whichever thread notices the interrupt, possibly concurrently and while holding engine locks. So it
	//! must be cheap and must not block: only record or signal the interrupt.
	virtual bool OnInterrupt(const ClientContext &context) {
		return false;
	}

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

class RegisteredStateManager {
public:
	//! The state under `key`, constructed first if there is none. The constructor runs outside the registry lock, so
	//! it may use the context: when several threads race for a key, all but the first state inserted are discarded.
	template <class T, typename... ARGS>
	shared_ptr<T> GetOrCreate(const string &key, ARGS &&...args) {
		auto existing = Get<T>(key);
		if (existing) {
			return existing;
		}
		auto state = GetOrInsert(key, make_shared_ptr<T>(std::forward<ARGS>(args)...));
		return shared_ptr_cast<ClientContextState, T>(std::move(state));
	}

	template <class T>
	shared_ptr<T> Get(const string &key) {
		lock_guard<mutex> l(lock);
		auto lookup = registered_state.find(key);
		if (lookup == registered_state.end()) {
			return nullptr;
		}
		return shared_ptr_cast<ClientContextState, T>(lookup->second);
	}

	//! Inserts `state_p` under `key` unless the key is taken, and returns the state the key then holds. A state that
	//! is not inserted is released after the registry lock is.
	shared_ptr<ClientContextState> GetOrInsert(const string &key, shared_ptr<ClientContextState> state_p) {
		shared_ptr<const vector<shared_ptr<ClientContextState>>> old_snapshot;
		lock_guard<mutex> l(lock);
		auto lookup = registered_state.find(key);
		if (lookup != registered_state.end()) {
			return lookup->second;
		}
		registered_state.emplace(key, state_p);
		old_snapshot = InvalidateSnapshot();
		return state_p;
	}

	void Insert(const string &key, shared_ptr<ClientContextState> state_p) {
		GetOrInsert(key, std::move(state_p));
	}

	void Remove(const string &key) {
		RemoveIf(key, [](ClientContextState &) { return true; });
	}

	//! Removes the state under `key` if `predicate` accepts it, which runs under the registry lock. The removed state
	//! is released after the registry lock is, so its destructor may use the context.
	template <class PREDICATE>
	bool RemoveIf(const string &key, PREDICATE &&predicate) {
		shared_ptr<ClientContextState> removed;
		shared_ptr<const vector<shared_ptr<ClientContextState>>> old_snapshot;
		lock_guard<mutex> l(lock);
		auto lookup = registered_state.find(key);
		if (lookup == registered_state.end() || !predicate(*lookup->second)) {
			return false;
		}
		removed = std::move(lookup->second);
		registered_state.erase(lookup);
		old_snapshot = InvalidateSnapshot();
		return true;
	}

	vector<shared_ptr<ClientContextState>> States() {
		lock_guard<mutex> l(lock);
		return StatesInternal();
	}

	//! Invokes callbacks outside the registry lock, retaining snapshot ownership throughout dispatch.
	template <class STATE_CALLBACK>
	void ForEachState(STATE_CALLBACK &&callback) {
		auto states = StatesSnapshot();
		if (!states) {
			return;
		}
		for (auto &state : *states) {
			callback(*state);
		}
	}

private:
	shared_ptr<const vector<shared_ptr<ClientContextState>>> StatesSnapshot() {
		if (!has_states.load(std::memory_order_acquire)) {
			return nullptr;
		}
		auto snapshot = state_snapshot.atomic_load();
		if (snapshot) {
			return snapshot;
		}
		lock_guard<mutex> l(lock);
		snapshot = state_snapshot.atomic_load();
		if (!snapshot && !registered_state.empty()) {
			snapshot = make_shared_ptr<vector<shared_ptr<ClientContextState>>>(StatesInternal());
			state_snapshot.atomic_store(snapshot);
		}
		return snapshot;
	}

	vector<shared_ptr<ClientContextState>> StatesInternal() {
		vector<shared_ptr<ClientContextState>> states;
		states.reserve(registered_state.size());
		for (auto &entry : registered_state) {
			states.push_back(entry.second);
		}
		return states;
	}

	//! Called with the registry lock held after a successful mutation. Returns the old snapshot, for the caller to
	//! release after the lock: it can hold the last reference to a removed state.
	shared_ptr<const vector<shared_ptr<ClientContextState>>> InvalidateSnapshot() {
		auto old_snapshot = state_snapshot.atomic_load();
		state_snapshot.atomic_store(nullptr);
		has_states.store(!registered_state.empty(), std::memory_order_release);
		return old_snapshot;
	}

private:
	mutex lock;
	unordered_map<string, shared_ptr<ClientContextState>> registered_state;
	shared_ptr<const vector<shared_ptr<ClientContextState>>> state_snapshot;
	//! Avoid atomic shared_ptr loads for empty registries.
	atomic<bool> has_states {false};
};

} // namespace duckdb
