#include "duckdb/parallel/local_sink_state_pool.hpp"

#include "duckdb/execution/physical_operator_states.hpp"

namespace duckdb {

LocalSinkStatePool::LocalSinkStatePool() {
}

LocalSinkStatePool::~LocalSinkStatePool() {
}

void LocalSinkStatePool::Park(unique_ptr<LocalSinkState> state) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	states.push_back(std::move(state));
}

unique_ptr<LocalSinkState> LocalSinkStatePool::Take() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	if (states.empty()) {
		return nullptr;
	}
	auto result = std::move(states.back());
	states.pop_back();
	return result;
}

idx_t LocalSinkStatePool::Count() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	return states.size();
}

} // namespace duckdb
