//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/local_sink_state_pool.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class LocalSinkState;

//! LocalSinkStates that the pipelines of one sink hand to one another before they are combined
class LocalSinkStatePool {
public:
	LocalSinkStatePool();
	~LocalSinkStatePool();

public:
	//! Parks a LocalSinkState that has not been combined yet, for the next pipeline that writes to the sink
	void Park(unique_ptr<LocalSinkState> state);
	//! Takes a parked LocalSinkState (nullptr if there is none)
	unique_ptr<LocalSinkState> Take();
	//! The number of parked LocalSinkStates
	idx_t Count();

private:
	annotated_mutex lock;
	vector<unique_ptr<LocalSinkState>> states DUCKDB_GUARDED_BY(lock);
};

} // namespace duckdb
