//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/row_group_segment_tree.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/table/segment_tree.hpp"
#include "duckdb/storage/table/row_group.hpp"

namespace duckdb {
struct DataTableInfo;
class PersistentTableData;
class MetadataReader;

class RowGroupSegmentTree : public SegmentTree<RowGroup, true> {
public:
	RowGroupSegmentTree(RowGroupCollection &collection, idx_t base_row_id);
	~RowGroupSegmentTree() override;

	void Initialize(PersistentTableData &data, optional_ptr<vector<MetaBlockPointer>> read_pointers = nullptr);

	MetaBlockPointer GetRootPointer() const {
		return root_pointer;
	}
	//! The number of row groups, including the ones that are not loaded yet, without loading them
	idx_t GetRowGroupCountWithoutLoading() const;

	//! Scans on this tree stop at the rollback point even if the last row group grows again.
	idx_t GetScanEnd(idx_t max_row) const {
		return MinValue(max_row, reverted_end->Get());
	}
	void SetRevertedEnd(idx_t end) {
		reverted_end->end = end;
	}
	void SetRevertedEndSource(const shared_ptr<RowGroupSegmentTree> &source) {
		reverted_end->source = source->reverted_end;
	}
	void ShareRevertedEnd(const RowGroupSegmentTree &source) {
		reverted_end = source.reverted_end;
	}

protected:
	optional<LoadedSegment<RowGroup>> LoadSegment() const override;

	RowGroupCollection &collection;
	mutable idx_t current_row_group;
	mutable idx_t max_row_group;
	mutable unique_ptr<MetadataReader> reader;
	MetaBlockPointer root_pointer;

private:
	struct RevertedEnd {
		idx_t Get() const {
			auto scan_end = end.load();
			// Source links are immutable after the tree is published.
			for (auto source_end = source.get(); source_end; source_end = source_end->source.get()) {
				scan_end = MinValue(scan_end, source_end->end.load());
			}
			return scan_end;
		}

		atomic<idx_t> end {DConstants::INVALID_INDEX};
		shared_ptr<RevertedEnd> source;
	};
	shared_ptr<RevertedEnd> reverted_end;
};

} // namespace duckdb
