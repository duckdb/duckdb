//===----------------------------------------------------------------------===//
//                         DuckDB
//
// yyjson_memory.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "yyjson.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"

using namespace duckdb_yyjson; // NOLINT

namespace duckdb {

class JSONAllocator;

class JSONStringVectorBuffer : public AuxiliaryDataHolder {
public:
	explicit JSONStringVectorBuffer(shared_ptr<JSONAllocator> allocator_p) : allocator(std::move(allocator_p)) {
	}

private:
	shared_ptr<JSONAllocator> allocator;
};

//! JSON allocator is a custom allocator for yyjson that prevents many tiny allocations
class JSONAllocator : public enable_shared_from_this<JSONAllocator> {
public:
	explicit JSONAllocator(Allocator &allocator)
	    : arena_allocator(allocator), yyjson_allocator({Allocate, Reallocate, Free, this}) {
	}

	inline yyjson_alc *GetYYAlc() {
		return &yyjson_allocator;
	}

	void Reset() {
		arena_allocator.Reset();
	}

	//! Retains the allocator in every string vector of a (possibly nested) vector
	void AddBuffer(Vector &vector) {
		switch (vector.GetType().InternalType()) {
		case PhysicalType::VARCHAR:
			StringVector::AddAuxiliaryData(vector, make_uniq<JSONStringVectorBuffer>(shared_from_this()));
			break;
		case PhysicalType::STRUCT:
			for (auto &child : StructVector::GetEntries(vector)) {
				AddBuffer(child);
			}
			break;
		case PhysicalType::LIST:
			AddBuffer(ListVector::GetChildMutable(vector));
			break;
		case PhysicalType::ARRAY:
			AddBuffer(ArrayVector::GetChildMutable(vector));
			break;
		default:
			break;
		}
	}

	static void AddBuffer(Vector &vector, yyjson_alc *alc) {
		auto alloc = (JSONAllocator *)alc->ctx; // NOLINT
		alloc->AddBuffer(vector);
	}

	//! The allocator that the arena of a yyjson allocator from GetYYAlc allocates from
	static Allocator &GetAllocator(const yyjson_alc &alc) {
		auto alloc = (JSONAllocator *)alc.ctx; // NOLINT
		return alloc->arena_allocator.GetUnderlyingAllocator();
	}

	//! Gives back the unused end of the buffer that yyjson just wrote size bytes of text to (and a terminating NUL).
	//! yyjson allocates it for the worst case, such as six bytes per character of a string, and the arena would
	//! otherwise keep all of it. Does nothing if the allocator is not a JSONAllocator, or the buffer is not the latest
	//! allocation of its arena. Short text is left alone: its buffer wastes little, and checking would cost more
	static void ShrinkWritten(const yyjson_alc *alc, const char *data, idx_t size) {
		static constexpr idx_t MIN_SHRINK_SIZE = 64;
		if (size < MIN_SHRINK_SIZE || !data || alc->malloc != Allocate) {
			return;
		}
		auto &arena = ((JSONAllocator *)alc->ctx)->arena_allocator; // NOLINT
		const auto position = arena.GetPosition();
		if (!position.chunk) {
			return;
		}
		const auto begin = position.chunk->data.get();
		const auto end = begin + position.current_position;
		const auto written = const_data_ptr_cast(data);
		const auto written_end = written + size + 1;
		if (written >= begin && written_end <= end) {
			arena.ShrinkHead(UnsafeNumericCast<idx_t>(end - written_end));
		}
	}

private:
	static inline void *Allocate(void *ctx, size_t size) {
		auto alloc = (JSONAllocator *)ctx; // NOLINT
		return alloc->arena_allocator.AllocateAligned(size);
	}

	static inline void *Reallocate(void *ctx, void *ptr, size_t old_size, size_t size) {
		auto alloc = (JSONAllocator *)ctx; // NOLINT
		return alloc->arena_allocator.ReallocateAligned(data_ptr_cast(ptr), old_size, size);
	}

	static inline void Free(void *ctx, void *ptr) {
		// NOP because ArenaAllocator can't free
	}

private:
	ArenaAllocator arena_allocator;
	yyjson_alc yyjson_allocator;
};

class ConvertedJSONHolder {
public:
	explicit ConvertedJSONHolder(Allocator &allocator) : allocator(JSONAllocator(allocator)) {
	}
	~ConvertedJSONHolder() {
		if (doc) {
			yyjson_mut_doc_free(doc);
		}
	}

public:
	optional<string_t> Serialize(const yyjson_mut_val *value, string &error) {
		yyjson_write_err write_error;
		size_t size;

		const auto *serialized =
		    yyjson_mut_val_write_opts(value, YYJSON_WRITE_ALLOW_INF_AND_NAN, GetAllocator(), &size, &write_error);
		if (!serialized) {
			error = StringUtil::Format("Failed to serialize JSON: %s", write_error.msg);
			return {};
		}

		return string_t(serialized, NumericCast<uint32_t>(size));
	}
	yyjson_mut_doc *GetDocument() {
		if (!doc) {
			doc = yyjson_mut_doc_new(allocator.GetYYAlc());
			if (!doc) {
				throw OutOfMemoryException("Failed to create yyjson document");
			}
		}

		return doc;
	}
	void Reset() {
		if (doc) {
			yyjson_mut_doc_free(doc);
			doc = nullptr;
		}
		allocator.Reset();
	}

private:
	yyjson_alc *GetAllocator() {
		return allocator.GetYYAlc();
	}

private:
	JSONAllocator allocator;
	yyjson_mut_doc *doc = nullptr;
};

} // namespace duckdb
