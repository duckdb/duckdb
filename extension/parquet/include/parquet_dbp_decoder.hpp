//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_dbp_deccoder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "decode_utils.hpp"

#include <type_traits>

namespace duckdb {

class DbpDecoder {
public:
	DbpDecoder(const data_ptr_t buffer, const uint32_t buffer_len)
	    : buffer_(buffer, buffer_len),
	      //<block size in values> <number of miniblocks in a block> <total value count> <first value>
	      block_size_in_values(ParquetDecodeUtils::VarintDecode<uint64_t>(buffer_)),
	      number_of_miniblocks_per_block(DecodeNumberOfMiniblocksPerBlock(buffer_)),
	      number_of_values_in_a_miniblock(block_size_in_values / number_of_miniblocks_per_block),
	      total_value_count(ParquetDecodeUtils::VarintDecode<uint64_t>(buffer_)),
	      previous_value(ParquetDecodeUtils::ZigzagToInt(ParquetDecodeUtils::VarintDecode<uint64_t>(buffer_))),
	      // init state to something sane
	      is_first_value(true), read_values(0), min_delta(NumericLimits<int64_t>::Maximum()),
	      miniblock_index(number_of_miniblocks_per_block - 1), list_of_bitwidths_relative_offset(0),
	      miniblock_offset(number_of_values_in_a_miniblock), unpacked_data_offset(0), unpacked_data_count(0) {
		if (!(block_size_in_values % number_of_miniblocks_per_block == 0 && number_of_values_in_a_miniblock > 0 &&
		      number_of_values_in_a_miniblock % BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE == 0)) {
			throw InvalidInputException("Parquet file has invalid block sizes for DELTA_BINARY_PACKED");
		}
	}

	idx_t BytesConsumed() const {
		return buffer_.GetOffset();
	}

	uint64_t TotalValues() const {
		return total_value_count;
	}

	template <typename T>
	void GetBatch(const data_ptr_t target_values_ptr, const idx_t batch_size) {
		if (read_values + batch_size > total_value_count) {
			throw std::runtime_error("DBP decode did not find enough values");
		}
		read_values += batch_size;
		GetBatchInternal<T>(target_values_ptr, batch_size);
	}

	template <class T>
	void Skip(idx_t skip_count) {
		if (read_values + skip_count > total_value_count) {
			throw std::runtime_error("DBP decode did not find enough values");
		}
		read_values += skip_count;
		GetBatchInternal<T, true>(nullptr, skip_count);
	}

	void Finalize() {
		if (miniblock_offset == number_of_values_in_a_miniblock) {
			return;
		}
		if (miniblock_offset > number_of_values_in_a_miniblock) {
			throw InvalidInputException("Parquet file has invalid miniblocks for DELTA_BINARY_PACKED");
		}
		GetBatchInternal<int64_t, true>(nullptr, number_of_values_in_a_miniblock - miniblock_offset);
		D_ASSERT(miniblock_offset == number_of_values_in_a_miniblock);
	}

	void Rebase(data_ptr_t new_ptr) {
		buffer_.Rebase(new_ptr);
	}

private:
	static idx_t DecodeNumberOfMiniblocksPerBlock(ByteBuffer &buffer) {
		auto res = ParquetDecodeUtils::VarintDecode<uint64_t>(buffer);
		if (res == 0) {
			throw InvalidInputException(
			    "Parquet file has invalid number of miniblocks per block for DELTA_BINARY_PACKED");
		}
		return res;
	}

	template <typename T, bool SKIP_READ = false>
	void GetBatchInternal(const data_ptr_t target_values_ptr, const idx_t batch_size) {
		if (batch_size == 0) {
			return;
		}
		D_ASSERT(target_values_ptr || SKIP_READ);

		T *target_values = nullptr;
		if (!SKIP_READ) {
			target_values = reinterpret_cast<T *>(target_values_ptr);
		}
		idx_t target_values_offset = 0;
		if (is_first_value) {
			if (!SKIP_READ) {
				target_values[0] = static_cast<T>(previous_value);
			}
			target_values_offset++;
			is_first_value = false;
		}

		constexpr bool is_exact_int = std::is_same<T, int32_t>::value || std::is_same<T, int64_t>::value ||
		                              std::is_same<T, uint32_t>::value || std::is_same<T, uint64_t>::value;

		while (target_values_offset < batch_size) {
			// Copy over any remaining data
			const idx_t next = MinValue(batch_size - target_values_offset, unpacked_data_count - unpacked_data_offset);
			if (next != 0) {
				auto previous = previous_value;
				const auto delta = static_cast<uint64_t>(min_delta);
				const auto unpacked = unpacked_data + unpacked_data_offset;
				idx_t i = 0;
				if constexpr (!SKIP_READ && is_exact_int) {
					// Sum both pairs of deltas independently before adding the preceding value.
					for (; i + 4 <= next; i += 4) {
						const auto values = unpacked + i;
						const auto first_delta = values[0] + delta;
						const auto first_pair_sum = first_delta + (values[1] + delta);
						const auto third_delta = values[2] + delta;
						const auto last_pair_sum = third_delta + (values[3] + delta);

						const auto base = static_cast<uint64_t>(previous);
						auto *output = target_values + target_values_offset + i;
						output[0] = static_cast<T>(base + first_delta);
						output[1] = static_cast<T>(base + first_pair_sum);
						output[2] = static_cast<T>(base + (first_pair_sum + third_delta));
						output[3] = static_cast<T>(base + (first_pair_sum + last_pair_sum));
						previous = static_cast<int64_t>(output[3]);
					}
				}
				for (; i < next; i++) {
					const auto &unpacked_value = unpacked[i];
					auto current_value = static_cast<T>(static_cast<uint64_t>(previous) + delta + unpacked_value);
					if (!SKIP_READ) {
						target_values[target_values_offset + i] = current_value;
					}
					previous = static_cast<int64_t>(current_value);
				}
				previous_value = previous;
				target_values_offset += next;
				unpacked_data_offset += next;
				continue;
			}

			// Move to next miniblock / block
			D_ASSERT(unpacked_data_offset == unpacked_data_count);
			D_ASSERT(miniblock_index < number_of_miniblocks_per_block);
			D_ASSERT(miniblock_offset <= number_of_values_in_a_miniblock);
			if (miniblock_offset == number_of_values_in_a_miniblock) {
				miniblock_offset = 0;
				if (++miniblock_index == number_of_miniblocks_per_block) {
					// <min delta> <list of bitwidths of miniblocks> <miniblocks>
					min_delta = ParquetDecodeUtils::ZigzagToInt(ParquetDecodeUtils::VarintDecode<uint64_t>(buffer_));
					buffer_.Available(number_of_miniblocks_per_block);
					list_of_bitwidths_relative_offset = buffer_.GetOffset();
					buffer_.UnsafeInc(number_of_miniblocks_per_block);
					miniblock_index = 0;
				}
			}

			const auto widths = buffer_.GetPtrAt(list_of_bitwidths_relative_offset);
			const auto width = Load<bitpacking_width_t>(widths + miniblock_index);
			const auto remaining = batch_size - target_values_offset;
			if (width == 0) {
				// All residuals are zero: generate or skip the arithmetic run without unpacking.
				const auto next = MinValue(remaining, number_of_values_in_a_miniblock - miniblock_offset);
				const auto delta = static_cast<uint64_t>(min_delta);
				if constexpr (is_exact_int) {
					using U = typename std::make_unsigned<T>::type;
					const auto base = static_cast<U>(previous_value);
					const auto step = static_cast<U>(delta);
					if constexpr (!SKIP_READ) {
						auto *output = target_values + target_values_offset;
						auto current = base;
						for (idx_t i = 0; i < next; i++) {
							current += step;
							output[i] = static_cast<T>(current);
						}
					}
					previous_value = static_cast<int64_t>(static_cast<T>(base + static_cast<U>(next) * step));
				} else {
					auto previous = previous_value;
					for (idx_t i = 0; i < next; i++) {
						auto current_value = static_cast<T>(static_cast<uint64_t>(previous) + delta);
						if constexpr (!SKIP_READ) {
							target_values[target_values_offset + i] = current_value;
						}
						previous = static_cast<int64_t>(current_value);
					}
					previous_value = previous;
				}
				miniblock_offset += next;
				target_values_offset += next;
				continue;
			}

			// Unpack up to 128 values within this miniblock. Only read the groups needed by this request,
			// preserving the final partial miniblock's padding and Finalize() behavior.
			const auto group_size = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
			const auto max_count =
			    MinValue<idx_t>(UNPACKED_CAPACITY, ((remaining + group_size - 1) / group_size) * group_size);
			unpacked_data_count = MinValue(max_count, number_of_values_in_a_miniblock - miniblock_offset);
			miniblock_offset += unpacked_data_count;
			ParquetDecodeUtils::BitUnpackAligned(buffer_, unpacked_data, unpacked_data_count, width);
			unpacked_data_offset = 0;
		}
		// Finalize relies on the cached remainder fitting within one physical bitpacking group.
		D_ASSERT(unpacked_data_count - unpacked_data_offset < BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE);
	}

private:
	ByteBuffer buffer_;
	const idx_t block_size_in_values;
	const idx_t number_of_miniblocks_per_block;
	const idx_t number_of_values_in_a_miniblock;
	const idx_t total_value_count;
	int64_t previous_value;

	bool is_first_value;
	idx_t read_values;

	//! Block stuff
	int64_t min_delta;
	idx_t miniblock_index;
	idx_t list_of_bitwidths_relative_offset;
	idx_t miniblock_offset;
	//! Four groups reach the 128-value bulk unpacker without crossing a miniblock.
	static constexpr idx_t UNPACKED_CAPACITY = 4 * BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	uint64_t unpacked_data[UNPACKED_CAPACITY];
	idx_t unpacked_data_offset;
	idx_t unpacked_data_count;
};
} // namespace duckdb
