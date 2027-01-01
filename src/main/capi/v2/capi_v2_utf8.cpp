#include "duckdb/main/capi_v2/capi_v2_internal.hpp"

#include "utf8proc_wrapper.hpp"

namespace duckdb::capiv2 {

auto ConvertIdentifierName(const char *name, idx_t name_length) -> std::string_view {
	auto bytes = Convert(name, name_length);
	if (!Utf8Proc::IsValid(bytes.data(), bytes.size())) {
		throw InvalidInputException("Identifier is not valid UTF-8");
	}
	return bytes;
}

std::string_view string_view_array::operator[](idx_t i) const {
	D_ASSERT(i < count);
	if (!ptrs) {
		return std::string_view();
	}
	if (!lengths) {
		throw InvalidInputException("string array lengths cannot be null when the array is not null");
	}
	if (!ptrs[i]) {
		if (lengths[i] > 0) {
			throw InvalidInputException("string array entry %llu is null with a non-zero length", i);
		}
		return std::string_view();
	}
	if (!Utf8Proc::IsValid(ptrs[i], lengths[i])) {
		throw InvalidInputException("string array entry %llu is not valid UTF-8", i);
	}
	return std::string_view(ptrs[i], lengths[i]);
}

} // namespace duckdb::capiv2

using namespace duckdb::capiv2;

DUCKDB_V2_ERROR duckdb_v2_utf8_validate(const char *text, idx_t text_length, duckdb_v2_error_info_handle *err) {
	return WithErrorHandler(err, [&]() {
		auto bytes = Convert(text, text_length);
		if (!duckdb::Utf8Proc::IsValid(bytes.data(), bytes.size())) {
			throw duckdb::InvalidInputException("Input is not valid UTF-8");
		}
	});
}

DUCKDB_V2_ERROR duckdb_v2_utf8_render_width(const char *text, idx_t text_length, bool is_valid_utf8, idx_t *out_width,
                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(out_width);
	return WithErrorHandler(err, [&]() {
		auto bytes = Convert(text, text_length);
		if (!is_valid_utf8 && !duckdb::Utf8Proc::IsValid(bytes.data(), bytes.size())) {
			throw duckdb::InvalidInputException("Input is not valid UTF-8");
		}
		idx_t width = 0;
		idx_t position = 0;
		while (position < bytes.size()) {
			// the width of a cluster is that of its first codepoint
			width += duckdb::Utf8Proc::RenderWidth(bytes.data(), bytes.size(), position);
			position = duckdb::Utf8Proc::NextGraphemeCluster(bytes.data(), bytes.size(), position);
		}
		*out_width = width;
	});
}

DUCKDB_V2_ERROR duckdb_v2_utf8_next_grapheme_cluster(const char *text, idx_t text_length, idx_t position,
                                                     idx_t *out_next_position, idx_t *out_width,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(text);
	DUCKDB_CHECK_ARG(out_next_position);
	DUCKDB_CHECK_ARG(out_width);
	return WithErrorHandler(err, [&]() {
		if (position >= text_length) {
			throw duckdb::InvalidInputException("Position %llu is not inside a text of %llu bytes", position,
			                                    text_length);
		}
		*out_width = duckdb::Utf8Proc::RenderWidth(text, text_length, position);
		*out_next_position = duckdb::Utf8Proc::NextGraphemeCluster(text, text_length, position);
	});
}
