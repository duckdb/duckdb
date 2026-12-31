#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/serialization_data.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

Serializer::Serializer() = default;

Serializer::Serializer(SerializationOptions options_p) : options(std::move(options_p)) {
}

Serializer::~Serializer() = default;

SerializationData &Serializer::GetSerializationData() {
	if (!data) {
		data = make_uniq<SerializationData>();
	}
	return *data;
}

void Serializer::SetSerializationData(const SerializationData &other) {
	if (data) {
		*data = other;
	} else {
		data = make_uniq<SerializationData>(other);
	}
}

template <>
void Serializer::WriteValue(const vector<bool> &vec) {
	auto count = vec.size();
	OnListBegin(count);
	for (auto item : vec) {
		WriteValue(item);
	}
	OnListEnd();
}

template <>
void Serializer::WritePropertyWithDefault<Value>(const field_id_t field_id, const char *tag, const Value &value,
                                                 const Value &default_value) {
	// If current value is default, don't write it
	if (!options.serialize_default_values && ValueOperations::NotDistinctFrom(value, default_value)) {
		OnOptionalPropertyBegin(field_id, tag, false);
		OnOptionalPropertyEnd(false);
		return;
	}
	OnOptionalPropertyBegin(field_id, tag, true);
	WriteValue(value);
	OnOptionalPropertyEnd(true);
}

void Serializer::List::WriteElement(data_ptr_t ptr, idx_t size) {
	serializer.WriteDataPtr(ptr, size);
}

} // namespace duckdb
