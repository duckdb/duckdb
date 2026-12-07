#include "grego.hpp"
#include "icu-casts.hpp"
#include "icu-datefunc.hpp"

namespace duckdb_icu {

//===--------------------------------------------------------------------===//
// Cast helpers
//===--------------------------------------------------------------------===//
bool ICUCasts::TimestampTZCastsDisabled(cxx::Context &context) {
	auto option = context.GetConfig().TryGetOption("disable_timestamptz_casts");
	return option && !option->value.IsNull() && option->value.Get<bool>();
}

void ICUCasts::BindCastData(cxx::ScalarFunction::BindInput &input, const char *what, const string &disabled_message) {
	auto &context = input.GetContext();
	if (!disabled_message.empty() && TimestampTZCastsDisabled(context)) {
		throw BinderException(disabled_message);
	}
	input.SetBindData<ICUDateFunc::BindData>(context);
}

void ICUCasts::InitCalendarCache(cxx::ScalarFunction::InitInput &input) {
	auto &info = input.GetBindData<ICUDateFunc::BindData>();
	input.SetInitData<ICUDateFunc::CalendarCacheState>(*info.calendar);
}

void ICUCasts::Register(const ICURegistration &reg, const string &source, const string &target, bool implicit,
                        cxx::ScalarFunction::BindCallback bind, cxx::ScalarFunction::ExecCallback exec,
                        cxx::ScalarFunction::InitCallback init) {
	auto source_type = reg.Type(source);
	auto target_type = reg.Type(target);
	auto make = [&](const string &name, bool is_try) {
		auto function = cxx::ScalarFunction::Create(reg.factory);
		function.SetName(name);
		function.GetSignature().AddParameter("value", source_type).SetReturnType(target_type);
		function.SetUserData<CastInfo>(CastInfo {is_try, target_type.ToText()});
		// the result depends on the TimeZone and Calendar settings
		function.SetStability(cxx::FunctionStability::CONSISTENT_WITHIN_QUERY);
		function.SetBindCallback(bind).SetExecCallback(exec);
		if (init) {
			function.SetInitCallback(init);
		}
		return function;
	};
	auto cast_function = make("icu_cast", false);
	auto try_function = make("icu_try_cast", true);
	auto cast = cxx::CastFunction::Create(reg.factory);
	cast.SetSourceType(source_type).SetTargetType(target_type).SetFunction(cast_function).SetTryFunction(try_function);
	if (implicit) {
		cast.SetImplicitCastCost(reg.factory.GetImplicitCastCost(source_type, target_type));
	}
	reg.extension.Register(cast);
}

//! The message of a failed conversion between two timestamp precisions, as the engine's casts write it
template <class SRC>
static string CastExceptionText(const SRC &input) {
	return "Type INT64 with value " + Timestamp::ToString(timestamp_t {Raw(input)}) +
	       " can't be cast to the destination type INT64";
}

static string CastExceptionText(const date_t &input) {
	return "Type INT32 with value " + Date::ToString(input) + " can't be cast to the destination type INT64";
}

//! The naive timestamp of the precision of a time zone type
template <class DST>
using NaiveOf =
    typename std::conditional<std::is_same<DST, timestamp_tz_ns_t>::value, timestamp_ns_t, timestamp_t>::type;

template <class SRC, class DST>
static bool TryCastToNaive(const SRC &input, DST &result) {
	return TryCastTimestamp(input, result);
}

template <class DST>
static bool TryCastToNaive(const date_t &input, DST &result) {
	return TryCastDate(input, result);
}

//===--------------------------------------------------------------------===//
// pg_timezone_names
//===--------------------------------------------------------------------===//
struct ICUTimeZoneData {
	ICUTimeZoneData() : now(Calendar::GetNow()) {
	}

	idx_t offset = 0;
	int64_t now;
};

static void ICUTimeZoneBind(cxx::TableFunction::BindInput &input) {
	auto &factory = input.GetContext().GetFactory();
	input.AddResultColumn("name", factory.ParseType("VARCHAR"));
	input.AddResultColumn("abbrev", factory.ParseType("VARCHAR"));
	input.AddResultColumn("utc_offset", factory.ParseType("INTERVAL"));
	input.AddResultColumn("is_dst", factory.ParseType("BOOLEAN"));
}

static void ICUTimeZoneInit(cxx::TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<ICUTimeZoneData>();
}

static void ICUTimeZoneFunction(cxx::TableFunction::ExecInput &input) {
	auto &data = input.GetGlobalState<ICUTimeZoneData>();
	const auto &names = TimeZone::GetAvailableIds();
	auto output = input.GetOutputChunk();
	const auto capacity = output.GetCapacity();

	auto name_col = output.GetVector(0);
	auto abbrev = output.GetVector(1);
	auto utc_offset = output.GetVector(2);
	auto is_dst = output.GetVector(3);
	auto utc_offset_data = utc_offset.GetDataMutable<interval_t>();
	auto is_dst_data = is_dst.GetDataMutable<bool>();

	idx_t index = 0;
	while (index < capacity && data.offset < names.size()) {
		//	The LONG name is the one we looked up
		const auto &long_id = names[data.offset++];

		//	We don't have the zone tree for determining abbreviated names,
		//	so the SHORT name is the shortest, lexicographically first equivalent TZ without a slash.
		auto short_id = long_id;
		for (const auto &eid : TimeZone::GetEquivalentIds(long_id)) {
			if (eid.find('/') != string::npos) {
				continue;
			}
			if (eid.size() < short_id.size() || (eid.size() == short_id.size() && eid < short_id)) {
				short_id = eid;
			}
		}

		auto tz = TimeZone::TryCreate(long_id);
		int32_t raw_offset_ms;
		int32_t dst_offset_ms;
		tz->GetOffset(data.now, raw_offset_ms, dst_offset_ms);

		name_col.AssignStringUnsafe(index, long_id);
		abbrev.AssignStringUnsafe(index, short_id);
		//	What PG reports is the total offset for today,
		//	which is the total offset (i.e., "raw") plus the DST offset.
		raw_offset_ms += dst_offset_ms;
		utc_offset_data[index] = Interval::FromMicro(int64_t(raw_offset_ms) * Interval::MICROS_PER_MSEC);
		is_dst_data[index] = dst_offset_ms != 0;
		++index;
	}
	for (idx_t col = 0; col < output.GetVectorCount(); col++) {
		output.GetVector(col).SetSize(index);
	}
}

//===--------------------------------------------------------------------===//
// From naive timestamps
//===--------------------------------------------------------------------===//
struct ICUFromNaiveTimestamp : public ICUDateFunc {
	//! Bounds in milliseconds, which can be wider than the shifts of the local times in the interval
	static void GetShiftRange(const TimeZone &tz, int64_t start_millis, int64_t end_millis, int64_t &lo_shift,
	                          int64_t &hi_shift) {
		int32_t min_offset;
		int32_t max_offset;
		tz.GetOffsetRangeFromLocal(start_millis, end_millis, min_offset, max_offset);
		lo_shift = -int64_t(max_offset);
		hi_shift = -int64_t(min_offset);
	}

	//! Shared by both forms: push the naive parts into the calendar, and recover the sub-millisecond remainder.
	static uint64_t SetTimeParts(Calendar *calendar, timestamp_t naive) {
		date_t local_date;
		dtime_t local_time;
		Timestamp::Convert(naive, local_date, local_time);

		int32_t year, mm, dd;
		Date::Convert(local_date, year, mm, dd);

		int32_t hr, mn, secs, frac;
		Time::Convert(local_time, hr, mn, secs, frac);
		const int32_t millis = frac / int32_t(Interval::MICROS_PER_MSEC);

		calendar->Set(CAL_YEAR, year);
		calendar->Set(CAL_MONTH, int32_t(mm - 1));
		calendar->Set(CAL_DATE, dd);
		calendar->Set(CAL_HOUR_OF_DAY, hr);
		calendar->Set(CAL_MINUTE, mn);
		calendar->Set(CAL_SECOND, secs);
		calendar->Set(CAL_MILLISECOND, millis);
		return uint64_t(frac % Interval::MICROS_PER_MSEC);
	}

	//! Non-throwing form, so a TRY_CAST can turn the failure into NULL rather than an error.
	static bool TryOperation(Calendar *calendar, timestamp_t naive, timestamp_tz_t &result, string &error) {
		if (!IsFinite(naive)) {
			result = timestamp_tz_t {naive.micros};
			return true;
		}
		const auto micros = SetTimeParts(calendar, naive);
		if (!TryGetTime(calendar, micros, result)) {
			error = "ICU date overflows timestamp range";
			return false;
		}
		return true;
	}

	static bool TryOperation(Calendar *calendar, timestamp_ns_t naive, timestamp_tz_ns_t &result, string &error) {
		if (!IsFinite(naive)) {
			result = timestamp_tz_ns_t {naive.nanos};
			return true;
		}

		int64_t micros;
		int64_t nanos;
		Timestamp::SplitTime(naive.nanos, Interval::NANOS_PER_MICRO, micros, nanos);
		timestamp_tz_t cast;
		if (!TryOperation(calendar, timestamp_t {micros}, cast, error)) {
			return false;
		}

		timestamp_ns_t scaled;
		if (!Timestamp::TryFromTimestampNanos(timestamp_t {cast.micros}, int32_t(nanos), scaled)) {
			error = "ICU date overflows timestamp_ns range";
			return false;
		}
		result = timestamp_tz_ns_t {scaled.nanos};
		return true;
	}

	static inline timestamp_tz_t Operation(Calendar *calendar, timestamp_t naive) {
		if (!IsFinite(naive)) {
			return timestamp_tz_t {naive.micros};
		}
		const auto micros = SetTimeParts(calendar, naive);
		return GetTime(calendar, micros);
	}

	static inline timestamp_tz_ns_t Operation(Calendar *calendar, timestamp_ns_t naive) {
		if (!IsFinite(naive)) {
			return timestamp_tz_ns_t {naive.nanos};
		}

		int64_t micros;
		int64_t nanos;
		Timestamp::SplitTime(naive.nanos, Interval::NANOS_PER_MICRO, micros, nanos);
		timestamp_t cast {Operation(calendar, timestamp_t {micros}).micros};

		timestamp_ns_t result;
		if (!Timestamp::TryFromTimestampNanos(cast, int32_t(nanos), result)) {
			throw ConversionException("ICU date overflows timestamp_ns range");
		}
		return timestamp_tz_ns_t {result.nanos};
	}

	static inline timestamp_tz_t Operation(Calendar *calendar, date_t naive) {
		if (naive.days == DATE_INFINITY) {
			return timestamp_tz_t {TIMESTAMP_INFINITY};
		}
		if (naive.days == DATE_NINFINITY) {
			return timestamp_tz_t {TIMESTAMP_NINFINITY};
		}
		return Operation(calendar, Timestamp::FromDatetime(naive, dtime_t {}));
	}

	template <class SRC, class DST>
	static void CastFromNaive(cxx::ScalarFunction::ExecInput &input) {
		auto &info = input.GetBindData<BindData>();
		CalendarPtr calendar(info.calendar->Copy());

		ExecuteCast<SRC, DST>(input, [&](SRC value, DST &result, string &error) {
			using NAIVE = NaiveOf<DST>;
			NAIVE naive;
			if (!TryCastToNaive(value, naive)) {
				error = CastExceptionText(value);
				return false;
			}
			// the zone shift can overflow, and a TRY_CAST must see that as NULL rather than an exception
			return TryOperation(calendar.get(), naive, result, error);
		});
	}

	static void BindCastFromNaive(cxx::ScalarFunction::BindInput &input) {
		ICUCasts::BindCastData(input, "TIMESTAMP to TIMESTAMPTZ",
		                       "Casting from TIMESTAMP to TIMESTAMP WITH TIME ZONE without an explicit time zone "
		                       "has been disabled  - use \"AT TIME ZONE ...\"");
	}

	static void AddCasts(const ICURegistration &reg) {
		auto add = [&](const string &source, const string &target, cxx::ScalarFunction::ExecCallback exec) {
			ICUCasts::Register(reg, source, target, true, BindCastFromNaive, exec);
		};
		add("TIMESTAMP", "TIMESTAMPTZ", CastFromNaive<timestamp_t, timestamp_tz_t>);
		add("TIMESTAMP_MS", "TIMESTAMPTZ", CastFromNaive<timestamp_ms_t, timestamp_tz_t>);
		add("TIMESTAMP_NS", "TIMESTAMPTZ", CastFromNaive<timestamp_ns_t, timestamp_tz_t>);
		add("TIMESTAMP_NS", "TIMESTAMPTZ_NS", CastFromNaive<timestamp_ns_t, timestamp_tz_ns_t>);
		add("TIMESTAMP_S", "TIMESTAMPTZ", CastFromNaive<timestamp_s_t, timestamp_tz_t>);
		add("DATE", "TIMESTAMPTZ", CastFromNaive<date_t, timestamp_tz_t>);
	}
};

//===--------------------------------------------------------------------===//
// To naive timestamps
//===--------------------------------------------------------------------===//
struct ICUToNaiveTimestamp : public ICUDateFunc {
	//! The smallest and largest shift in milliseconds over the interval of instants
	static void GetShiftRange(const TimeZone &tz, int64_t start_millis, int64_t end_millis, int64_t &lo_shift,
	                          int64_t &hi_shift) {
		int32_t min_offset;
		int32_t max_offset;
		tz.GetOffsetRange(start_millis, end_millis, min_offset, max_offset);
		lo_shift = min_offset;
		hi_shift = max_offset;
	}

	//! Non-throwing form, so a TRY_CAST can turn the failure into NULL rather than an error. The error text is
	//! returned for the throwing form, keeping both spellings identical.
	static bool TryOperation(Calendar *calendar, timestamp_tz_t instant, timestamp_t &naive, string &error) {
		if (!IsFinite(instant)) {
			naive = timestamp_t {instant.micros};
			return true;
		}

		// Extract the time zone parts
		auto micros = int32_t(SetTime(calendar, instant));
		const auto era = ExtractField(calendar, CAL_ERA);
		const auto year = ExtractField(calendar, CAL_YEAR);
		const auto mm = ExtractField(calendar, CAL_MONTH) + 1;
		const auto dd = ExtractField(calendar, CAL_DATE);

		const auto yyyy = era ? year : (-year + 1);
		date_t local_date;
		if (!Date::TryFromDate(yyyy, mm, dd, local_date)) {
			error = "Unable to convert TIMESTAMPTZ to local date";
			return false;
		}

		const auto hr = ExtractField(calendar, CAL_HOUR_OF_DAY);
		const auto mn = ExtractField(calendar, CAL_MINUTE);
		const auto secs = ExtractField(calendar, CAL_SECOND);
		const auto millis = ExtractField(calendar, CAL_MILLISECOND);

		micros += millis * int32_t(Interval::MICROS_PER_MSEC);
		dtime_t local_time = Time::FromTime(hr, mn, secs, micros);

		if (!Timestamp::TryFromDatetime(local_date, local_time, naive)) {
			error = "Unable to convert TIMESTAMPTZ to local TIMESTAMP";
			return false;
		}

		return true;
	}

	static inline timestamp_t Operation(Calendar *calendar, timestamp_tz_t instant) {
		timestamp_t naive;
		string error;
		if (!TryOperation(calendar, instant, naive, error)) {
			throw ConversionException(error);
		}
		return naive;
	}

	static bool TryOperation(Calendar *calendar, timestamp_tz_ns_t instant, timestamp_ns_t &result, string &error) {
		if (!IsFinite(instant)) {
			result = timestamp_ns_t {instant.nanos};
			return true;
		}

		int64_t micros;
		int64_t nanos;
		Timestamp::SplitTime(instant.nanos, Interval::NANOS_PER_MICRO, micros, nanos);
		timestamp_t cast;
		if (!TryOperation(calendar, timestamp_tz_t {micros}, cast, error)) {
			return false;
		}

		if (!Timestamp::TryFromTimestampNanos(cast, int32_t(nanos), result)) {
			error = "ICU date overflows timestamp_ns range";
			return false;
		}
		return true;
	}

	static inline timestamp_ns_t Operation(Calendar *calendar, timestamp_tz_ns_t instant) {
		timestamp_ns_t result;
		string error;
		if (!TryOperation(calendar, instant, result, error)) {
			throw ConversionException(error);
		}
		return result;
	}

	//! Rounds the local time micros * 1000 + nanos to microseconds, away from zero on ties like the other casts.
	//! The nanosecond value is not formed, as it can overflow int64 where the microsecond value does not.
	static timestamp_t RoundToMicros(timestamp_t micros, int32_t nanos) {
		// the nanoseconds are never negative, so a tie below zero stays on its microsecond to round away from zero
		const auto round_up = micros.micros >= 0 ? nanos >= 500 : nanos > 500;
		return timestamp_t {micros.micros + (round_up ? 1 : 0)};
	}

	template <class SRC, class DST>
	static void CastToNaive(cxx::ScalarFunction::ExecInput &input) {
		auto &info = input.GetBindData<BindData>();
		CalendarPtr calendar(info.calendar->Copy());

		ExecuteCast<SRC, DST>(input, [&](SRC value, DST &result, string &error) {
			if constexpr (std::is_same<SRC, timestamp_tz_ns_t>::value && std::is_same<DST, timestamp_t>::value) {
				if (IsFinite(value)) {
					// shift in microseconds: the local time can lie outside the timestamp_ns range
					timestamp_t micros_naive;
					int64_t micros;
					int64_t nanos;
					Timestamp::SplitTime(value.nanos, Interval::NANOS_PER_MICRO, micros, nanos);
					if (!TryOperation(calendar.get(), timestamp_tz_t {micros}, micros_naive, error)) {
						return false;
					}
					result = RoundToMicros(micros_naive, int32_t(nanos));
					return true;
				}
			}
			// the zone shift itself can fail, and a TRY_CAST must see that as NULL rather than an exception
			NaiveOf<typename std::conditional<std::is_same<SRC, timestamp_tz_ns_t>::value, timestamp_tz_ns_t,
			                                  timestamp_tz_t>::type>
			    naive;
			if (!TryOperation(calendar.get(), value, naive, error)) {
				return false;
			}
			if (!TryCastTimestamp(naive, result)) {
				error = "Could not convert Timestamp to higher precision.";
				return false;
			}
			return true;
		});
	}

	static void BindCastToNaive(cxx::ScalarFunction::BindInput &input) {
		auto target = input.GetUserData<CastInfo>().target;
		ICUCasts::BindCastData(input, ("TIMESTAMPTZ to " + target).c_str(),
		                       "Casting from TIMESTAMP WITH TIME ZONE to " + target +
		                           " without an explicit time zone has been disabled  - use \"AT TIME ZONE ...\"");
	}

	static void AddCasts(const ICURegistration &reg) {
		auto add = [&](const string &source, const string &target, cxx::ScalarFunction::ExecCallback exec) {
			ICUCasts::Register(reg, source, target, true, BindCastToNaive, exec);
		};
		add("TIMESTAMPTZ", "TIMESTAMP", CastToNaive<timestamp_tz_t, timestamp_t>);
		add("TIMESTAMPTZ", "TIMESTAMP_MS", CastToNaive<timestamp_tz_t, timestamp_ms_t>);
		add("TIMESTAMPTZ", "TIMESTAMP_NS", CastToNaive<timestamp_tz_t, timestamp_ns_t>);
		add("TIMESTAMPTZ", "TIMESTAMP_S", CastToNaive<timestamp_tz_t, timestamp_s_t>);

		add("TIMESTAMPTZ_NS", "TIMESTAMP", CastToNaive<timestamp_tz_ns_t, timestamp_t>);
		add("TIMESTAMPTZ_NS", "TIMESTAMP_NS", CastToNaive<timestamp_tz_ns_t, timestamp_ns_t>);
	}
};

//===--------------------------------------------------------------------===//
// current_localtimestamp, current_localtime
//===--------------------------------------------------------------------===//
struct ICULocalTimestampFunc : public ICUDateFunc {
	struct BindDataNow : public BindData {
		explicit BindDataNow(cxx::Context &context) : BindData(context), now(TransactionStartTime(context)) {
		}

		bool operator==(const BindDataNow &other) const {
			return now.micros == other.now.micros && BindData::operator==(other);
		}

		timestamp_tz_t now;
	};

	static void BindNow(cxx::ScalarFunction::BindInput &input) {
		input.SetBindData<BindDataNow>(input.GetContext());
	}

	static timestamp_t GetLocalTimestamp(cxx::ScalarFunction::ExecInput &input) {
		auto &info = input.GetBindData<BindDataNow>();
		CalendarPtr calendar_ptr(info.calendar->Copy());
		return ICUToNaiveTimestamp::Operation(calendar_ptr.get(), info.now);
	}

	static void Execute(cxx::ScalarFunction::ExecInput &input) {
		const auto local = GetLocalTimestamp(input);
		cxx::ScalarExecutor::Execute<timestamp_t>(input, [&]() { return local; });
	}

	static void ExecuteTime(cxx::ScalarFunction::ExecInput &input) {
		const auto local = Timestamp::GetTime(GetLocalTimestamp(input));
		cxx::ScalarExecutor::Execute<dtime_t>(input, [&]() { return local; });
	}

	static void AddFunction(const ICURegistration &reg, const string &name, const string &type,
	                        cxx::ScalarFunction::ExecCallback exec) {
		auto function = reg.Scalar(name, {}, type);
		function.SetBindCallback(BindNow).SetExecCallback(exec);
		// the bind reads the start of the transaction
		function.SetStability(cxx::FunctionStability::CONSISTENT_WITHIN_QUERY);
		reg.extension.Register(function);
	}
};

//===--------------------------------------------------------------------===//
// TIME WITH TIME ZONE
//===--------------------------------------------------------------------===//
dtime_tz_t ICUToTimeTZ::Operation(Calendar *calendar, dtime_tz_t timetz) {
	// Normalise to +00:00, add TZ offset, then set offset to TZ
	auto time = Time::NormalizeTimeTZ(timetz);

	auto offset = GetTimeTZOffset(calendar);

	date_t date;
	time = Interval::Add(time, Interval::Make(0, 0, offset * Interval::MICROS_PER_SEC), date);
	return dtime_tz_t(time.micros, offset);
}

bool ICUToTimeTZ::ToTimeTZ(Calendar *calendar, timestamp_tz_t instant, dtime_tz_t &result, string *error_message) {
	if (!IsFinite(instant)) {
		if (error_message) {
			*error_message = "Can't get TIME of infinite TIMESTAMP";
		}
		return false;
	}

	//	Time in current TZ
	auto micros = int32_t(SetTime(calendar, instant));
	const auto hour = ExtractField(calendar, CAL_HOUR_OF_DAY);
	const auto minute = ExtractField(calendar, CAL_MINUTE);
	const auto second = ExtractField(calendar, CAL_SECOND);
	const auto millis = ExtractField(calendar, CAL_MILLISECOND);
	micros += millis * int32_t(Interval::MICROS_PER_MSEC);
	if (!Time::IsValidTime(hour, minute, second, micros)) {
		return false;
	}
	const auto time = Time::FromTime(hour, minute, second, micros);

	//	Offset in current TZ
	int32_t offset;
	if (!error_message) {
		offset = GetTimeTZOffset(calendar);
	} else if (!TryGetTimeTZOffset(calendar, offset)) {
		*error_message = TimeTZOffsetError(offset);
		return false;
	}

	result = dtime_tz_t(time.micros, offset);
	return true;
}

static void CastToTimeTZ(cxx::ScalarFunction::ExecInput &input) {
	auto &info = input.GetBindData<ICUDateFunc::BindData>();
	CalendarPtr calendar(info.calendar->Copy());
	ExecuteCast<timestamp_tz_t, dtime_tz_t>(input, [&](timestamp_tz_t value, dtime_tz_t &result, string &error) {
		return ICUToTimeTZ::ToTimeTZ(calendar.get(), value, result, &error);
	});
}

static void CastFromTime(cxx::ScalarFunction::ExecInput &input) {
	auto &info = input.GetBindData<ICUDateFunc::BindData>();
	CalendarPtr calendar(info.calendar->Copy());

	// Read the session UTC offset (with DST) from the calendar.
	// This mirrors the no-offset branch of the VARCHAR to TIMETZ cast so that
	// '00:00:00'::TIME::TIMETZ matches '00:00:00'::TIMETZ.
	int32_t offset;
	string offset_error;
	if (!ICUDateFunc::TryGetTimeTZOffset(calendar.get(), offset)) {
		offset_error = ICUDateFunc::TimeTZOffsetError(offset);
	}
	ExecuteCast<dtime_t, dtime_tz_t>(input, [&](dtime_t value, dtime_tz_t &result, string &error) {
		if (!offset_error.empty()) {
			error = offset_error;
			return false;
		}
		result = dtime_tz_t(value.micros, offset);
		return true;
	});
}

static void BindCastToTimeTZ(cxx::ScalarFunction::BindInput &input) {
	ICUCasts::BindCastData(input, "TIMESTAMPTZ to TIMETZ");
}

static void BindCastFromTime(cxx::ScalarFunction::BindInput &input) {
	ICUCasts::BindCastData(input, "TIME to TIMETZ");
}

void ICUToTimeTZ::AddCasts(const ICURegistration &reg) {
	ICUCasts::Register(reg, "TIMESTAMPTZ", "TIMETZ", true, BindCastToTimeTZ, CastToTimeTZ);
	ICUCasts::Register(reg, "TIME", "TIMETZ", true, BindCastFromTime, CastFromTime);
}

//===--------------------------------------------------------------------===//
// timezone(zone, ts)
//===--------------------------------------------------------------------===//
struct ICUTimeZoneFunc : public ICUDateFunc {
	//! The settings of a call and the zone of its first argument, if that is a constant naming a known zone
	struct BindDataZone : public BindData {
		BindDataZone(cxx::Context &context, unique_ptr<TimeZone> zone_p) : BindData(context), zone(std::move(zone_p)) {
		}

		unique_ptr<TimeZone> zone;

		bool operator==(const BindDataZone &other) const {
			if (!BindData::operator==(other) || bool(zone) != bool(other.zone)) {
				return false;
			}
			return !zone || zone->Equals(*other.zone);
		}
	};

	static void BindZone(cxx::ScalarFunction::BindInput &input) {
		unique_ptr<TimeZone> zone;
		auto zone_value = input.TryGetConstantArgument(0);
		if (zone_value && !zone_value->IsNull()) {
			// an unknown zone fails when the function runs
			string zone_name(zone_value->Get<cxx::varchar_t>().view());
			string error;
			zone = ICUHelpers::GetTimeZone(zone_name, &error);
		}
		input.SetBindData<BindDataZone>(input.GetContext(), std::move(zone));
	}

	static void InitZoneCalendarCache(cxx::ScalarFunction::InitInput &input) {
		auto &info = input.GetBindData<BindDataZone>();
		input.SetInitData<CalendarCacheState>(*info.calendar);
	}

	template <typename OP, typename SRC, typename DST>
	static void PropagateStatistics(cxx::ScalarFunction::StatsInput &input) {
		// the result is built from calendar fields, which only the Gregorian calendar maps back to a shift
		auto &info = input.GetBindData<BindDataZone>();
		if (!info.zone || !StringUtil::Equals(info.calendar->GetType(), "gregorian")) {
			return;
		}
		int64_t min;
		int64_t max;
		// infinite arguments pass through unshifted, and -infinity can lie between finite bounds
		if (!TryGetTimestampBounds(input.GetArgStats(1), min, max) || !IsFinite(Make<SRC>(min)) ||
		    !IsFinite(Make<SRC>(max)) || max < min || HoldsNegativeInfinity(min, max)) {
			return;
		}

		// a value is shifted with the offset of the microsecond that holds it, and the offsets change on whole seconds
		constexpr auto PER_MILLI = TimestampTraits<SRC>::PRECISION / Interval::MSECS_PER_SEC;
		int64_t lo_shift;
		int64_t hi_shift;
		OP::GetShiftRange(*info.zone, datetime::FloorDiv::Divide(min, PER_MILLI),
		                  datetime::FloorDiv::Divide(max, PER_MILLI), lo_shift, hi_shift);
		int64_t lo;
		int64_t hi;
		if (!TryAdd(min, lo_shift * PER_MILLI, lo) || !TryAdd(max, hi_shift * PER_MILLI, hi) ||
		    !IsFinite(Make<DST>(lo)) || !IsFinite(Make<DST>(hi))) {
			return;
		}
		// a shift onto -infinity is an error rather than a value
		if (HoldsNegativeInfinity(lo, hi)) {
			return;
		}
		auto &factory = input.GetContext().GetFactory();
		vector<pair<string, cxx::Value>> bounds;
		bounds.emplace_back("min", cxx::Value::Create(factory, Make<DST>(lo)));
		bounds.emplace_back("max", cxx::Value::Create(factory, Make<DST>(hi)));
		auto result = input.GetResultStats();
		result.SetValue(cxx::Value::CreateStruct(factory, bounds));
		result.SetCanHaveNull(input.GetArgStats(0).CanHaveNull() || input.GetArgStats(1).CanHaveNull());
	}

	template <typename OP, typename SRC, typename DST>
	static void Execute(cxx::ScalarFunction::ExecInput &input) {
		auto &cache = input.GetInitData<CalendarCacheState>();

		// Two cases: constant TZ, variable TZ
		auto tz_vec = input.GetArg(0);
		Calendar *constant_calendar = nullptr;
		if (tz_vec.GetVectorType() == cxx::VectorType::CONSTANT) {
			cxx::VectorReader<std::string_view> tz(tz_vec);
			if (tz.IsValid(0)) {
				constant_calendar = cache.GetCalendar(tz.Get(0));
			}
		}
		cxx::ScalarExecutor::Execute<std::optional<DST>, std::string_view, SRC>(
		    input, [&](std::string_view tz_id, SRC ts) -> std::optional<DST> {
			    if (constant_calendar) {
				    return OP::Operation(constant_calendar, ts);
			    }
			    if (IsFinite(ts)) {
				    return OP::Operation(cache.GetCalendar(tz_id), ts);
			    }
			    return Make<DST>(Raw(ts));
		    });
	}

	static void ExecuteTimeTZ(cxx::ScalarFunction::ExecInput &input) {
		auto &cache = input.GetInitData<CalendarCacheState>();
		cxx::ScalarExecutor::Execute<std::optional<uint64_t>, std::string_view, uint64_t>(
		    input, [&](std::string_view tz_id, uint64_t bits) -> std::optional<uint64_t> {
			    return ICUToTimeTZ::Operation(cache.GetCalendar(tz_id), dtime_tz_t(bits)).GetBits();
		    });
	}

	static void AddFunction(const ICURegistration &reg, const string &name) {
		auto add = [&](const string &param, const string &type, const string &result_type,
		               cxx::ScalarFunction::ExecCallback exec, cxx::ScalarFunction::StatsCallback stats = nullptr) {
			auto function = reg.Scalar(name, {{"timezone", "VARCHAR"}, {param, type}}, result_type);
			if (stats) {
				// the statistics read the zone of a constant argument, which the bind resolves
				function.SetBindCallback(BindZone).SetInitCallback(InitZoneCalendarCache).SetStatsCallback(stats);
			} else {
				function.SetBindCallback(Bind).SetInitCallback(InitCalendarCache);
			}
			function.SetExecCallback(exec);
			function.SetStability(cxx::FunctionStability::CONSISTENT_WITHIN_QUERY);
			reg.extension.Register(function);
		};
		add("timestamp", "TIMESTAMP", "TIMESTAMPTZ", Execute<ICUFromNaiveTimestamp, timestamp_t, timestamp_tz_t>,
		    PropagateStatistics<ICUFromNaiveTimestamp, timestamp_t, timestamp_tz_t>);
		add("timestamp", "TIMESTAMPTZ", "TIMESTAMP", Execute<ICUToNaiveTimestamp, timestamp_tz_t, timestamp_t>,
		    PropagateStatistics<ICUToNaiveTimestamp, timestamp_tz_t, timestamp_t>);
		add("timestamp", "TIMETZ", "TIMETZ", ExecuteTimeTZ);
		add("timestamp", "TIMESTAMP_NS", "TIMESTAMPTZ_NS",
		    Execute<ICUFromNaiveTimestamp, timestamp_ns_t, timestamp_tz_ns_t>,
		    PropagateStatistics<ICUFromNaiveTimestamp, timestamp_ns_t, timestamp_tz_ns_t>);
		add("timestamp", "TIMESTAMPTZ_NS", "TIMESTAMP_NS",
		    Execute<ICUToNaiveTimestamp, timestamp_tz_ns_t, timestamp_ns_t>,
		    PropagateStatistics<ICUToNaiveTimestamp, timestamp_tz_ns_t, timestamp_ns_t>);
		add("date", "DATE", "TIMESTAMPTZ", ExecuteDate);
	}

	static void ExecuteDate(cxx::ScalarFunction::ExecInput &input) {
		auto &cache = input.GetInitData<CalendarCacheState>();
		cxx::ScalarExecutor::Execute<std::optional<timestamp_tz_t>, std::string_view, date_t>(
		    input, [&](std::string_view tz_id, date_t date) -> std::optional<timestamp_tz_t> {
			    if (IsFinite(date)) {
				    return ICUFromNaiveTimestamp::Operation(cache.GetCalendar(tz_id), date);
			    }
			    return ICUFromNaiveTimestamp::Operation(nullptr, date);
		    });
	}
};

timestamp_tz_t ICUDateFunc::FromNaive(Calendar *calendar, timestamp_t naive) {
	return ICUFromNaiveTimestamp::Operation(calendar, naive);
}

bool ICUDateFunc::TryFromNaive(Calendar *calendar, timestamp_t naive, timestamp_tz_t &result, string &error) {
	return ICUFromNaiveTimestamp::TryOperation(calendar, naive, result, error);
}

void RegisterICUTimeZoneFunctions(const ICURegistration &reg) {
	//	Table functions
	auto tz_names = cxx::TableFunction::Create(reg.factory);
	tz_names.SetStability(cxx::FunctionStability::CONSISTENT);
	tz_names.SetName("pg_timezone_names")
	    .SetBindCallback(ICUTimeZoneBind)
	    .SetInitGlobalCallback(ICUTimeZoneInit)
	    .SetExecCallback(ICUTimeZoneFunction);
	reg.extension.Register(tz_names);

	//	Scalar functions
	ICUTimeZoneFunc::AddFunction(reg, "timezone");
	ICULocalTimestampFunc::AddFunction(reg, "current_localtimestamp", "TIMESTAMP", ICULocalTimestampFunc::Execute);
	ICULocalTimestampFunc::AddFunction(reg, "current_localtime", "TIME", ICULocalTimestampFunc::ExecuteTime);

	// 	Casts
	ICUFromNaiveTimestamp::AddCasts(reg);
	ICUToNaiveTimestamp::AddCasts(reg);
	ICUToTimeTZ::AddCasts(reg);
}

} // namespace duckdb_icu
