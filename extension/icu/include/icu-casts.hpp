//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-casts.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "icu-datefunc.hpp"
#include "icu-vector.hpp"

namespace duckdb_icu {

//! The user data of the two functions a cast is registered from: tells the TRY_CAST function from the CAST function
struct CastInfo {
	bool is_try;
	//! The text of the type the cast converts to
	string target;
};

struct ICUCasts {
	//! Whether the `disable_timestamptz_casts` setting is on in the context
	static bool TimestampTZCastsDisabled(cxx::Context &context);

	//! The bind of a cast that depends on the time zone settings: reads the settings into the bind data.
	//! `disabled_message` refuses the cast when the casts without an explicit time zone are disabled.
	static void BindCastData(cxx::ScalarFunction::BindInput &input, const char *what,
	                         const string &disabled_message = string());

	//! Registers a cast that depends on the time zone settings, as a CAST and a TRY_CAST function sharing the
	//! callbacks. With `implicit`, the cast keeps the cost the binder gave the built-in conversion between the types.
	static void Register(const ICURegistration &reg, const string &source, const string &target, bool implicit,
	                     cxx::ScalarFunction::BindCallback bind, cxx::ScalarFunction::ExecCallback exec,
	                     cxx::ScalarFunction::InitCallback init = nullptr);

	//! The init of a cast that resolves the time zones of its rows: a calendar cache per thread
	static void InitCalendarCache(cxx::ScalarFunction::InitInput &input);
};

//! Writes the rows of a cast's output, NULLs and failures included. A failure in the TRY_CAST function leaves the row
//! NULL and is reported once all rows are written, which makes the engine see that not every row converted.
template <class WRITER>
class CastRows {
public:
	explicit CastRows(cxx::ScalarFunction::ExecInput &input)
	    : output(input.GetResult()), count(input.GetRowCount()), writer(output, count),
	      is_try(input.GetUserData<CastInfo>().is_try) {
	}

	WRITER &Writer() {
		return writer;
	}
	idx_t Count() const {
		return count;
	}
	//! Converts one row with `convert`, which writes it. A value that does not convert fails the row in the TRY_CAST
	//! function, which must write every row of the batch; any other error, such as running out of memory, aborts it.
	template <class CONVERT>
	void Convert(idx_t row, CONVERT &&convert) {
		if (!is_try) {
			convert();
			return;
		}
		try {
			convert();
		} catch (cxx::ConversionException &ex) {
			Fail(row, ex.what());
		} catch (cxx::OutOfRangeException &ex) {
			Fail(row, ex.what());
		} catch (cxx::InvalidInputException &ex) {
			Fail(row, ex.what());
		}
	}
	void SetNull(idx_t row) {
		writer.SetNull(row);
	}
	void Fail(idx_t row, const string &message) {
		if (!is_try) {
			throw ConversionException(message);
		}
		writer.SetNull(row);
		if (first_error.empty()) {
			first_error = message;
		}
	}
	void Finish() {
		if (!first_error.empty()) {
			throw ConversionException(first_error);
		}
	}

private:
	cxx::Vector output;
	idx_t count;
	WRITER writer;
	bool is_try;
	//! The text of the type the cast converts to
	string target;
	string first_error;
};

//! Converts every row of a cast: `fun(value, result, error)` returns true for a converted row, false with an error
//! for a failure, and false without one for a NULL
template <class SRC, class DST, class FUN>
void ExecuteCast(cxx::ScalarFunction::ExecInput &input, FUN &&fun) {
	CastRows<ResultWriter<DST>> rows(input);
	typename ArgReaderOf<SRC>::type values(input.GetArg(0));
	string error;
	for (idx_t row = 0; row < rows.Count(); row++) {
		if (!values.IsValid(row)) {
			rows.SetNull(row);
			continue;
		}
		rows.Convert(row, [&]() {
			DST result;
			error.clear();
			if (fun(values.Get(row), result, error)) {
				rows.Writer().Set(row, result);
			} else if (!error.empty()) {
				rows.Fail(row, error);
			} else {
				rows.SetNull(row);
			}
		});
	}
	rows.Finish();
}

struct ICUMakeDate : public ICUDateFunc {
	//! Returns false if the date of the instant in the calendar is not a valid DATE
	static bool TryOperation(Calendar *calendar, timestamp_tz_t instant, date_t &result);
	static date_t Operation(Calendar *calendar, timestamp_tz_t instant);
	static date_t ToDate(cxx::Context &context, timestamp_tz_t instant);
	static void AddCasts(const ICURegistration &reg);
};

struct ICUToTimeTZ : public ICUDateFunc {
	static dtime_tz_t Operation(Calendar *calendar, dtime_tz_t timetz);
	//! Returns false if the instant cannot be converted. If no error_message is provided, an out-of-range time zone
	//! offset throws, otherwise the error is written to error_message.
	static bool ToTimeTZ(Calendar *calendar, timestamp_tz_t instant, dtime_tz_t &result,
	                     string *error_message = nullptr);
	static void AddCasts(const ICURegistration &reg);
};

} // namespace duckdb_icu
