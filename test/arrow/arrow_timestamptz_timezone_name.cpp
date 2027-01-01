#include "catch.hpp"

#include "arrow/arrow_test_helper.hpp"
#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/string_util.hpp"

using namespace duckdb;

namespace {

// Arrow names a time zone either as a tz database name or as an offset of the form "+hh:mm"/"-hh:mm",
// so a client looks the name up in the tz database unless it reads as an offset. These tests read the
// format string of an exported TIMESTAMPTZ column for a session in each shape of time zone.

string ExportedFormat(Connection &con, const LogicalType &type) {
	auto client_properties = con.context->GetClientProperties();
	ArrowSchema schema;
	schema.Init();
	vector<LogicalType> types = {type};
	vector<string> names = {"ts"};
	ArrowConverter::ToArrowSchema(&schema, types, names, client_properties);
	REQUIRE(schema.n_children == 1);
	string format = schema.children[0]->format;
	schema.release(&schema);
	return format;
}

void SetTimeZone(Connection &con, const string &time_zone) {
	auto result = con.Query("SET TimeZone='" + time_zone + "'");
	REQUIRE_NO_FAIL(*result);
}

//! Seconds east of UTC that the session applies, as DuckDB itself reports it
int64_t SessionOffsetSeconds(Connection &con) {
	auto result = con.Query("SELECT date_part('timezone', TIMESTAMPTZ '2027-01-01 00:00:00+00')");
	REQUIRE_NO_FAIL(*result);
	auto chunk = result->Fetch();
	REQUIRE(chunk);
	REQUIRE(chunk->size() == 1);
	return chunk->GetValue(0, 0).GetValue<int64_t>();
}

string OffsetName(int64_t offset_seconds) {
	const auto seconds = offset_seconds < 0 ? -offset_seconds : offset_seconds;
	return StringUtil::Format("%s%02d:%02d", offset_seconds < 0 ? "-" : "+", seconds / 3600, seconds / 60 % 60);
}

} // namespace

TEST_CASE("Test TIMESTAMPTZ Arrow export of a fixed offset time zone", "[arrow]") {
	DuckDB db(nullptr);
	if (!db.ExtensionIsLoaded("icu")) {
		return;
	}
	Connection con(db);

	// every spelling of a fixed offset a session can hold, with the offset Arrow carries for it
	const vector<std::pair<string, string>> offsets = {
	    {"GMT+05:30", "+05:30"},    {"GMT-03:30", "-03:30"}, {"GMT+0530", "+05:30"},  {"GMT-0330", "-03:30"},
	    {"GMT+5", "+05:00"},        {"GMT+05", "+05:00"},    {"gmt+05:30", "+05:30"}, {"GMT+14", "+14:00"},
	    {"GMT-14", "-14:00"},       {"GMT+0", "+00:00"},     {"GMT-0", "+00:00"},     {"GMT-00:30", "-00:30"},
	    {"GMT+05:30:00", "+05:30"}, {"GMT+130", "+01:30"},   {"GMT-230", "-02:30"},   {"GMT+530", "+05:30"},
	    {"GMT+053000", "+05:30"},   {"GMT+5:30", "+05:30"},  {"GMT+53000", "+05:30"}};
	for (const auto &offset : offsets) {
		INFO("session time zone " << offset.first);
		SetTimeZone(con, offset.first);
		REQUIRE(ExportedFormat(con, LogicalType::TIMESTAMP_TZ) == "tsu:" + offset.second);
		REQUIRE(ExportedFormat(con, LogicalType::TIMESTAMP_TZ_NS) == "tsn:" + offset.second);
		// the offset Arrow carries is the offset the session applies, sign included
		REQUIRE(offset.second == OffsetName(SessionOffsetSeconds(con)));
	}
}

TEST_CASE("Test TIMESTAMPTZ Arrow export of a tz database time zone", "[arrow]") {
	DuckDB db(nullptr);
	if (!db.ExtensionIsLoaded("icu")) {
		return;
	}
	Connection con(db);

	// a tz database name is already what Arrow asks for, and carries transitions an offset cannot
	const vector<string> names = {"UTC",       "America/New_York",   "Asia/Kolkata", "Europe/London",
	                              "Etc/GMT-5", "Etc/GMT+5",          "Etc/UTC",      "GMT",
	                              "GMT0",      "Australia/Lord_Howe"};
	for (const auto &name : names) {
		INFO("session time zone " << name);
		SetTimeZone(con, name);
		REQUIRE(ExportedFormat(con, LogicalType::TIMESTAMP_TZ) == "tsu:" + name);
		REQUIRE(ExportedFormat(con, LogicalType::TIMESTAMP_TZ_NS) == "tsn:" + name);
	}
}

TEST_CASE("Test TIMESTAMPTZ Arrow export of an offset with seconds", "[arrow]") {
	DuckDB db(nullptr);
	if (!db.ExtensionIsLoaded("icu")) {
		return;
	}
	Connection con(db);

	// Arrow's offset form holds hours and minutes only, so an offset with seconds keeps its name
	// rather than being exported as an offset that is 15 seconds away from the one the session applies
	SetTimeZone(con, "GMT+05:30:15");
	REQUIRE(SessionOffsetSeconds(con) == 19815);
	REQUIRE(ExportedFormat(con, LogicalType::TIMESTAMP_TZ) == "tsu:GMT+05:30:15");
	REQUIRE(ExportedFormat(con, LogicalType::TIMESTAMP_TZ_NS) == "tsn:GMT+05:30:15");
}
