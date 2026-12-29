#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/system_schema_entry.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/catalog/default/default_generator.hpp"
#include "duckdb/common/string_util.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

namespace {

//! Mimics an extension generator (e.g. spatial's PROJ-backed one) that parses the code of an
//! AUTH:CODE entry name numerically and fails on named codes such as OGC:CRS84
class NumericOnlyCoordinateSystemGenerator : public DefaultGenerator {
public:
	explicit NumericOnlyCoordinateSystemGenerator(Catalog &catalog) : DefaultGenerator(catalog) {
	}

	unique_ptr<CatalogEntry> CreateDefaultEntry(CatalogTransaction transaction, const Identifier &entry_name) override {
		auto parts = StringUtil::Split(entry_name.GetIdentifierName(), ":");
		if (parts.size() != 2) {
			return nullptr;
		}
		// throws std::invalid_argument for non-numeric codes, like PROJ does
		(void)std::stoi(parts[1]);
		return nullptr;
	}

	vector<Identifier> GetDefaultEntries() override {
		return {};
	}
};

} // namespace

TEST_CASE("Default coordinate systems survive a default-generator replacement", "[catalog]") {
	DuckDB db(nullptr);
	Connection con(db);

	// replace the coordinate-system default generator before any CRS has been resolved,
	// like LOAD spatial does
	auto &instance = *db.instance;
	auto system_transaction = CatalogTransaction::GetSystemTransaction(instance);
	auto &catalog = Catalog::GetSystemCatalog(instance);
	auto &schema = catalog.GetSchema(system_transaction, Identifier::DefaultSchema());
	auto &system_schema = schema.Cast<SystemSchemaEntry>();
	system_schema.SetDefaultGenerator(CatalogType::COORDINATE_SYSTEM_ENTRY,
	                                  make_uniq<NumericOnlyCoordinateSystemGenerator>(catalog));

	// named default CRS codes must still resolve by name
	auto result = con.Query("SELECT 'POINT(0 0)'::GEOMETRY::GEOMETRY('OGC:CRS84')");
	REQUIRE_NO_FAIL(*result);

	result = con.Query("SELECT 'POINT(0 0)'::GEOMETRY::GEOMETRY('OGC:CRS83')");
	REQUIRE_NO_FAIL(*result);

	// and they are still listed
	result = con.Query("SELECT count(*) FROM duckdb_coordinate_systems() WHERE crs_name IN ('OGC:CRS84', 'OGC:CRS83')");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
}
