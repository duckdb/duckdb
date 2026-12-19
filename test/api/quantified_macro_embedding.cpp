#include "duckdb.hpp"

#include <cstdlib>
#include <exception>
#include <iostream>
#include <string>
#include <thread>

int main() {
	bool reached_depth_limit = false;
	std::thread caller([&reached_depth_limit] {
		try {
			duckdb::DuckDB db;
			duckdb::Connection connection(db);
			connection.Query("SET enable_macro_dependencies = true")->ThrowIfError();
			connection.Query("CREATE MACRO recursive_any(x) AS recursive_any(x) = ANY([x])")->ThrowIfError();

			auto result = connection.Query("SELECT recursive_any(1)");
			if (!result->HasError()) {
				std::cerr << "Recursive quantified macro unexpectedly succeeded\n";
				return;
			}
			if (result->GetErrorType() != duckdb::ExceptionType::BINDER ||
			    result->GetError().find("Max expression depth limit") == std::string::npos) {
				std::cerr << "Expected a binder expression depth error, got " << result->GetError() << '\n';
				return;
			}
			reached_depth_limit = true;
		} catch (const std::exception &ex) {
			std::cerr << ex.what() << '\n';
		}
	});
	caller.join();
	return reached_depth_limit ? EXIT_SUCCESS : EXIT_FAILURE;
}
