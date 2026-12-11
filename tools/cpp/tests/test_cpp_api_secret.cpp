#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"

#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API tests: Secret and SecretFunction. A secret type of our own,
// created with CREATE SECRET, looked up by path and name, created from code.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

// What the create callback saw, carried in its user data.
struct SecretCalls {
	idx_t calls = 0;
	std::string last_provider;
};

SecretCalls *registered_calls = nullptr;

// Copies the token of the statement, redacting it, and notes where it came from.
void CreateTokenSecret(SecretFunction::CreateInput &input) {
	auto &calls = input.GetUserData<SecretCalls>();
	registered_calls = &calls;
	calls.calls++;
	calls.last_provider = input.GetInput().GetProvider();

	auto token = input.GetInput().GetValue("token");
	if (!token || token->IsNull()) {
		throw InvalidInputException("a cpp_token secret needs a token");
	}
	auto &factory = input.GetContext().GetFactory();
	auto &output = input.GetOutput();
	output.SetValue("token", *token).AddRedactedKey("token");
	output.SetValue("origin", Value::Create(factory, varchar_t("callback")));
	auto region = input.GetInput().GetValue("region");
	if (region) {
		output.SetValue("region", *region);
	}
}

void RegisterTokenSecret(Connection &conn) {
	auto &factory = conn.GetFactory();
	auto function = SecretFunction::Create(factory);
	function.SetType("cpp_token")
	    .SetProvider("config")
	    .SetDefault()
	    .AddNamedParameter("token", factory.ParseType("VARCHAR"))
	    .AddNamedParameter("region", factory.ParseType("VARCHAR"))
	    .SetCreateCallback(CreateTokenSecret)
	    .SetUserData<SecretCalls>();
	conn.Register(function);
}

std::string ValueText(const std::optional<Value> &value) {
	REQUIRE(value.has_value());
	return value->ToText();
}

} // namespace

TEST_CASE("Stable C++API: a secret function builds CREATE SECRET secrets", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterTokenSecret(conn);

	registered_calls = nullptr;
	conn.Execute("CREATE SECRET my_secret (TYPE cpp_token, token 'abc', region 'eu')").Drain();
	REQUIRE(registered_calls != nullptr);
	REQUIRE(registered_calls->calls == 1);
	REQUIRE(registered_calls->last_provider == "config");

	// The default provider is used when the statement names none, and an option the callback refuses fails the
	// statement
	REQUIRE_THROWS_AS(conn.Execute("CREATE SECRET no_token (TYPE cpp_token)").Drain(), InvalidInputException);
	REQUIRE(registered_calls->calls == 2);

	auto secret = conn.GetSecretByName("my_secret");
	REQUIRE(secret.has_value());
	REQUIRE(secret->GetType() == "cpp_token");
	REQUIRE(secret->GetProvider() == "config");
	REQUIRE(secret->GetName() == "my_secret");
	REQUIRE(ValueText(secret->GetValue("token")) == "abc");
	REQUIRE(ValueText(secret->GetValue("ORIGIN")) == "callback");
	REQUIRE(ValueText(secret->GetValue("region")) == "eu");
	REQUIRE(!secret->GetValue("missing").has_value());
	REQUIRE(secret->IsKeyRedacted("token"));
	REQUIRE(!secret->IsKeyRedacted("region"));
	REQUIRE(secret->GetKeys().size() == 3);

	REQUIRE(!conn.GetSecretByName("no_such_secret").has_value());

	// The statement-level view hides the redacted key
	std::string secret_string;
	{
		auto result = conn.Execute("SELECT secret_string FROM duckdb_secrets()");
		while (auto chunk = result.FetchChunk()) {
			auto view = chunk.GetVector(0).GetView();
			REQUIRE(chunk.GetRowCount() == 1);
			secret_string = std::string(view.Data<varchar_t>()[view.SelAt(0)].view());
		}
	}
	REQUIRE(secret_string.find("token=redacted") != std::string::npos);
	REQUIRE(secret_string.find("abc") == std::string::npos);
}

TEST_CASE("Stable C++API: secrets are looked up by the scope that matches a path", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterTokenSecret(conn);

	conn.Execute("CREATE SECRET broad (TYPE cpp_token, token 'broad', SCOPE 'cpp://bucket')").Drain();
	conn.Execute("CREATE SECRET narrow (TYPE cpp_token, token 'narrow', SCOPE 'cpp://bucket/dir')").Drain();

	auto narrow = conn.LookupSecret("cpp://bucket/dir/file.csv", "cpp_token");
	REQUIRE(narrow.has_value());
	REQUIRE(narrow->GetName() == "narrow");
	REQUIRE(narrow->GetScopes() == std::vector<std::string> {"cpp://bucket/dir"});

	auto broad = conn.LookupSecret("cpp://bucket/other.csv", "cpp_token");
	REQUIRE(broad.has_value());
	REQUIRE(broad->GetName() == "broad");

	REQUIRE(!conn.LookupSecret("cpp://elsewhere/file.csv", "cpp_token").has_value());
	REQUIRE(!conn.LookupSecret("cpp://bucket/dir/file.csv", "other_type").has_value());
}

TEST_CASE("Stable C++API: secrets are created and copied from code", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterTokenSecret(conn);
	auto &factory = conn.GetFactory();

	auto request = Secret::Create(factory);
	request.SetType("cpp_token").SetProvider("config").SetName("from_code");
	request.AddScope("cpp://code").SetPersistType("temporary");
	request.SetValue("token", Value::Create(factory, varchar_t("xyz")));
	REQUIRE(request.GetName() == "from_code");
	REQUIRE(request.GetPersistType() == "temporary");

	auto created = conn.CreateSecret(request);
	REQUIRE(created.GetName() == "from_code");
	REQUIRE(ValueText(created.GetValue("token")) == "xyz");
	REQUIRE(created.IsKeyRedacted("token"));

	// The request is a copy: changing it does not change what was stored
	request.SetValue("token", Value::Create(factory, varchar_t("changed")));
	REQUIRE(ValueText(conn.GetSecretByName("from_code")->GetValue("token")) == "xyz");

	REQUIRE_THROWS(conn.CreateSecret(request));
	auto kept = conn.CreateSecret(request, SecretOnConflict::KEEP);
	REQUIRE(ValueText(kept.GetValue("token")) == "xyz");
	auto replaced = conn.CreateSecret(request, SecretOnConflict::REPLACE);
	REQUIRE(ValueText(replaced.GetValue("token")) == "changed");

	request.ClearScopes();
	REQUIRE(request.GetScopes().empty());
}

TEST_CASE("Stable C++API: secret function registration errors", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	{
		auto function = SecretFunction::Create(factory);
		function.SetType("cpp_incomplete");
		REQUIRE_THROWS_AS(conn.Register(function), InvalidInputException);
	}
	{
		auto function = SecretFunction::Create(factory);
		function.SetType("cpp_no_user_data").SetProvider("config").SetCreateCallback(CreateTokenSecret);
		conn.Register(function);
		REQUIRE_THROWS_AS(conn.Execute("CREATE SECRET s (TYPE cpp_no_user_data, token 'a')").Drain(),
		                  InvalidInputException);
	}
}

namespace {

// Looks up the secret for the path the pragma is given, from inside a callback, and records what it found.
std::string pragma_found;

void LookupPragma(PragmaFunction::ExecInput &input) {
	auto path = std::string(input.GetConstantArgument(0).Get<varchar_t>().view());
	auto &context = input.GetContext();
	auto secret = context.LookupSecret(path, "cpp_token");
	pragma_found = secret ? secret->GetName() : "";
}

} // namespace

TEST_CASE("Stable C++API: a callback looks secrets up through its context", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterTokenSecret(conn);
	auto &factory = conn.GetFactory();

	auto function = PragmaFunction::Create(factory);
	function.SetName("cpp_lookup_secret").SetExecCallback(LookupPragma);
	function.GetSignature().AddArgs("path", factory.ParseType("VARCHAR"));
	conn.Register(function);

	conn.Execute("CREATE SECRET scoped (TYPE cpp_token, token 'a', SCOPE 'cpp://ctx')").Drain();
	conn.Execute("PRAGMA cpp_lookup_secret('cpp://ctx/file')").Drain();
	REQUIRE(pragma_found == "scoped");
	conn.Execute("PRAGMA cpp_lookup_secret('cpp://other/file')").Drain();
	REQUIRE(pragma_found.empty());
}
