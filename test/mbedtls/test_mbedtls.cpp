#include "catch.hpp"
#include "duckdb/main/extension_signature.hpp"
#include "mbedtls_wrapper.hpp"

#include <chrono>
#include <thread>
#include <fstream>
#include <sstream>

using namespace duckdb_mbedtls;

static std::string file_to_string(std::string filename) {
	std::ifstream stream(filename, std::ios_base::binary);
	duckdb::stringstream buffer;
	buffer << stream.rdbuf();
	return buffer.str();
}

TEST_CASE("Test that we can verify a signature", "[mbedtls]") {
	// those files are created with the create_files.sh script
	auto file_content = file_to_string("test/mbedtls/dummy_file");
	auto signature = file_to_string("test/mbedtls/dummy_file.signature");
	auto pubkey = file_to_string("test/mbedtls/public.pem");

	auto hash = MbedTlsWrapper::ComputeSha256Hash(file_content);
	REQUIRE(MbedTlsWrapper::IsValidSha256Signature(pubkey, signature, hash));
	std::string empty_string = "";

	auto borked_pubkey = pubkey;
	borked_pubkey[10]++;

	// a borked public key is an exception, this should never happen
	REQUIRE_THROWS(MbedTlsWrapper::IsValidSha256Signature(borked_pubkey, signature, hash));
	REQUIRE_THROWS(MbedTlsWrapper::IsValidSha256Signature(empty_string, signature, hash));

	// wrong-length signatures or hashes should never happen either
	REQUIRE_THROWS(MbedTlsWrapper::IsValidSha256Signature(pubkey, empty_string, hash));
	REQUIRE_THROWS(MbedTlsWrapper::IsValidSha256Signature(pubkey, signature, empty_string));

	// lets flip some bits in the file, it should not validate
	auto borked_file = file_content;
	borked_file[10]++;
	auto hash2 = MbedTlsWrapper::ComputeSha256Hash(borked_file);
	REQUIRE(!MbedTlsWrapper::IsValidSha256Signature(pubkey, signature, hash2));

	auto borked_signature = signature;
	borked_signature[10]++;
	REQUIRE(!MbedTlsWrapper::IsValidSha256Signature(pubkey, borked_signature, hash));

	auto borked_hash = hash;
	borked_hash[10]++;
	auto hash3 = MbedTlsWrapper::ComputeSha256Hash(empty_string);
	REQUIRE(!MbedTlsWrapper::IsValidSha256Signature(pubkey, signature, hash3));
	REQUIRE(!MbedTlsWrapper::IsValidSha256Signature(pubkey, signature, borked_hash));

	// seems all right!
	REQUIRE(MbedTlsWrapper::IsValidSha256Signature(pubkey, signature, hash));
}

TEST_CASE("Test that we can verify an SLH-DSA signature", "[mbedtls]") {
	// those files are created with the slh_dsa/create_files.sh script
	const std::string directory = "test/mbedtls/slh_dsa/";
	const std::string context = "duckdb_extension";
	auto message = file_to_string(directory + "message");
	REQUIRE(!message.empty());

	struct TestedParameterSet {
		const char *name;
		SlhDsaParameterSet parameter_set;
		duckdb::ExtensionSignatureAlgorithm algorithm;
		size_t public_key_size;
		size_t signature_size;
	};
	const TestedParameterSet parameter_sets[] = {
	    {"128s", SlhDsaParameterSet::SHA2_128S, duckdb::ExtensionSignatureAlgorithm::SLH_DSA_SHA2_128S, 32, 7856},
	    {"192s", SlhDsaParameterSet::SHA2_192S, duckdb::ExtensionSignatureAlgorithm::SLH_DSA_SHA2_192S, 48, 16224},
	    {"256s", SlhDsaParameterSet::SHA2_256S, duckdb::ExtensionSignatureAlgorithm::SLH_DSA_SHA2_256S, 64, 29792}};

	for (auto &tested : parameter_sets) {
		auto parameter_set = tested.parameter_set;
		REQUIRE(MbedTlsWrapper::SlhDsaPublicKeySize(parameter_set) == tested.public_key_size);
		REQUIRE(MbedTlsWrapper::SlhDsaSignatureSize(parameter_set) == tested.signature_size);

		auto prefix = directory + "sha2_" + tested.name;
		auto key = duckdb::ExtensionSigningKey::FromPEM(file_to_string(prefix + ".public.pem"));
		REQUIRE(key.algorithm == tested.algorithm);
		auto &pubkey = key.raw_key;
		REQUIRE(pubkey.size() == tested.public_key_size);
		auto signature = file_to_string(prefix + ".signature");
		REQUIRE(signature.size() == tested.signature_size);

		REQUIRE(MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, message, context, signature));

		// a different message, context or key
		auto borked_message = message;
		borked_message[3]++;
		REQUIRE(!MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, borked_message, context, signature));
		REQUIRE(!MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, message + "!", context, signature));
		REQUIRE(!MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, "", context, signature));
		REQUIRE(!MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, message, "", signature));
		REQUIRE(!MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, message, context + "!", signature));
		// the two halves of the key: PK.seed and PK.root
		for (auto position : {size_t(0), pubkey.size() - 1}) {
			auto borked_pubkey = pubkey;
			borked_pubkey[position]++;
			REQUIRE(!MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, borked_pubkey, message, context, signature));
		}

		// a changed bit anywhere in the signature: this covers the randomizer, every value and authentication path
		// of the FORS signature and every chain and authentication path of the hypertree signature
		const size_t step = tested.public_key_size / 2;
		size_t accepted = 0;
		for (size_t position = 0; position < signature.size(); position += step) {
			auto borked_signature = signature;
			borked_signature[position] ^= static_cast<char>(1 << (position % 8));
			accepted +=
			    MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, message, context, borked_signature);
		}
		REQUIRE(accepted == 0);

		// a signature of the wrong size is not valid, a key of the wrong size or a context that is too long is an error
		REQUIRE(!MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, message, context,
		                                                signature.substr(0, signature.size() - 1)));
		REQUIRE(!MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, message, context, signature + "x"));
		REQUIRE(!MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, message, context, ""));
		REQUIRE_THROWS(
		    MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey.substr(1), message, context, signature));
		REQUIRE_THROWS(MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, "", message, context, signature));
		REQUIRE_THROWS(
		    MbedTlsWrapper::IsValidSlhDsaSignature(parameter_set, pubkey, message, std::string(256, 'c'), signature));

		// a signature does not verify under another parameter set
		for (auto &other : parameter_sets) {
			if (other.parameter_set == parameter_set) {
				continue;
			}
			auto other_key =
			    duckdb::ExtensionSigningKey::FromPEM(file_to_string(directory + "sha2_" + other.name + ".public.pem"));
			REQUIRE(!MbedTlsWrapper::IsValidSlhDsaSignature(other.parameter_set, other_key.raw_key, message, context,
			                                                signature));
		}
	}
}
