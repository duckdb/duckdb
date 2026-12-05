#include "catch.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/base_file_system.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/extension_repository_manager.hpp"
#include "duckdb/main/extension_signature.hpp"
#include "test_helpers.hpp"

#include <fstream>
#include <sstream>

// the last part of the test limits the threads that can start through the default thread attributes, a glibc extension
#if defined(__linux__) && !defined(DUCKDB_NO_THREADS) && defined(__GLIBC_PREREQ)
#if __GLIBC_PREREQ(2, 18)
#define SIGNATURE_CHECK_TEST_HAS_DEFAULT_PTHREAD_ATTRIBUTES
#endif
#endif

#ifdef SIGNATURE_CHECK_TEST_HAS_DEFAULT_PTHREAD_ATTRIBUTES
#include <mutex>
#include <pthread.h>
#include <sys/resource.h>
#include <thread>
#include <unistd.h>
#include "duckdb/main/settings.hpp"
#endif

using namespace duckdb;

namespace {

// An RSA 2048 key pair made for this test with openssl genrsa. This is the public key in the compact form that
// CREATE EXTENSION REPOSITORY takes (base64 of the DER encoding). The private key only signed SIGNATURE_HEX below.
constexpr const char *SIGNING_PUBLIC_KEY =
    "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA4TQiDZgqbR0dQu/x9vqx+kxCQ5jJxYf75y/aHAffMGcn0W1rfwkbX+48SJu3wepD4Q"
    "hBg02XYaNgnlqeMa9eYHkxo4tQ09g36c1cMNuVLvb75fG0MrZMP0GU086ydp/UbjLcRMZHUuLE8PMCOFUqrwMlt/qA82I2naNpS9Efjid/btzE"
    "F/gtWUY8XyLAKRcjCupdzIaxBhwOQkeAZJrP+r9A8FdoA0TnUCauiUW4qkNq0qe2wp41R48yFuBJlX0+miJ9QaNorYkmv7kpknypZ+oEeLd3Ql"
    "KPwqCCDPYc7OYkAncoOu9QIHVGC66urNqKTCMOUK8BZY8CBEAbeyUUdwIDAQAB";

// The extension buffer of the test is BUFFER_SIZE bytes, the signature in its last 256 bytes. The signed part is
// hashed in four 1 MiB chunks (the last one 256 bytes short), one task each. Every byte of chunk k is k, so a chunk
// hashed from the wrong offset changes the hash.
constexpr idx_t BUFFER_SIZE = 4ULL * 1024 * 1024;
constexpr idx_t CHUNK_SIZE = 1024ULL * 1024;

// The RSASSA PKCS1 v1.5 signature of the two level hash of the signed part (sha256 of the concatenated sha256 of
// each chunk), made with openssl pkeyutl in sign mode with the sha256 digest option
constexpr const char *SIGNATURE_HEX =
    "c8d7aaeda40583aedc1948d9455d4d00ea6c1398d7ac73fb7fe4e9afc100f1c178b93810e06be899a3310f3a95e58056a79b31467643fba9"
    "0f3ef18502a86b99fa1c4cbbd403df10ef255e16bb267feb2087cb529b0a47194e6bab2c16f3106d3ec96f93e949200701ce8b6c1e2db989"
    "aca2e39be316c7ccd6990f3dac5c93426e389b84ecc57dc6a4eda8dc695ee3788d983e874a18dded2e293f55299ebe759a35c651ca3fc1f6"
    "5e59c71d98d80a29fd5bc9cb814de18913234cb34f93696b9c0598f98a17a43a83bc74c68927bf94230c06a39ae508c6fa99d8fd18f6651f"
    "cd58edcd3d6928d6552f2988071cc7d93c89bdd80e1f6c215eb085cb63c849f2";

vector<char> SignedBuffer() {
	vector<char> buffer(BUFFER_SIZE);
	for (idx_t i = 0; i < BUFFER_SIZE; i++) {
		buffer[i] = static_cast<char>(i / CHUNK_SIZE);
	}
	const string hex(SIGNATURE_HEX);
	REQUIRE(hex.size() == 2 * ParsedExtensionMetaData::SIGNATURE_SIZE);
	auto signature = buffer.data() + BUFFER_SIZE - ParsedExtensionMetaData::SIGNATURE_SIZE;
	for (idx_t i = 0; i < ParsedExtensionMetaData::SIGNATURE_SIZE; i++) {
		signature[i] = static_cast<char>(std::stoul(hex.substr(2 * i, 2), nullptr, 16));
	}
	return buffer;
}

//! Opens a database that trusts the signing key of the test for the repository "signed"
unique_ptr<DuckDB> OpenDatabaseWithSigningKey(DBConfig &config, const string &repository_directory) {
	config.SetOptionByName("extension_repository_directory", TestCreatePath(repository_directory));
	config.SetOptionByName("allow_extension_repositories", "allowed");
	auto db = make_uniq<DuckDB>(nullptr, &config);
	Connection con(*db);
	REQUIRE_NO_FAIL(con.Query(
	    StringUtil::Format("CREATE EXTENSION REPOSITORY signed WITH PREFIX 'http://signed.test' USING PUBLIC KEY '%s'",
	                       SIGNING_PUBLIC_KEY)));
	return db;
}

//! Opens a database without worker threads, which hashes the chunks on the checking thread, as a starting database
//! does for the extensions it loads
unique_ptr<DuckDB> OpenDatabaseWithoutWorkers(DBConfig &config, const string &repository_directory) {
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	return OpenDatabaseWithSigningKey(config, repository_directory);
}

//! Checks the buffer as INSTALL checks a downloaded extension
bool SignatureVerifies(DuckDB &db, const vector<char> &buffer) {
	return ExtensionHelper::CheckExtensionBufferSignature(*db.instance, buffer.data(), BUFFER_SIZE,
	                                                      ExtensionRepositoryType::USER_PROVIDED, "signed");
}

//! Serves the signed buffer as the file of an extension, and fails every read of one chunk when one is given
class SignedFileSystem : public BaseFileSystem {
public:
	SignedFileSystem(const vector<char> &buffer_p, optional_idx unreadable_chunk_p)
	    : buffer(buffer_p), unreadable_chunk(unreadable_chunk_p) {
	}

public:
	string GetName() const override {
		return "SignedFileSystem";
	}
	int64_t GetFileSize(FileHandle &handle) override {
		return NumericCast<int64_t>(buffer.size());
	}
	void Read(FileHandle &handle, void *target, int64_t nr_bytes, idx_t location) override {
		if (unreadable_chunk.IsValid() && location / CHUNK_SIZE == unreadable_chunk.GetIndex()) {
			throw IOException("the extension file could not be read");
		}
		memcpy(target, buffer.data() + location, NumericCast<idx_t>(nr_bytes));
	}

private:
	const vector<char> &buffer;
	optional_idx unreadable_chunk;
};

class SignedFileHandle : public FileHandle {
public:
	explicit SignedFileHandle(BaseFileSystem &file_system)
	    : FileHandle(file_system, "signed.duckdb_extension", FileFlags::FILE_FLAGS_READ) {
	}

public:
	void Close() override {
	}
};

//! Checks the file as LOAD checks an extension file
bool FileSignatureVerifies(DuckDB &db, SignedFileSystem &file_system) {
	SignedFileHandle handle(file_system);
	ParsedExtensionMetaData metadata;
	metadata.signature.resize(ParsedExtensionMetaData::SIGNATURE_SIZE);
	return ExtensionHelper::CheckExtensionSignature(*db.instance, handle, metadata,
	                                                ExtensionRepositoryType::USER_PROVIDED, "signed");
}

//! The check of a file with an unreadable chunk fails with the read error of that chunk
void RequireReadError(DuckDB &db, SignedFileSystem &file_system) {
	bool failed = false;
	try {
		FileSignatureVerifies(db, file_system);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		REQUIRE(error.Type() == ExceptionType::IO);
		REQUIRE(StringUtil::Contains(error.RawMessage(), "could not be read"));
		failed = true;
	}
	REQUIRE(failed);
}

#ifdef SIGNATURE_CHECK_TEST_HAS_DEFAULT_PTHREAD_ATTRIBUTES

//! The address space of this process in bytes, 0 when it cannot be read
idx_t CurrentAddressSpace() {
	std::ifstream statm("/proc/self/statm");
	idx_t pages = 0;
	statm >> pages;
	auto page_size = sysconf(_SC_PAGESIZE);
	if (!statm || page_size <= 0) {
		return 0;
	}
	return pages * NumericCast<idx_t>(page_size);
}

//! Lets no thread start while it lives. Every new thread gets a 256 MiB stack, the address space limit leaves room
//! for two of them, and two threads are parked on it, so the next pthread_create fails with EAGAIN, as it does under
//! a thread limit. The destructor releases the threads and restores both settings.
class NoMoreThreads {
public:
	static constexpr idx_t STACK_SIZE = 256ULL * 1024 * 1024;
	static constexpr idx_t PARKED_THREADS = 2;

	NoMoreThreads() : closed(gate) {
		// everything that can fail comes before the settings change, so the destructor always sees what it restores
		threads.reserve(PARKED_THREADS + 1);
		auto address_space = CurrentAddressSpace();
		if (address_space == 0 || pthread_getattr_default_np(&old_attr) != 0) {
			return;
		}
		attr_read = true;
		pthread_attr_init(&new_attr);
		if (pthread_attr_setstacksize(&new_attr, STACK_SIZE) != 0 || getrlimit(RLIMIT_AS, &old_limit) != 0) {
			return;
		}
		auto new_limit = old_limit;
		new_limit.rlim_cur = address_space + STACK_SIZE * 5 / 2;
		attr_set = pthread_setattr_default_np(&new_attr) == 0;
		limit_set = attr_set && setrlimit(RLIMIT_AS, &new_limit) == 0;
		if (!limit_set) {
			return;
		}
		// the parked threads wait for the gate, which the destructor opens, and one more thread must fail to start
		try {
			for (idx_t i = 0; i <= PARKED_THREADS; i++) {
				threads.emplace_back([this]() { std::lock_guard<std::mutex> hold(gate); });
			}
		} catch (std::exception &) {
			works = threads.size() == PARKED_THREADS;
		}
	}
	~NoMoreThreads() {
		closed.unlock();
		for (auto &thread : threads) {
			thread.join();
		}
		if (limit_set) {
			setrlimit(RLIMIT_AS, &old_limit);
		}
		if (attr_set) {
			pthread_setattr_default_np(&old_attr);
		}
		if (attr_read) {
			pthread_attr_destroy(&new_attr);
			pthread_attr_destroy(&old_attr);
		}
	}

public:
	//! Whether two threads started and the third did not, which needs a platform that honors both settings
	bool Works() const {
		return works;
	}

private:
	std::mutex gate;
	std::unique_lock<std::mutex> closed;
	vector<std::thread> threads;
	pthread_attr_t old_attr;
	pthread_attr_t new_attr;
	bool attr_read = false;
	bool attr_set = false;
	rlimit old_limit;
	bool limit_set = false;
	bool works = false;
};

#endif

} // namespace

TEST_CASE("Test that a signature check hashes the chunks of an extension without starting a thread", "[api]") {
	auto buffer = SignedBuffer();
	DBConfig config;
	auto db = OpenDatabaseWithSigningKey(config, "extension_signature_check");
	DBConfig no_worker_config;
	auto no_worker_db = OpenDatabaseWithoutWorkers(no_worker_config, "extension_signature_check_no_workers");

	REQUIRE(SignatureVerifies(*db, buffer));
	REQUIRE(SignatureVerifies(*no_worker_db, buffer));
	SignedFileSystem readable_file(buffer, optional_idx());
	REQUIRE(FileSignatureVerifies(*db, readable_file));
	REQUIRE(FileSignatureVerifies(*no_worker_db, readable_file));

	// a changed byte fails the check
	auto tampered = buffer;
	tampered[2 * CHUNK_SIZE] ^= 1;
	REQUIRE(!SignatureVerifies(*db, tampered));

	// a chunk that cannot be read fails the check with the read error
	SignedFileSystem unreadable_chunk(buffer, 1);
	RequireReadError(*db, unreadable_chunk);
	RequireReadError(*no_worker_db, unreadable_chunk);

#ifdef SIGNATURE_CHECK_TEST_HAS_DEFAULT_PTHREAD_ATTRIBUTES
	NoMoreThreads no_more_threads;
	if (!no_more_threads.Works()) {
		WARN("the thread limit of this test does not take effect here, so the checks under it are skipped");
		return;
	}
	// the checks start no thread, so they verify the signature under the limit instead of terminating the process
	REQUIRE(SignatureVerifies(*db, buffer));
	REQUIRE(SignatureVerifies(*no_worker_db, buffer));
	REQUIRE(FileSignatureVerifies(*db, readable_file));
#endif
}

namespace {

//===--------------------------------------------------------------------===//
// Signature block
//===--------------------------------------------------------------------===//
// The files of these tests are created with test/mbedtls/slh_dsa/create_files.sh
const char *SLH_DSA_TEST_DIRECTORY = "test/mbedtls/slh_dsa/";

// The extension of these tests is a binary, the signature block, the metadata and the RSA signature. The binary is
// 100 bytes short of three chunks, so the last chunks that the RSA signature and the signatures in the block sign
// differ: the signature block shifts the metadata into the next chunk for the first, and not for the second.
constexpr idx_t BLOCK_TEST_BINARY_SIZE = 3 * CHUNK_SIZE - 100;
constexpr idx_t METADATA_SIZE = ParsedExtensionMetaData::FOOTER_SIZE - ParsedExtensionMetaData::SIGNATURE_SIZE;

string ReadTestFile(const string &name) {
	std::ifstream stream(SLH_DSA_TEST_DIRECTORY + name, std::ios_base::binary);
	REQUIRE(stream.good());
	std::stringstream contents;
	contents << stream.rdbuf();
	return contents.str();
}

//! An extension with a signature block, and where that block is
struct BlockSignedExtension {
	vector<char> buffer;
	idx_t block_offset;
	idx_t block_size;

	//! The offset of the trailer of the signature block
	idx_t TrailerOffset() const {
		return block_offset + block_size - ExtensionSignatureBlock::TRAILER_SIZE;
	}
};

//! Builds the extension of the tests around a signature block
BlockSignedExtension BuildBlockSignedExtension(const string &block, const string &rsa_signature) {
	BlockSignedExtension result;
	result.block_offset = BLOCK_TEST_BINARY_SIZE;
	result.block_size = block.size();
	auto &buffer = result.buffer;
	buffer.reserve(BLOCK_TEST_BINARY_SIZE + block.size() + ParsedExtensionMetaData::FOOTER_SIZE);
	for (idx_t i = 0; i < BLOCK_TEST_BINARY_SIZE; i++) {
		buffer.push_back(static_cast<char>(i % 251));
	}
	buffer.insert(buffer.end(), block.begin(), block.end());
	for (idx_t i = 0; i < METADATA_SIZE; i++) {
		buffer.push_back(static_cast<char>(255 - i));
	}
	buffer.insert(buffer.end(), rsa_signature.begin(), rsa_signature.end());
	return result;
}

//! The extension that was signed with the RSA key and the SLH-DSA key of the tests
BlockSignedExtension BlockSignedTestExtension() {
	auto rsa_signature = ReadTestFile("extension.rsa.signature");
	REQUIRE(rsa_signature.size() == ParsedExtensionMetaData::SIGNATURE_SIZE);
	return BuildBlockSignedExtension(ReadTestFile("extension.signature_block"), rsa_signature);
}

//! Opens a database that trusts the given keys for the repository "signed"
unique_ptr<DuckDB> OpenDatabaseWithKeys(DBConfig &config, const string &repository_directory,
                                        const vector<string> &public_keys) {
	config.SetOptionByName("extension_repository_directory", TestCreatePath(repository_directory));
	config.SetOptionByName("allow_extension_repositories", "allowed");
	auto db = make_uniq<DuckDB>(nullptr, &config);
	Connection con(*db);
	string key_list;
	for (auto &key : public_keys) {
		key_list += (key_list.empty() ? "'" : ", '") + key + "'";
	}
	REQUIRE_NO_FAIL(
	    con.Query("CREATE EXTENSION REPOSITORY signed WITH PREFIX 'http://signed.test' USING PUBLIC KEYS " + key_list));
	return db;
}

//! Checks the extension as INSTALL checks a downloaded extension
bool ExtensionVerifies(DuckDB &db, const vector<char> &buffer, optional_ptr<string> fingerprint = nullptr) {
	return ExtensionHelper::CheckExtensionBufferSignature(
	    *db.instance, buffer.data(), buffer.size(), ExtensionRepositoryType::USER_PROVIDED, "signed", fingerprint);
}

string Fingerprint(const string &public_key) {
	return ExtensionRepositoryManager::GetPublicKeyFingerprint(
	    ExtensionRepositoryManager::ToCompactPublicKey(public_key));
}

void WriteUInt16(string &target, uint16_t value) {
	target += static_cast<char>(value & 0xFF);
	target += static_cast<char>(value >> 8);
}

void WriteUInt32(string &target, uint32_t value) {
	for (idx_t i = 0; i < 4; i++) {
		target += static_cast<char>((value >> (8 * i)) & 0xFF);
	}
}

//! One entry of a signature block
string SignatureBlockEntry(uint16_t algorithm, const string &key_id, const string &signature) {
	string result;
	WriteUInt16(result, algorithm);
	result += key_id;
	WriteUInt32(result, NumericCast<uint32_t>(signature.size()));
	result += signature;
	return result;
}

//! A signature block that holds the given entries
string SignatureBlock(const vector<string> &entries) {
	string result;
	for (auto &entry : entries) {
		result += entry;
	}
	WriteUInt32(result, NumericCast<uint32_t>(result.size() + ExtensionSignatureBlock::TRAILER_SIZE));
	WriteUInt16(result, NumericCast<uint16_t>(entries.size()));
	WriteUInt16(result, ExtensionSignatureBlock::VERSION);
	result += ExtensionSignatureBlock::MAGIC;
	return result;
}

} // namespace

TEST_CASE("Test that an extension needs one valid signature of a key that its repository trusts", "[api]") {
	auto rsa_key = ReadTestFile("extension.rsa.public.pem");
	auto slh_dsa_key = ReadTestFile("sha2_128s.public.pem");
	auto other_slh_dsa_key = ReadTestFile("sha2_192s.public.pem");

	DBConfig both_config;
	auto both_db = OpenDatabaseWithKeys(both_config, "extension_signature_block_both", {rsa_key, slh_dsa_key});
	DBConfig rsa_config;
	auto rsa_db = OpenDatabaseWithKeys(rsa_config, "extension_signature_block_rsa", {rsa_key});
	DBConfig slh_dsa_config;
	auto slh_dsa_db = OpenDatabaseWithKeys(slh_dsa_config, "extension_signature_block_slh_dsa", {slh_dsa_key});
	// a repository can trust more than one key of an algorithm
	DBConfig rotated_config;
	auto rotated_db =
	    OpenDatabaseWithKeys(rotated_config, "extension_signature_block_rotated", {other_slh_dsa_key, slh_dsa_key});
	// repositories that do not trust the SLH-DSA key that signed the extension
	DBConfig other_config;
	auto other_db = OpenDatabaseWithKeys(other_config, "extension_signature_block_other", {other_slh_dsa_key});
	DBConfig rsa_and_other_config;
	auto rsa_and_other_db = OpenDatabaseWithKeys(rsa_and_other_config, "extension_signature_block_rsa_and_other",
	                                             {rsa_key, other_slh_dsa_key});

	auto extension = BlockSignedTestExtension();
	auto &buffer = extension.buffer;

	// the extension is signed with both keys, so it verifies whichever of them the repository trusts. The fingerprint
	// names the key whose signature was accepted: the RSA signature is checked first
	string fingerprint;
	REQUIRE(ExtensionVerifies(*both_db, buffer, &fingerprint));
	REQUIRE(fingerprint == Fingerprint(rsa_key));
	REQUIRE(ExtensionVerifies(*rsa_db, buffer, &fingerprint));
	REQUIRE(fingerprint == Fingerprint(rsa_key));
	REQUIRE(ExtensionVerifies(*slh_dsa_db, buffer, &fingerprint));
	REQUIRE(fingerprint == Fingerprint(slh_dsa_key));
	REQUIRE(ExtensionVerifies(*rotated_db, buffer, &fingerprint));
	REQUIRE(fingerprint == Fingerprint(slh_dsa_key));
	REQUIRE(ExtensionVerifies(*rsa_and_other_db, buffer, &fingerprint));
	REQUIRE(fingerprint == Fingerprint(rsa_key));
	// the signature in the block is of a key that this repository does not trust, and it does not trust the RSA key
	REQUIRE(!ExtensionVerifies(*other_db, buffer));

	// the same holds for the check of an extension file, which LOAD does
	SignedFileSystem file(buffer, optional_idx());
	REQUIRE(FileSignatureVerifies(*both_db, file));
	REQUIRE(FileSignatureVerifies(*rsa_db, file));
	REQUIRE(FileSignatureVerifies(*slh_dsa_db, file));
	REQUIRE(!FileSignatureVerifies(*other_db, file));

	// a changed byte of the binary or of the metadata fails every signature. These are bytes in a chunk that both
	// signatures hash, in the last chunks, which they hash separately, and in the metadata
	const idx_t metadata_offset = extension.block_offset + extension.block_size;
	for (auto offset : {idx_t(10), 2 * CHUNK_SIZE + 5, BLOCK_TEST_BINARY_SIZE - 1, metadata_offset,
	                    metadata_offset + METADATA_SIZE - 1}) {
		auto tampered = buffer;
		tampered[offset] ^= 1;
		REQUIRE(!ExtensionVerifies(*both_db, tampered));
		REQUIRE(!ExtensionVerifies(*rsa_db, tampered));
		REQUIRE(!ExtensionVerifies(*slh_dsa_db, tampered));
		SignedFileSystem tampered_file(tampered, optional_idx());
		REQUIRE(!FileSignatureVerifies(*both_db, tampered_file));
		REQUIRE(!FileSignatureVerifies(*slh_dsa_db, tampered_file));
	}

	// one valid signature is enough: without a valid RSA signature the SLH-DSA signature still counts, for a
	// repository that trusts the key that made it
	auto bad_rsa_signature = buffer;
	bad_rsa_signature[buffer.size() - 1] ^= 1;
	REQUIRE(ExtensionVerifies(*both_db, bad_rsa_signature, &fingerprint));
	REQUIRE(fingerprint == Fingerprint(slh_dsa_key));
	REQUIRE(ExtensionVerifies(*slh_dsa_db, bad_rsa_signature));
	SignedFileSystem bad_rsa_signature_file(bad_rsa_signature, optional_idx());
	REQUIRE(FileSignatureVerifies(*both_db, bad_rsa_signature_file));
	REQUIRE(!ExtensionVerifies(*rsa_db, bad_rsa_signature));
	REQUIRE(!ExtensionVerifies(*rsa_and_other_db, bad_rsa_signature));

	// a changed byte anywhere in the signature block fails the SLH-DSA signature: in the algorithm, the key id, the
	// size and the signature of the entry, and in the size, the entry count, the version and the magic of the trailer.
	// The RSA signature signs the signature block, so it fails as well
	const idx_t entry_offset = extension.block_offset;
	const idx_t trailer_offset = extension.TrailerOffset();
	for (auto offset :
	     {entry_offset, entry_offset + 2, entry_offset + 10, entry_offset + 14, entry_offset + 4000, trailer_offset - 1,
	      trailer_offset, trailer_offset + 4, trailer_offset + 6, trailer_offset + 8, trailer_offset + 15}) {
		auto tampered = buffer;
		tampered[offset] ^= 1;
		REQUIRE(!ExtensionVerifies(*both_db, tampered));
		REQUIRE(!ExtensionVerifies(*slh_dsa_db, tampered));
		REQUIRE(!ExtensionVerifies(*rsa_db, tampered));
	}

	// an extension without a signature block only has its RSA signature: this is the extension of the first test
	// with its own RSA key. A repository that only trusts SLH-DSA keys does not accept it
	auto legacy = SignedBuffer();
	DBConfig legacy_config;
	auto legacy_db = OpenDatabaseWithKeys(legacy_config, "extension_signature_block_legacy", {SIGNING_PUBLIC_KEY});
	DBConfig legacy_both_config;
	auto legacy_both_db = OpenDatabaseWithKeys(legacy_both_config, "extension_signature_block_legacy_both",
	                                           {SIGNING_PUBLIC_KEY, slh_dsa_key});
	REQUIRE(ExtensionVerifies(*legacy_db, legacy));
	REQUIRE(ExtensionVerifies(*legacy_both_db, legacy));
	REQUIRE(!ExtensionVerifies(*slh_dsa_db, legacy));
	legacy[legacy.size() - 1] ^= 1;
	REQUIRE(!ExtensionVerifies(*legacy_both_db, legacy));

	// an extension that is too small to hold the metadata, let alone a signature block
	vector<char> tiny(ParsedExtensionMetaData::SIGNATURE_SIZE + 10);
	REQUIRE(!ExtensionVerifies(*slh_dsa_db, tiny));
	REQUIRE(!ExtensionVerifies(*both_db, tiny));
	vector<char> only_footer(ParsedExtensionMetaData::FOOTER_SIZE);
	REQUIRE(!ExtensionVerifies(*slh_dsa_db, only_footer));
	REQUIRE(!ExtensionVerifies(*both_db, only_footer));
}

TEST_CASE("Test that a signature block can hold signatures that are not used", "[api]") {
	auto slh_dsa_key = ReadTestFile("sha2_128s.public.pem");
	DBConfig config;
	auto db = OpenDatabaseWithKeys(config, "extension_signature_block_entries", {slh_dsa_key});

	// take the one entry of the signature block of the test apart
	auto block = ReadTestFile("extension.signature_block");
	const idx_t signature_size =
	    block.size() - ExtensionSignatureBlock::ENTRY_HEADER_SIZE - ExtensionSignatureBlock::TRAILER_SIZE;
	const auto algorithm = static_cast<uint16_t>(ExtensionSignatureAlgorithm::SLH_DSA_SHA2_128S);
	auto key_id = block.substr(2, ExtensionSigningKey::KEY_ID_SIZE);
	auto signature = block.substr(ExtensionSignatureBlock::ENTRY_HEADER_SIZE, signature_size);
	auto valid_entry = SignatureBlockEntry(algorithm, key_id, signature);
	const string rsa_signature(ParsedExtensionMetaData::SIGNATURE_SIZE, '\0');

	// rebuilding the block from its parts gives the same block
	REQUIRE(SignatureBlock({valid_entry}) == block);
	REQUIRE(ExtensionVerifies(*db, BuildBlockSignedExtension(SignatureBlock({valid_entry}), rsa_signature).buffer));

	// entries of an algorithm that is not known, of a key that is not trusted and with a signature that is not valid
	// are skipped: what counts is that one entry is a valid signature of a trusted key. This is what allows adding
	// algorithms and rotating keys
	auto unknown_algorithm = SignatureBlockEntry(999, key_id, string(123, 'x'));
	auto untrusted_key = SignatureBlockEntry(algorithm, string(ExtensionSigningKey::KEY_ID_SIZE, 'k'), signature);
	auto invalid_signature = SignatureBlockEntry(algorithm, key_id, string(signature_size, 's'));
	auto empty_signature = SignatureBlockEntry(algorithm, key_id, string());
	auto with_unused_entries =
	    SignatureBlock({unknown_algorithm, untrusted_key, invalid_signature, empty_signature, valid_entry});
	REQUIRE(ExtensionVerifies(*db, BuildBlockSignedExtension(with_unused_entries, rsa_signature).buffer));
	// without the valid entry none of them is a valid signature
	auto only_unused_entries = SignatureBlock({unknown_algorithm, untrusted_key, invalid_signature, empty_signature});
	REQUIRE(!ExtensionVerifies(*db, BuildBlockSignedExtension(only_unused_entries, rsa_signature).buffer));
	REQUIRE(!ExtensionVerifies(*db, BuildBlockSignedExtension(SignatureBlock({}), rsa_signature).buffer));

	// the number of entries is limited
	vector<string> many_entries(ExtensionSignatureBlock::MAX_ENTRY_COUNT, unknown_algorithm);
	many_entries.back() = valid_entry;
	REQUIRE(ExtensionVerifies(*db, BuildBlockSignedExtension(SignatureBlock(many_entries), rsa_signature).buffer));
	many_entries.insert(many_entries.begin(), unknown_algorithm);
	REQUIRE(!ExtensionVerifies(*db, BuildBlockSignedExtension(SignatureBlock(many_entries), rsa_signature).buffer));

	// a block whose entries do not fill it exactly is not read: here the trailer counts one entry less and one more
	// than there are, and the size of the block covers more than the entries
	auto miscounted = SignatureBlock({unknown_algorithm, valid_entry});
	miscounted[miscounted.size() - ExtensionSignatureBlock::TRAILER_SIZE + 4] = 1;
	REQUIRE(!ExtensionVerifies(*db, BuildBlockSignedExtension(miscounted, rsa_signature).buffer));
	miscounted[miscounted.size() - ExtensionSignatureBlock::TRAILER_SIZE + 4] = 3;
	REQUIRE(!ExtensionVerifies(*db, BuildBlockSignedExtension(miscounted, rsa_signature).buffer));
	auto oversized = SignatureBlock({valid_entry});
	oversized[oversized.size() - ExtensionSignatureBlock::TRAILER_SIZE] += 1;
	REQUIRE(!ExtensionVerifies(*db, BuildBlockSignedExtension(oversized, rsa_signature).buffer));
	// a block that claims to be larger than a signature block can be
	auto too_large = SignatureBlock({valid_entry});
	too_large[too_large.size() - ExtensionSignatureBlock::TRAILER_SIZE + 3] = 1;
	REQUIRE(!ExtensionVerifies(*db, BuildBlockSignedExtension(too_large, rsa_signature).buffer));
	// a block that claims to be larger than the extension: this extension is only the trailer of the block, the
	// metadata and the RSA signature
	auto valid_block = SignatureBlock({valid_entry});
	vector<char> only_trailer(valid_block.end() - ExtensionSignatureBlock::TRAILER_SIZE, valid_block.end());
	only_trailer.resize(only_trailer.size() + ParsedExtensionMetaData::FOOTER_SIZE);
	REQUIRE(!ExtensionVerifies(*db, only_trailer));
	// an entry whose signature claims to be larger than the block
	auto overlong_entry = SignatureBlock({valid_entry});
	overlong_entry[2 + ExtensionSigningKey::KEY_ID_SIZE + 2] = 0x7F;
	REQUIRE(!ExtensionVerifies(*db, BuildBlockSignedExtension(overlong_entry, rsa_signature).buffer));
}

TEST_CASE("Test that an extension repository can trust SLH-DSA keys", "[api]") {
	DBConfig config;
	config.SetOptionByName("extension_repository_directory", TestCreatePath("extension_signature_slh_dsa_keys"));
	config.SetOptionByName("allow_extension_repositories", "allowed");
	DuckDB db(nullptr, &config);
	Connection con(db);

	// a key of every supported parameter set is accepted, in PEM form and in compact form
	idx_t repository_count = 0;
	for (auto parameter_set : {"128s", "192s", "256s"}) {
		auto pem_key = ReadTestFile(string("sha2_") + parameter_set + ".public.pem");
		auto compact_key = ExtensionRepositoryManager::ToCompactPublicKey(pem_key);
		REQUIRE(ExtensionSigningKey::IsSlhDsaKey(compact_key));
		for (auto &key : {pem_key, compact_key}) {
			auto name = "slh_dsa_" + std::to_string(repository_count++);
			REQUIRE_NO_FAIL(con.Query(StringUtil::Format(
			    "CREATE EXTENSION REPOSITORY %s WITH PREFIX 'http://%s.test' USING PUBLIC KEY '%s'", name, name, key)));
			auto trusted_keys =
			    ExtensionHelper::GetTrustedPublicKeys(*db.instance, ExtensionRepositoryType::USER_PROVIDED, name);
			REQUIRE(trusted_keys.size() == 1);
			auto signing_key = ExtensionSigningKey::FromPEM(trusted_keys[0]);
			REQUIRE(signing_key.UsesSignatureBlock());
			REQUIRE(signing_key.GetFingerprint() == Fingerprint(pem_key));
		}
	}
	// an RSA key is not an SLH-DSA key
	REQUIRE(!ExtensionSigningKey::IsSlhDsaKey(SIGNING_PUBLIC_KEY));
	REQUIRE(!ExtensionSigningKey::FromPEM(ExtensionRepositoryManager::ToPEMPublicKey(SIGNING_PUBLIC_KEY))
	             .UsesSignatureBlock());

	// a key of a parameter set that is not supported is not accepted
	auto unsupported_key = ReadTestFile("sha2_128f.public.pem");
	REQUIRE_FAIL(con.Query(StringUtil::Format(
	    "CREATE EXTENSION REPOSITORY unsupported WITH PREFIX 'http://unsupported.test' USING PUBLIC KEY '%s'",
	    unsupported_key)));
	// neither is a key that is cut short, or one with a byte too many
	auto compact_key = ExtensionRepositoryManager::ToCompactPublicKey(ReadTestFile("sha2_128s.public.pem"));
	auto der_key = Blob::FromBase64(string_t(compact_key));
	for (auto &invalid_der_key : {der_key.substr(0, der_key.size() - 1), der_key + "x", der_key.substr(1)}) {
		auto invalid_key = Blob::ToBase64(string_t(invalid_der_key));
		REQUIRE(!ExtensionSigningKey::IsSlhDsaKey(invalid_key));
		REQUIRE_FAIL(con.Query(StringUtil::Format(
		    "CREATE EXTENSION REPOSITORY invalid WITH PREFIX 'http://invalid.test' USING PUBLIC KEY '%s'",
		    invalid_key)));
	}
}
