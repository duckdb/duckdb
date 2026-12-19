#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb.h"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/main/capi/capi_internal.hpp"
#include "duckdb/main/capi/extension_api.hpp"
#include "duckdb/main/capi_v2/extension_load_v2.hpp"
#include "duckdb/main/error_manager.hpp"
#include "duckdb/main/extension/external_extension_provider.hpp"
#include "duckdb/main/extension/linked_extension_registry.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/extension_manager.hpp"
#include "duckdb/main/extension_repository_manager.hpp"
#include "duckdb/main/extension_signature.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "mbedtls_wrapper.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Extension C API
//===--------------------------------------------------------------------===//

//! Which C API family an extension targets. C_STRUCT_UNSTABLE always means V2: everything that was unstable in the V1
//! API was stabilized into v1.5.6, so a V1 extension pins that version rather than building against "unstable".
static bool UsesCAPIV2(const ExtensionInitResult &init_result) {
	if (init_result.abi_type == ExtensionABIType::C_STRUCT_UNSTABLE) {
		return true;
	}
	if (init_result.abi_type != ExtensionABIType::C_STRUCT) {
		return false;
	}
	return VersioningUtils::IsCAPIV2Version(init_result.duckdb_capi_version);
}

//! State that is kept during the load phase of a C API extension
struct DuckDBExtensionLoadState {
	explicit DuckDBExtensionLoadState(DatabaseInstance &db_p, ExtensionInitResult &init_result_p)
	    : db(db_p), init_result(init_result_p), database_data(nullptr) {
	}

	//! Create a DuckDBExtensionLoadState reference from a C API opaque pointer
	static DuckDBExtensionLoadState &Get(duckdb_extension_info info) {
		D_ASSERT(info);

		return *reinterpret_cast<duckdb::DuckDBExtensionLoadState *>(info);
	}

	//! Convert to an opaque C API pointer
	duckdb_extension_info ToCStruct() {
		return reinterpret_cast<duckdb_extension_info>(this);
	}

	//! Ref to the database being loaded
	DatabaseInstance &db;

	//! The init result from initializing the extension
	ExtensionInitResult &init_result;

	//! The borrowed duckdb_database passed to the extension during initialization. Replaced on each GetDatabase call
	//! and destroyed when the entrypoint returns; the extension must not retain or free it.
	unique_ptr<DatabaseWrapper> database_data;

	//! The function pointer struct passed to the extension. The extension is expected to copy this struct during
	//! initialization
	duckdb_ext_api_v1 api_struct;

	//! Error handling
	bool has_error = false;
	//! The stored error from the loading process
	ErrorData error_data;
};

//! Contains the callbacks that are passed to CAPI extensions to allow initialization
struct ExtensionAccess {
	//! Create the struct of function pointers to pass to the extension for initialization
	static duckdb_extension_access CreateAccessStruct() {
		return {SetError, GetDatabase, GetAPI};
	}

	//! Called by the extension to indicate failure to initialize the extension
	static void SetError(duckdb_extension_info info, const char *error) {
		auto &load_state = DuckDBExtensionLoadState::Get(info);

		load_state.has_error = true;
		load_state.error_data =
		    error ? ErrorData(error)
		          : ErrorData(ExceptionType::UNKNOWN_TYPE, "Extension has indicated an error occurred during "
		                                                   "initialization, but did not set an error message.");
	}

	//! Called by the extension get a pointer to the database that is loading it
	static duckdb_database *GetDatabase(duckdb_extension_info info) {
		auto &load_state = DuckDBExtensionLoadState::Get(info);

		try {
			// Create the duckdb_database
			load_state.database_data = make_uniq<DatabaseWrapper>();
			load_state.database_data->database = make_shared_ptr<DuckDB>(load_state.db);
			return reinterpret_cast<duckdb_database *>(load_state.database_data.get());
		} catch (std::exception &ex) {
			load_state.has_error = true;
			load_state.error_data = ErrorData(ex);
			return nullptr;
		} catch (...) {
			load_state.has_error = true;
			load_state.error_data =
			    ErrorData(ExceptionType::UNKNOWN_TYPE, "Unknown error in GetDatabase when trying to load extension!");
			return nullptr;
		}
	}

	//! Called by the extension get a pointer the correctly versioned extension C API struct.
	static const void *GetAPI(duckdb_extension_info info, const char *version) {
		string version_string = version;
		auto &load_state = DuckDBExtensionLoadState::Get(info);

		// Only reached for V1 extensions: C_STRUCT_UNSTABLE now selects the V2 entrypoint, which has its own get_api
		if (load_state.init_result.abi_type == ExtensionABIType::C_STRUCT) {
			idx_t major, minor, patch;
			auto parsed = VersioningUtils::ParseSemver(version_string, major, minor, patch);

			if (!parsed || major != DUCKDB_EXTENSION_API_VERSION_MAJOR ||
			    !VersioningUtils::IsSupportedCAPIVersion(major, minor, patch)) {
				load_state.has_error = true;
				load_state.error_data = ErrorData(
				    ExceptionType::UNKNOWN_TYPE,
				    "Unsupported C CAPI version detected during extension initialization: " + string(version));
				return nullptr;
			}
		} else {
			load_state.has_error = true;
			load_state.error_data =
			    ErrorData(ExceptionType::UNKNOWN_TYPE,
			              StringUtil::Format("Unknown ABI Type of value '%d' found when loading extension '%s'",
			                                 static_cast<uint8_t>(load_state.init_result.abi_type),
			                                 load_state.init_result.filename));
			return nullptr;
		}

		load_state.api_struct = load_state.db.GetExtensionAPIV1();
		return &load_state.api_struct;
	}
};

//===--------------------------------------------------------------------===//
// Static C API Extension Loading
//===--------------------------------------------------------------------===//
void DuckDB::LoadStaticExtension(duckdb_extension_describe_t describe) {
	StaticExtensionDescription description;
	auto error = LinkedExtensionRegistry::Describe(describe, description);
	if (!error.empty()) {
		throw InvalidInputException("Failed to load statically linked extension: %s", error);
	}
	if (description.descriptor.database_callback) {
		reinterpret_cast<void (*)(DatabaseInstance &)>(description.descriptor.database_callback)(*instance);
		return;
	}
	// C++ first, then C API v2, then C API v1
	auto &descriptor = description.descriptor;
	if (!descriptor.entry_cpp) {
		if (descriptor.entry_capi_v2) {
			LoadStaticCAPIExtensionV2(description.name,
			                          reinterpret_cast<ext_init_c_api_v2_fun_t>(descriptor.entry_capi_v2));
		} else {
			LoadStaticCAPIExtension(description.name, reinterpret_cast<ext_init_c_api_fun_t>(descriptor.entry_capi_v1));
		}
		return;
	}
	auto &manager = ExtensionManager::Get(*instance);
	auto load_info = manager.BeginLoad({description.name});
	if (!load_info) {
		// already loaded
		return;
	}

	ExtensionLoader loader(*load_info);
	(*reinterpret_cast<ext_init_cpp_fun_t>(descriptor.entry_cpp))(loader);
	loader.FinalizeLoad();

	ExtensionInstallInfo install_info;
	install_info.mode = ExtensionInstallMode::STATICALLY_LINKED;
	install_info.version = description.version;
	load_info->FinishLoad(install_info);
}

void DuckDB::LoadStaticCAPIExtension(const string &name, ext_init_c_api_fun_t init_fun) {
	auto &manager = ExtensionManager::Get(*instance);
	auto load_info = manager.BeginLoad({name});
	if (!load_info) {
		// already loaded
		return;
	}

	ExtensionInitResult init_result;
	init_result.filename = name;
	init_result.filebase = name;
	// Statically compiled extensions are always tied to the exact DuckDB version
	init_result.abi_type = ExtensionABIType::C_STRUCT_UNSTABLE;
	init_result.lib_hdl = nullptr;

	DuckDBExtensionLoadState load_state(*instance, init_result);

	// For static loading, get_api is null - the extension uses direct DuckDB symbols (no vtable needed)
	duckdb_extension_access access;
	access.set_error = ExtensionAccess::SetError;
	access.get_database = ExtensionAccess::GetDatabase;
	access.get_api = nullptr;

	if (!(*init_fun)(load_state.ToCStruct(), &access)) {
		string msg = load_state.has_error ? load_state.error_data.Message() : "unknown error";
		load_info->LoadFail(ErrorData(msg));
		throw IOException("Failed to load static C API extension '%s': %s", name, msg);
	}

	ExtensionInstallInfo install_info;
	install_info.mode = ExtensionInstallMode::STATICALLY_LINKED;
	load_info->FinishLoad(install_info);
}

void DuckDB::LoadStaticCAPIExtensionV2(const string &name, ext_init_c_api_v2_fun_t init_fun) {
	auto &manager = ExtensionManager::Get(*instance);
	auto load_info = manager.BeginLoad({name});
	if (!load_info) {
		// already loaded
		return;
	}

	ExtensionInitResult init_result;
	init_result.filename = name;
	init_result.filebase = name;
	// Statically compiled extensions are always tied to the exact DuckDB version
	init_result.abi_type = ExtensionABIType::C_STRUCT_UNSTABLE;
	init_result.lib_hdl = nullptr;

	try {
		// Statically linked extensions bind DuckDB's symbols at link time, so they never fetch the vtable. There is no
		// client context this early either, so the entrypoint gets a connection of its own.
		instance->InvokeExtensionEntrypointV2(init_result, name, init_fun, nullptr, /* statically_linked */ true);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		load_info->LoadFail(error);
		throw;
	}

	ExtensionInstallInfo install_info;
	install_info.mode = ExtensionInstallMode::STATICALLY_LINKED;
	load_info->FinishLoad(install_info);
}

//===--------------------------------------------------------------------===//
// Load External Extension
//===--------------------------------------------------------------------===//
// The C++ init function
typedef void (*ext_init_fun_t)(ExtensionLoader &);
// The C init function
typedef bool (*ext_init_c_api_fun_t)(duckdb_extension_info info, duckdb_extension_access *access);

//! A range of the bytes of an extension, the end is exclusive
struct ExtensionByteRange {
	idx_t start;
	idx_t end;

	bool operator==(const ExtensionByteRange &other) const {
		return start == other.start && end == other.end;
	}
};

//! The bytes of an extension whose signature is checked: a file, or a buffer that holds a downloaded extension
class ExtensionSignatureSource {
public:
	virtual ~ExtensionSignatureSource() = default;

public:
	virtual void Read(data_ptr_t target, idx_t size, idx_t offset) const = 0;
	//! Adds a range of the bytes to a hash
	virtual void AddToHash(duckdb_mbedtls::MbedTlsWrapper::SHA256State &state,
	                       const ExtensionByteRange &range) const = 0;
};

class ExtensionBufferSource : public ExtensionSignatureSource {
public:
	explicit ExtensionBufferSource(const char *buffer_p) : buffer(const_data_ptr_cast(buffer_p)) {
	}

public:
	void Read(data_ptr_t target, idx_t size, idx_t offset) const override {
		memcpy(target, buffer + offset, size);
	}
	void AddToHash(duckdb_mbedtls::MbedTlsWrapper::SHA256State &state, const ExtensionByteRange &range) const override {
		state.AddBytes(buffer + range.start, range.end - range.start);
	}

private:
	const_data_ptr_t buffer;
};

class ExtensionFileSource : public ExtensionSignatureSource {
public:
	explicit ExtensionFileSource(FileHandle &handle_p) : handle(handle_p) {
	}

public:
	void Read(data_ptr_t target, idx_t size, idx_t offset) const override {
		handle.Read(target, size, offset);
	}
	void AddToHash(duckdb_mbedtls::MbedTlsWrapper::SHA256State &state, const ExtensionByteRange &range) const override {
		constexpr idx_t segment_size = 1024ULL * 8ULL;
		data_t segment[segment_size];
		for (idx_t offset = range.start; offset < range.end; offset += segment_size) {
			const idx_t size = MinValue<idx_t>(range.end - offset, segment_size);
			handle.Read(segment, size, offset);
			state.AddBytes(const_data_ptr_cast(segment), size);
		}
	}

private:
	FileHandle &handle;
};

//! The bytes that a signature signs: one or more ranges of the extension, hashed as if they were one sequence
typedef vector<ExtensionByteRange> ExtensionSignedBytes;

//! Splits signed bytes into the chunks that are hashed separately. A chunk can span more than one range
static vector<ExtensionSignedBytes> SplitIntoHashChunks(const ExtensionSignedBytes &signed_bytes) {
	const idx_t max_chunk_size = 1024ULL * 1024ULL;

	vector<ExtensionSignedBytes> chunks;
	idx_t remaining_in_chunk = 0;
	for (auto &range : signed_bytes) {
		idx_t offset = range.start;
		while (offset < range.end) {
			if (remaining_in_chunk == 0) {
				chunks.emplace_back();
				remaining_in_chunk = max_chunk_size;
			}
			const idx_t size = MinValue<idx_t>(range.end - offset, remaining_in_chunk);
			chunks.back().push_back({offset, offset + size});
			offset += size;
			remaining_in_chunk -= size;
		}
	}
	return chunks;
}

//! Hashes one chunk of an extension that is being checked for a valid signature
class ExtensionHashTask : public BaseExecutorTask {
public:
	ExtensionHashTask(TaskExecutor &executor, const ExtensionSignatureSource &source_p,
	                  const ExtensionSignedBytes &chunk_p, string &hash_p)
	    : BaseExecutorTask(executor), source(source_p), chunk(chunk_p), hash(hash_p) {
	}

public:
	void ExecuteTask() override {
		duckdb_mbedtls::MbedTlsWrapper::SHA256State state;
		for (auto &range : chunk) {
			source.AddToHash(state, range);
		}
		hash = state.Finalize();
	}

	string TaskType() const override {
		return "ExtensionHashTask";
	}

private:
	const ExtensionSignatureSource &source;
	const ExtensionSignedBytes &chunk;
	string &hash;
};

//! Computes the hash that a signature signs, for every one of `signed_bytes`: the SHA-256 hash of the concatenated
//! SHA-256 hashes of its chunks. Signatures of different algorithms sign bytes that largely overlap, so a chunk that
//! is the same for all of them is hashed once.
static vector<string> ComputeSignedHashes(DatabaseInstance &db, const ExtensionSignatureSource &source,
                                          const vector<ExtensionSignedBytes> &signed_bytes) {
	// the chunks to hash, and for every one of signed_bytes the chunks it is made of
	vector<ExtensionSignedBytes> chunks;
	vector<vector<idx_t>> chunk_indexes;
	for (auto &bytes : signed_bytes) {
		vector<idx_t> indexes;
		for (auto &chunk : SplitIntoHashChunks(bytes)) {
			// the bytes that are signed only differ near the end of the extension, so a chunk that is shared sits
			// at the same position in the first one
			const idx_t position = indexes.size();
			if (!chunk_indexes.empty() && position < chunk_indexes[0].size() &&
			    chunks[chunk_indexes[0][position]] == chunk) {
				indexes.push_back(chunk_indexes[0][position]);
				continue;
			}
			indexes.push_back(chunks.size());
			chunks.push_back(std::move(chunk));
		}
		chunk_indexes.push_back(std::move(indexes));
	}

	// the chunks are hashed by the worker threads of the scheduler and by this thread, which waits for all of them
	vector<string> chunk_hashes(chunks.size());
	TaskExecutor executor(TaskScheduler::GetScheduler(db));
	vector<unique_ptr<BaseExecutorTask>> tasks;
	tasks.reserve(chunks.size());
	for (idx_t i = 0; i < chunks.size(); i++) {
		tasks.push_back(make_uniq<ExtensionHashTask>(executor, source, chunks[i], chunk_hashes[i]));
	}
	executor.ScheduleTasks(std::move(tasks));
	executor.WorkOnTasks();

	vector<string> result;
	for (auto &indexes : chunk_indexes) {
		string hash_concatenation;
		hash_concatenation.reserve(32 * indexes.size()); // 256 bits -> 32 bytes per chunk
		for (auto &index : indexes) {
			hash_concatenation += chunk_hashes[index];
		}
		result.push_back(duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(hash_concatenation));
	}
	return result;
}

static string FilterZeroAtEnd(string s) {
	while (!s.empty() && s.back() == '\0') {
		s.pop_back();
	}
	return s;
}

ParsedExtensionMetaData ExtensionHelper::ParseExtensionMetaData(const char *metadata) noexcept {
	ParsedExtensionMetaData result;

	vector<string> metadata_field;
	for (idx_t i = 0; i < 8; i++) {
		string field = string(metadata + i * 32, 32);
		metadata_field.emplace_back(field);
	}

	std::reverse(metadata_field.begin(), metadata_field.end());

	// Fetch the magic value and early out if this is invalid: the rest will just be bogus
	result.magic_value = FilterZeroAtEnd(metadata_field[0]);
	if (!result.AppearsValid()) {
		return result;
	}

	result.platform = FilterZeroAtEnd(metadata_field[1]);

	result.extension_version = FilterZeroAtEnd(metadata_field[3]);

	auto extension_abi_metadata = FilterZeroAtEnd(metadata_field[4]);

	if (extension_abi_metadata == "C_STRUCT") {
		result.abi_type = ExtensionABIType::C_STRUCT;
		result.duckdb_capi_version = FilterZeroAtEnd(metadata_field[2]);
	} else if (extension_abi_metadata == "C_STRUCT_UNSTABLE") {
		result.abi_type = ExtensionABIType::C_STRUCT_UNSTABLE;
		result.duckdb_version = FilterZeroAtEnd(metadata_field[2]);
	} else if (extension_abi_metadata == "CPP" || extension_abi_metadata.empty()) {
		result.abi_type = ExtensionABIType::CPP;
		result.duckdb_version = FilterZeroAtEnd(metadata_field[2]);
	} else {
		result.abi_type = ExtensionABIType::UNKNOWN;
		result.duckdb_version = "unknown";
		result.extension_abi_metadata = extension_abi_metadata;
	}

	result.signature = string(metadata, ParsedExtensionMetaData::FOOTER_SIZE - ParsedExtensionMetaData::SIGNATURE_SIZE);
	return result;
}

ParsedExtensionMetaData ExtensionHelper::ParseExtensionMetaData(FileHandle &handle) {
	string metadata_segment;
	metadata_segment.resize(ParsedExtensionMetaData::FOOTER_SIZE);

	if (handle.GetFileSize() < ParsedExtensionMetaData::FOOTER_SIZE) {
		throw InvalidInputException(
		    "File '%s' is not a DuckDB extension. Valid DuckDB extensions must be at least %llu bytes", handle.path,
		    ParsedExtensionMetaData::FOOTER_SIZE);
	}

	handle.Read((void *)metadata_segment.data(), metadata_segment.size(),
	            handle.GetFileSize() - ParsedExtensionMetaData::FOOTER_SIZE);

	return ParseExtensionMetaData(metadata_segment.data());
}

//! Reads the signature block of an extension, which ends where the metadata starts. Returns false if the extension
//! has no signature block that this version can read
static bool TryReadSignatureBlock(const ExtensionSignatureSource &source, idx_t block_end,
                                  ExtensionSignatureBlock &block, idx_t &block_size) {
	if (block_end < ExtensionSignatureBlock::TRAILER_SIZE) {
		return false;
	}
	data_t trailer[ExtensionSignatureBlock::TRAILER_SIZE];
	source.Read(trailer, ExtensionSignatureBlock::TRAILER_SIZE, block_end - ExtensionSignatureBlock::TRAILER_SIZE);
	idx_t entry_count;
	if (!ExtensionSignatureBlock::TryParseTrailer(trailer, block_size, entry_count) || block_size > block_end) {
		return false;
	}
	auto block_data = make_unsafe_uniq_array<data_t>(block_size);
	source.Read(block_data.get(), block_size, block_end - block_size);
	return ExtensionSignatureBlock::TryParse(block_data.get(), block_size, entry_count, block);
}

//! Checks whether an extension has a valid signature of a key that is trusted for the repository. `signed_size` is
//! the size of the extension without the RSA signature in its last 256 bytes.
//!
//! One valid signature of one trusted key is enough. An RSA key signs the last 256 bytes of the extension, any other
//! key signs an entry of the signature block (see ExtensionSignatureBlock). Which signatures count is decided by the
//! keys that the repository trusts, never by what the extension file holds: a repository that only trusts SLH-DSA
//! keys does not accept an extension on its RSA signature.
static bool CheckKnownSignatures(DatabaseInstance &db, const ExtensionSignatureSource &source, idx_t signed_size,
                                 const string &rsa_signature, ExtensionRepositoryType repository_type,
                                 const string &repository_name, optional_ptr<string> signature_key_fingerprint) {
	vector<ExtensionSigningKey> rsa_keys;
	vector<ExtensionSigningKey> block_keys;
	for (auto &pem_key : ExtensionHelper::GetTrustedPublicKeys(db, repository_type, repository_name)) {
		auto key = ExtensionSigningKey::FromPEM(pem_key);
		if (key.UsesSignatureBlock()) {
			block_keys.push_back(std::move(key));
		} else {
			rsa_keys.push_back(std::move(key));
		}
	}

	// the bytes that the signatures sign: the RSA signature signs everything before it. The signatures in the
	// signature block sign that without the signature block, so the extension binary and the metadata
	vector<ExtensionSignedBytes> signed_bytes;
	ExtensionSignatureBlock block;
	if (!rsa_keys.empty()) {
		signed_bytes.push_back({{0, signed_size}});
	}
	const idx_t metadata_size = ParsedExtensionMetaData::FOOTER_SIZE - ParsedExtensionMetaData::SIGNATURE_SIZE;
	bool has_block = false;
	if (!block_keys.empty() && signed_size >= metadata_size) {
		const idx_t block_end = signed_size - metadata_size;
		idx_t block_size;
		has_block = TryReadSignatureBlock(source, block_end, block, block_size);
		if (has_block) {
			signed_bytes.push_back({{0, block_end - block_size}, {block_end, signed_size}});
		}
	}
	if (signed_bytes.empty()) {
		// no key is trusted, or only keys whose signatures the extension does not have
		return false;
	}
	auto hashes = ComputeSignedHashes(db, source, signed_bytes);

	optional_ptr<const ExtensionSigningKey> signing_key;
	// the RSA signature is the cheapest to verify, so it goes first
	for (auto &key : rsa_keys) {
		if (key.Verify(hashes[0], rsa_signature)) {
			signing_key = key;
			break;
		}
	}
	if (!signing_key && has_block) {
		// a signature names its key, so it is only ever verified with that one key
		for (auto &entry : block.entries) {
			for (auto &key : block_keys) {
				if (static_cast<uint16_t>(key.algorithm) != entry.algorithm || key.key_id != entry.key_id) {
					continue;
				}
				if (key.Verify(hashes.back(), entry.signature)) {
					signing_key = key;
					break;
				}
			}
			if (signing_key) {
				break;
			}
		}
	}
	if (!signing_key) {
		return false;
	}
	if (signature_key_fingerprint) {
		// report the fingerprint of the matching key in the same format as CREATE EXTENSION REPOSITORY
		*signature_key_fingerprint = signing_key->GetFingerprint();
	}
	return true;
}

bool ExtensionHelper::CheckExtensionSignature(DatabaseInstance &db, FileHandle &handle,
                                              ParsedExtensionMetaData &parsed_metadata,
                                              ExtensionRepositoryType repository_type, const string &repository_name) {
	auto signature_offset = handle.GetFileSize() - ParsedExtensionMetaData::SIGNATURE_SIZE;

	handle.Read((void *)parsed_metadata.signature.data(), parsed_metadata.signature.size(), signature_offset);

	ExtensionFileSource source(handle);
	return CheckKnownSignatures(db, source, signature_offset, parsed_metadata.signature, repository_type,
	                            repository_name, nullptr);
}

bool ExtensionHelper::CheckExtensionBufferSignature(DatabaseInstance &db, const char *buffer, idx_t buffer_length,
                                                    const string &signature, ExtensionRepositoryType repository_type,
                                                    const string &repository_name,
                                                    optional_ptr<string> signature_key_fingerprint) {
	ExtensionBufferSource source(buffer);
	return CheckKnownSignatures(db, source, buffer_length, signature, repository_type, repository_name,
	                            signature_key_fingerprint);
}

bool ExtensionHelper::CheckExtensionBufferSignature(DatabaseInstance &db, const char *buffer, idx_t total_buffer_length,
                                                    ExtensionRepositoryType repository_type,
                                                    const string &repository_name,
                                                    optional_ptr<string> signature_key_fingerprint) {
	auto signature_offset = total_buffer_length - ParsedExtensionMetaData::SIGNATURE_SIZE;
	string signature = std::string(buffer + signature_offset, ParsedExtensionMetaData::SIGNATURE_SIZE);

	return CheckExtensionBufferSignature(db, buffer, signature_offset, signature, repository_type, repository_name,
	                                     signature_key_fingerprint);
}

#ifndef WASM_LOADABLE_EXTENSIONS
// The trusted user-provided repositories for which is_installed holds. This only feeds an error message, so a
// repository file that cannot be read is skipped rather than reported
static vector<string> FindUserRepositoryInstalls(DatabaseInstance &db, FileSystem &fs,
                                                 const std::function<bool(const string &)> &is_installed) {
	vector<string> result;
	if (!ExtensionRepositoryManager::TrustsExistingRepositories(db)) {
		return result;
	}
	try {
		for (auto &repository : ExtensionRepositoryManager::GetRepositories(db, fs)) {
			if (is_installed(repository.name)) {
				result.push_back(repository.name);
			}
		}
	} catch (std::exception &) {
		result.clear();
	}
	return result;
}
#endif

//! Resolves the repository named in a FROM clause, with its name normalized; returns false if there is none
static bool TryResolveLoadRepository(DatabaseInstance &db, FileSystem &fs, const string &repository_name,
                                     ExtensionRepository &repository) {
	string name;
	if (!ExtensionRepositoryManager::TryNormalizeRepositoryName(repository_name, name)) {
		name = repository_name;
	}
	if (!ExtensionRepositoryManager::TryGetRepository(db, fs, name, repository) &&
	    !ExtensionRepository::TryGetKnownRepository(name, repository)) {
		return false;
	}
	repository.name = name;
	return true;
}

//! Whether an extension with this install info was installed from exactly this repository.
static bool InstalledFromRepository(const ExtensionInstallInfo &install_info, const ExtensionRepository &repository) {
	if (install_info.mode != ExtensionInstallMode::REPOSITORY) {
		return false;
	}

	bool installed_from_user_repository = install_info.repository_type == ExtensionRepositoryType::USER_PROVIDED;
	bool is_user_repository = repository.type == ExtensionRepositoryType::USER_PROVIDED;
	if (installed_from_user_repository != is_user_repository) {
		return false;
	}
	if (!install_info.repository_name.empty()) {
		return StringUtil::Lower(install_info.repository_name) == repository.name;
	}
	auto &url = install_info.repository_url;
	if (url == repository.path) {
		return true;
	}
	// the built-in repositories are also served over https
	auto http_url = StringUtil::StartsWith(url, "https://") ? "http://" + url.substr(8) : url;
	return ExtensionRepository::TryConvertUrlToKnownRepository(http_url) == repository.name;
}

bool ExtensionHelper::TryInitialLoad(DatabaseInstance &db, FileSystem &fs, const string &extension,
                                     const string &repository_name, bool core_only, ExtensionInitResult &result,
                                     string &error) {
	auto &provider = db.config.GetExternalExtensionProvider();
	if (!provider.SupportsExternalExtensions()) {
		throw PermissionException("Loading external extensions is not supported: this build does not link the "
		                          "loadable_extensions library");
	}
	if (!Settings::Get<EnableExternalAccessSetting>(db)) {
		throw PermissionException("Loading external extensions is disabled through configuration");
	}
	auto filename = fs.ConvertSeparators(extension);

	bool direct_load;

	// resolve the FROM repository (LOAD httpfs FROM core, LOAD x FROM community, LOAD x FROM myrepo). A bare LOAD keeps
	// the flat top-level layout and only resolves core and community extensions; user-provided repositories live in a
	// per-repository subfolder, so their extensions require an explicit FROM to be found
	bool expect_user_repo = false;
	ExtensionRepository expected_repository;
	if (!repository_name.empty()) {
		D_ASSERT(!ExtensionHelper::IsFullPath(extension));
		if (!TryResolveLoadRepository(db, fs, repository_name, expected_repository)) {
			error = StringUtil::Format("'%s' is not a known extension repository", repository_name);
			return false;
		}
		expect_user_repo = expected_repository.type == ExtensionRepositoryType::USER_PROVIDED;
	}

	// the user-provided repositories that have the extension installed, when a bare load cannot find it
	vector<string> installed_in_repositories;

	// shorthand case
	if (!ExtensionHelper::IsFullPath(extension)) {
		direct_load = false;
		string extension_name = ApplyExtensionAlias(extension);
#ifdef WASM_LOADABLE_EXTENSIONS
		string url_template = ExtensionUrlTemplate(&config, "");
		string url = ExtensionFinalizeUrlTemplate(url_template, extension_name);

		char *str = (char *)EM_ASM_PTR(
		    {
			    var jsString = ((typeof runtime == 'object') && runtime && (typeof runtime.whereToLoad == 'function') &&
			                    runtime.whereToLoad)
			                       ? runtime.whereToLoad(UTF8ToString($0))
			                       : (UTF8ToString($1));
			    var lengthBytes = lengthBytesUTF8(jsString) + 1;
			    // 'jsString.length' would return the length of the string as UTF-16
			    // units, but Emscripten C strings operate as UTF-8.
			    var stringOnWasmHeap = _malloc(lengthBytes);
			    stringToUTF8(jsString, stringOnWasmHeap, lengthBytes);
			    return stringOnWasmHeap;
		    },
		    filename.c_str(), url.c_str());
		string address(str);
		free(str);

		filename = address;
#else

		// Local function to process local path
		auto ComputeLocalExtensionPath = [&](const string &base_path, const string &extension_name,
		                                     const string &user_repository) -> string {
			// convert random separators to platform-canonic
			string local_path = fs.ConvertSeparators(base_path);
			// expand ~ in extension directory
			local_path = fs.ExpandPath(local_path);
			auto path_components = PathComponents();
			for (auto &path_ele : path_components) {
				local_path = fs.JoinPath(local_path, path_ele);
			}
			if (!user_repository.empty()) {
				local_path = fs.JoinPath(fs.JoinPath(local_path, "repositories"), user_repository);
			}
			return fs.JoinPath(local_path, extension_name + ".duckdb_extension");
		};

		// Collect all directories to search for extensions
		vector<string> search_directories;
		auto custom_extension_directory = Settings::Get<ExtensionDirectorySetting>(db);
		if (!custom_extension_directory.empty()) {
			search_directories.push_back(custom_extension_directory);
		}

		// Add all configured extension directories
		for (auto &dir : db.config.GetExtensionDirectories()) {
			search_directories.push_back(std::move(dir));
		}

		// Add default extension directory if no custom directories configured
		if (search_directories.empty()) {
			for (const auto &path : ExtensionHelper::DefaultExtensionFolders(fs)) {
				search_directories.push_back(path);
			}
		}

		// Try each directory in sequence until extension is found
		const string user_repository = expect_user_repo ? expected_repository.name : string();
		bool found = false;
		for (const auto &directory : search_directories) {
			filename = ComputeLocalExtensionPath(directory, extension_name, user_repository);
			if (fs.FileExists(filename)) {
				found = true;
				break;
			}
		}

		// If not found in any directory, use the first directory for error reporting
		if (!found) {
			filename = ComputeLocalExtensionPath(search_directories[0], extension_name, user_repository);
			if (repository_name.empty()) {
				installed_in_repositories = FindUserRepositoryInstalls(db, fs, [&](const string &repository) {
					for (const auto &directory : search_directories) {
						if (fs.FileExists(ComputeLocalExtensionPath(directory, extension_name, repository))) {
							return true;
						}
					}
					return false;
				});
			}
		}
#endif
	} else {
		direct_load = true;
		filename = fs.ExpandPath(filename);
	}
	if (!StringUtil::EndsWith(filename, ".duckdb_extension")) {
		throw PermissionException(
		    "DuckDB extensions are files ending with '.duckdb_extension', loading different "
		    "files is not possible, error while loading from '%s', consider 'INSTALL <path>; LOAD <name>;'",
		    filename);
	}
	if (!fs.FileExists(filename)) {
		string message;
		if (!installed_in_repositories.empty()) {
			message = StringUtil::Format("Note: extension '%s' exists in one or more user-provided repositories.\n"
			                             "Consider `LOAD %s FROM <repo_name>`",
			                             extension, extension);
			message += StringUtil::CandidatesMessage(installed_in_repositories, "Candidate repositories");
		} else if (ExtensionHelper::CreateSuggestions(extension, message)) {
			message += "\nInstall it first using \"INSTALL " + extension + "\".";
		}
		error = StringUtil::Format("Extension \"%s\" not found.\n%s", filename, message);
		return false;
	}

	auto handle = fs.OpenFile(filename, FileFlags::FILE_FLAGS_READ);

	// Parse the extension metadata from the extension binary
	auto parsed_metadata = ParseExtensionMetaData(*handle);

	auto metadata_mismatch_error = parsed_metadata.GetInvalidMetadataError();

	if (!metadata_mismatch_error.empty()) {
		metadata_mismatch_error = StringUtil::Format("Failed to load '%s', %s", extension, metadata_mismatch_error);
	}

	auto filebase = fs.ExtractBaseName(filename);
	auto lowercase_extension_name = StringUtil::Lower(filebase);

	// The install info tells us where the extension came from, which determines the keys that are trusted to sign it.
	// Extensions that are loaded directly have no install info: those are verified against the core keys
	unique_ptr<ExtensionInstallInfo> install_info;
	if (!direct_load) {
		install_info =
		    ExtensionInstallInfo::TryReadInfoFile(db.GetContext(), fs, filename + ".info", lowercase_extension_name);
	}

	// a load with an explicit FROM (LOAD x FROM core, LOAD x FROM myrepo) asserts that the extension really came from
	// that repository. This prevents loading an extension under a repository whose signing keys the user did not
	// intend to trust
	if (!repository_name.empty() && install_info) {
		if (!InstalledFromRepository(*install_info, expected_repository)) {
			error =
			    StringUtil::Format("Extension '%s' was not installed from repository '%s'", extension, repository_name);
			return false;
		}
	}

	if (!Settings::Get<AllowUnsignedExtensionsSetting>(db)) {
		bool signature_valid;
		// The recorded origin (from the .info) determines which keys could have signed the extension, but without an
		// explicit FROM a bare load - which is also how autoloading loads - trusts only the fixed core/community keys,
		// never a user-provided repository's own keys. So an extension a repository merely redeploys still loads if it
		// is genuinely core-signed, while one signed by the repository's own key does not. This stops a repointed
		// extension_directory (a repository's served layout matches an extension directory's) from loading native code
		// under a user-provided key.
		bool bare_load = repository_name.empty();
		auto recorded_origin = install_info ? install_info->repository_type : ExtensionRepositoryType::CORE;
		auto trusted_origin = ExtensionHelper::ResolveTrustedSignatureOrigin(!bare_load, core_only, recorded_origin);
		auto signing_repository_name = install_info ? install_info->repository_name : string();
		if (trusted_origin != recorded_origin) {
			// forced onto the core keys - the repository's own name is no longer the trust anchor
			signing_repository_name = string();
		}
		if (parsed_metadata.AppearsValid()) {
			signature_valid =
			    CheckExtensionSignature(db, *handle, parsed_metadata, trusted_origin, signing_repository_name);
		} else {
			signature_valid = false;
		}

		if (!metadata_mismatch_error.empty()) {
			throw InvalidInputException(metadata_mismatch_error);
		}

		if (!signature_valid) {
			// an extension from a user-provided repository is trusted only when the repository is named: a plain load
			// verifies it against the core keys, so it fails here. Keep the message generic - reaching this needs an
			// unusual setup (a repointed extension_directory), and it must not spell out how to load the refused file
			if (bare_load && install_info && install_info->repository_type == ExtensionRepositoryType::USER_PROVIDED) {
				throw IOException("Extension '%s' was installed from a user-provided repository; a plain LOAD only "
				                  "loads core and community extensions. Load it explicitly from its repository.",
				                  extension);
			}
			throw IOException(db.config.error_manager->FormatException(ErrorType::UNSIGNED_EXTENSION, filename));
		}
	} else if (!Settings::Get<AllowExtensionsMetadataMismatchSetting>(db)) {
		if (!metadata_mismatch_error.empty()) {
			// Unsigned extensions AND configuration allowing n, loading allowed, mainly for
			// debugging purposes
			throw InvalidInputException(metadata_mismatch_error);
		}
	}

	auto lib_hdl = provider.OpenLibrary(filename, filebase);

	// Initialize the ExtensionInitResult
	result.filebase = lowercase_extension_name;
	result.filename = filename;
	result.lib_hdl = lib_hdl;
	result.abi_type = parsed_metadata.abi_type;
	result.duckdb_capi_version = parsed_metadata.duckdb_capi_version;

	if (!direct_load) {
		result.install_info = std::move(install_info);

		if (result.install_info->mode == ExtensionInstallMode::UNKNOWN) {
			// The info file was missing, we just set the version, since we have it from the parsed footer
			result.install_info->version = parsed_metadata.extension_version;
		}

		if (result.install_info->version != parsed_metadata.extension_version) {
			throw IOException("Metadata mismatch detected when loading extension '%s'\nPlease try reinstalling the "
			                  "extension using `FORCE INSTALL '%s'`",
			                  filename, extension);
		}
	} else {
		result.install_info = make_uniq<ExtensionInstallInfo>();
		result.install_info->mode = ExtensionInstallMode::NOT_INSTALLED;
		result.install_info->full_path = filename;
		result.install_info->version = parsed_metadata.extension_version;
	}

	return true;
}

ExtensionInitResult ExtensionHelper::InitialLoad(DatabaseInstance &db, FileSystem &fs, const string &extension,
                                                 const string &repository_name, bool core_only) {
	string error;
	ExtensionInitResult result;
	if (!TryInitialLoad(db, fs, extension, repository_name, core_only, result, error)) {
		if (!Settings::Get<AutoinstallKnownExtensionsSetting>(db) || !ExtensionHelper::AllowAutoInstall(extension)) {
			throw IOException(error);
		}
		// the extension load failed - try installing the extension, from the requested repository if one was given
		ExtensionInstallOptions options;
		ExtensionRepository repository;
		if (repository_name.empty() || !TryResolveLoadRepository(db, fs, repository_name, repository)) {
			repository = GetAutoinstallRepository(db);
		}
		options.repository = repository;
		ExtensionHelper::InstallExtension(db, fs, extension, options);
		// try loading again
		if (!TryInitialLoad(db, fs, extension, repository_name, core_only, result, error)) {
			throw IOException(error);
		}
	}
	return result;
}

bool ExtensionHelper::IsFullPath(const string &extension) {
	return StringUtil::Contains(extension, ".") || StringUtil::Contains(extension, "/") ||
	       StringUtil::Contains(extension, "\\");
}

string ExtensionHelper::GetExtensionName(const string &original_name) {
	auto extension = StringUtil::Lower(original_name);
	if (!IsFullPath(extension)) {
		return ExtensionHelper::ApplyExtensionAlias(extension);
	}
	// split the name if it's a full path
	auto splits = StringUtil::Split(StringUtil::Replace(extension, "\\", "/"), '/');
	if (splits.empty()) {
		return ExtensionHelper::ApplyExtensionAlias(extension);
	}
	splits = StringUtil::Split(splits.back(), '.');
	if (splits.empty()) {
		return ExtensionHelper::ApplyExtensionAlias(extension);
	}
	return ExtensionHelper::ApplyExtensionAlias(splits.front());
}

//! Former extensions whose functions are now part of the core library
static constexpr const char *BUILT_IN_EXTENSIONS[] = {"autocomplete"};

bool ExtensionHelper::IsBuiltInExtension(const string &extension, const string &repository) {
	if (IsFullPath(extension)) {
		return false;
	}
	if (!repository.empty()) {
		// only the core repositories ship the former extension; others are handled as usual
		auto repository_name = ExtensionRepository::TryConvertUrlToKnownRepository(repository);
		ExtensionRepository known_repository;
		if (!ExtensionRepository::TryGetKnownRepository(repository_name.empty() ? repository : repository_name,
		                                                known_repository) ||
		    known_repository.type != ExtensionRepositoryType::CORE) {
			return false;
		}
	}
	auto name = GetExtensionName(extension);
	for (auto built_in : BUILT_IN_EXTENSIONS) {
		if (name == built_in) {
			return true;
		}
	}
	return false;
}

//! Describes where a loaded extension came from, for error messages
static string DescribeLoadedOrigin(const ExtensionInfo &loaded) {
	auto &install_info = *loaded.install_info;
	switch (install_info.mode) {
	case ExtensionInstallMode::STATICALLY_LINKED:
		return "DuckDB itself (statically linked)";
	case ExtensionInstallMode::NOT_INSTALLED:
		return StringUtil::Format("file '%s'", loaded.file_path);
	case ExtensionInstallMode::REPOSITORY: {
		auto repository = install_info.repository_name.empty()
		                      ? ExtensionRepository::GetRepository(install_info.repository_url)
		                      : install_info.repository_name;
		return StringUtil::Format("repository '%s' (%s)", repository, loaded.file_path);
	}
	default:
		return StringUtil::Format("'%s'", loaded.file_path);
	}
}

//! A LOAD of an extension that is already loaded only succeeds if it names the origin the loaded copy came from
static void CheckLoadedOrigin(DatabaseInstance &db, FileSystem &fs, const ExtensionLoadOptions &options) {
	auto &extension = options.extension_name;
	bool direct_load = ExtensionHelper::IsFullPath(extension);
	if (!options.alias.empty() || (!direct_load && options.repository.empty())) {
		// a bare LOAD names no origin, so the loaded copy satisfies it
		return;
	}
	auto loaded = ExtensionManager::Get(db).GetExtensionInfo(extension);
	if (!loaded || !loaded->install_info) {
		return;
	}
	auto &install_info = *loaded->install_info;
	bool same_origin;
	string requested_origin;
	if (direct_load && install_info.mode == ExtensionInstallMode::STATICALLY_LINKED) {
		// the built-in copy always takes the place of a file of the same extension
		return;
	}
	if (direct_load) {
		auto path = fs.CanonicalizePath(fs.ExpandPath(fs.ConvertSeparators(extension)));
		same_origin = path == loaded->file_path;
		requested_origin = StringUtil::Format("file '%s'", path);
	} else {
		ExtensionRepository repository;
		if (!TryResolveLoadRepository(db, fs, options.repository, repository)) {
			throw IOException("'%s' is not a known extension repository", options.repository);
		}
		switch (install_info.mode) {
		case ExtensionInstallMode::STATICALLY_LINKED:
			// the linked copy is the one core and core_nightly serve
			same_origin = repository.name == "core" || repository.name == "core_nightly";
			break;
		case ExtensionInstallMode::REPOSITORY:
			same_origin = InstalledFromRepository(install_info, repository);
			break;
		case ExtensionInstallMode::NOT_INSTALLED: {
			same_origin = false;
			auto extension_name = ExtensionHelper::ApplyExtensionAlias(extension);
			for (auto &directory : ExtensionHelper::GetExtensionDirectoryPath(db, fs)) {
				auto install_directory = directory;
				if (repository.type == ExtensionRepositoryType::USER_PROVIDED) {
					install_directory = fs.JoinPath(fs.JoinPath(install_directory, "repositories"), repository.name);
				}
				auto path = fs.JoinPath(install_directory, extension_name + ".duckdb_extension");
				if (!fs.FileExists(path)) {
					continue;
				}

				if (fs.CanonicalizePath(path) == loaded->file_path) {
					auto path_info = ExtensionInstallInfo::TryReadInfoFile(db.GetContext(), fs, path + ".info",
					                                                       StringUtil::Lower(extension_name));
					same_origin = path_info && InstalledFromRepository(*path_info, repository);
				}
				break;
			}
			break;
		}
		default:
			// a custom path or a missing .info records no repository
			same_origin = false;
			break;
		}
		requested_origin = StringUtil::Format("repository '%s'", options.repository);
	}
	if (!same_origin) {
		throw InvalidInputException("Extension '%s' is already loaded from %s, so it cannot also be loaded from %s",
		                            ExtensionHelper::GetExtensionName(extension), DescribeLoadedOrigin(*loaded),
		                            requested_origin);
	}
}

bool ExtensionHelper::LoadCheckedCopy(DatabaseInstance &db, FileSystem &fs, const ExtensionLoadOptions &options,
                                      optional_ptr<ClientContext> context) {
	// Loading a second copy of an extension that is already linked into this binary is an ODR
	// violation, so ask the registry of extensions linked into this binary first.
	// Statically linked extensions are inherently core-trusted, so only take this shortcut for a bare
	// load or an explicit core namespace - never let community/x or myrepo/x resolve to a linked core extension.
	bool allow_static_shortcut = options.repository.empty() || StringUtil::CIEquals(options.repository, "core");
	if (allow_static_shortcut && !ExtensionHelper::IsFullPath(options.extension_name)) {
		auto logical_name = ExtensionHelper::GetExtensionName(options.extension_name);
		DuckDB db_wrapper(db);
		if (ExtensionHelper::LoadExtension(db_wrapper, logical_name) == ExtensionLoadResult::LOADED_EXTENSION) {
			return false;
		}
	}

	if (!options.repository.empty() && ExtensionHelper::IsFullPath(options.extension_name)) {
		throw IOException("Cannot combine a FROM repository with a file path");
	}
	auto &manager = ExtensionManager::Get(db);
	auto info = manager.BeginLoad(options);
	if (!info) {
		return false;
	}
	try {
		LoadExternalExtensionInternal(db, fs, options.extension_name, options.repository, options.core_only, *info,
		                              context);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		info->LoadFail(error);
		throw;
	}
	return true;
}

void ExtensionHelper::LoadExternalExtension(DatabaseInstance &db, FileSystem &fs, const ExtensionLoadOptions &options,
                                            optional_ptr<ClientContext> context) {
	if (IsBuiltInExtension(options.extension_name, options.repository)) {
		return;
	}
	if (!LoadCheckedCopy(db, fs, options, context)) {
		CheckLoadedOrigin(db, fs, options);
	}
}

void ExtensionHelper::LoadExternalExtensionInternal(DatabaseInstance &db, FileSystem &fs, const string &extension,
                                                    const string &repository_name, bool core_only,
                                                    ExtensionActiveLoad &info, optional_ptr<ClientContext> context) {
	auto extension_init_result = InitialLoad(db, fs, extension, repository_name, core_only);
	auto loaded_path = fs.CanonicalizePath(extension_init_result.filename);

	// C++ ABI
	if (extension_init_result.abi_type == ExtensionABIType::CPP) {
		auto init_fun_name = extension_init_result.filebase + "_duckdb_cpp_init";
		ext_init_fun_t init_fun = reinterpret_cast<ext_init_fun_t>(
		    db.config.GetExternalExtensionProvider().TryLoadFunction(extension_init_result.lib_hdl, init_fun_name));
		if (!init_fun) {
			throw IOException("Extension '%s' did not contain the expected entrypoint function '%s'", extension,
			                  init_fun_name);
		}

		try {
			ExtensionLoader loader(info);
			(*init_fun)(loader);
			loader.FinalizeLoad();
		} catch (std::exception &e) {
			ErrorData error(e);
			throw InvalidInputException("Initialization function \"%s\" from file \"%s\" threw an exception: \"%s\"",
			                            init_fun_name, extension_init_result.filename, error.RawMessage());
		}

		D_ASSERT(extension_init_result.install_info);

		info.FinishLoad(*extension_init_result.install_info, loaded_path);
		return;
	}

	// C ABI, V2
	if (UsesCAPIV2(extension_init_result)) {
		auto init_fun_name = extension_init_result.filebase + "_init_c_api_v2";
		auto init_fun_capi_v2 = reinterpret_cast<ext_init_c_api_v2_fun_t>(
		    db.config.GetExternalExtensionProvider().TryLoadFunction(extension_init_result.lib_hdl, init_fun_name));

		if (!init_fun_capi_v2) {
			throw IOException(
			    "File \"%s\" did not contain function \"%s\". Extensions built against the unstable C API, or against "
			    "C API v2.x.y, must use the entrypoint from duckdb_extension_v2.h. To keep using the V1 C API, pin it "
			    "with build_loadable_extension_capi(%s 1 5 6 ...), which provides \"%s_init_c_api\" instead.",
			    extension_init_result.filename, init_fun_name, extension_init_result.filebase,
			    extension_init_result.filebase);
		}

		// The V2 loader state attributes what the extension registers (duckdb_log_sink_types(), duckdb_log_types(),
		// ...) to the name it is handed. That has to be the resolved identity duckdb_extensions() reports, not the raw
		// argument: a load by path carries the path, and `LOAD ... AS alias` registers under the alias.
		const auto &registered_name = info.alias.empty() ? info.extension_name : info.alias;
		db.InvokeExtensionEntrypointV2(extension_init_result, registered_name.GetIdentifierName(), init_fun_capi_v2,
		                               context, /* statically_linked */ false);

		D_ASSERT(extension_init_result.install_info);

		info.FinishLoad(*extension_init_result.install_info, loaded_path);
		return;
	}

	// C ABI, V1
	if (extension_init_result.abi_type == ExtensionABIType::C_STRUCT) {
		auto init_fun_name = extension_init_result.filebase + "_init_c_api";
		ext_init_c_api_fun_t init_fun_capi = reinterpret_cast<ext_init_c_api_fun_t>(
		    db.config.GetExternalExtensionProvider().TryLoadFunction(extension_init_result.lib_hdl, init_fun_name));

		if (!init_fun_capi) {
			throw IOException("File \"%s\" did not contain function \"%s\": %s", extension_init_result.filename,
			                  init_fun_name, db.config.GetExternalExtensionProvider().GetLibraryError());
		}
		// Create the load state
		DuckDBExtensionLoadState load_state(db, extension_init_result);

		auto access = ExtensionAccess::CreateAccessStruct();
		auto result = (*init_fun_capi)(load_state.ToCStruct(), &access);

		// Throw any error that the extension might have encountered
		if (load_state.has_error) {
			load_state.error_data.Throw("An error was thrown during initialization of the extension '" + extension +
			                            "': ");
		}

		// Extensions are expected to either set an error or return true indicating successful initialization
		if (result == false) {
			throw FatalException(
			    "Extension '%s' failed to initialize but did not return an error. This indicates an "
			    "error in the extension: C API extensions should return a boolean `true` to indicate successful "
			    "initialization. "
			    "This means that the Extension may be partially initialized resulting in an inconsistent state of "
			    "DuckDB.",
			    extension);
		}

		D_ASSERT(extension_init_result.install_info);

		info.FinishLoad(*extension_init_result.install_info, loaded_path);
		return;
	}

	throw IOException("Unknown ABI type of value '%s' for extension '%s'",
	                  static_cast<uint8_t>(extension_init_result.abi_type), extension);
}

void ExtensionHelper::LoadExternalExtension(ClientContext &context, const ExtensionLoadOptions &options) {
	LoadExternalExtension(DatabaseInstance::GetDatabase(context), FileSystem::GetFileSystem(context), options, context);
}

string ExtensionHelper::ExtractExtensionPrefixFromPath(const string &path) {
	auto first_colon = path.find(':');
	if (first_colon == string::npos || first_colon < 2) { // needs to be at least two characters because windows c: ...
		return "";
	}
	auto extension = path.substr(0, first_colon);

	if (path.substr(first_colon, 3) == "://") {
		// these are not extensions
		return "";
	}

	D_ASSERT(extension.size() > 1);
	// needs to be alphanumeric
	for (auto &ch : extension) {
		if (!isalnum(static_cast<unsigned char>(ch)) && ch != '_') {
			return "";
		}
	}
	return extension;
}

} // namespace duckdb
