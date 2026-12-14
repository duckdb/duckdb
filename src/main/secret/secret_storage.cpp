#include "duckdb/common/common.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/main/database_file_system.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/buffered_file_reader.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/function/function_set.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/secret/secret_storage.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parser/parsed_data/create_secret_info.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

namespace duckdb {

TransactionSecretStorage::TransactionSecretStorage(const string &name_p)
    : SecretStorage(name_p, TRANSACTION_STORAGE_OFFSET) {
}

TransactionSecretStorage::~TransactionSecretStorage() = default;

unique_ptr<SecretEntry> TransactionSecretStorage::StoreSecret(unique_ptr<const BaseSecret> secret,
                                                              OnCreateConflict on_conflict,
                                                              optional_ptr<CatalogTransaction> transaction) {
	lock_guard<mutex> guard(lock);
	auto entry = secrets.find(secret->GetName());
	if (entry != secrets.end()) {
		switch (on_conflict) {
		case OnCreateConflict::ERROR_ON_CONFLICT:
			throw InvalidInputException("Transaction secret with name %s already exists!", secret->GetName());
		case OnCreateConflict::IGNORE_ON_CONFLICT:
			return nullptr;
		case OnCreateConflict::REPLACE_ON_CONFLICT:
			secrets.erase(entry);
			break;
		default:
			throw InternalException("Unsupported conflict mode for transaction secret");
		}
	}

	auto result = make_uniq<SecretEntry>(std::move(secret));
	result->persist_type = SecretPersistType::TRANSACTION;
	result->storage_mode = storage_name;
	auto secret_name = result->secret->GetName();
	secrets.emplace(secret_name, make_uniq<SecretEntry>(*result));
	return result;
}

vector<SecretEntry> TransactionSecretStorage::AllSecrets(optional_ptr<CatalogTransaction> transaction) {
	lock_guard<mutex> guard(lock);
	vector<SecretEntry> result;
	for (auto &entry : secrets) {
		result.emplace_back(*entry.second);
	}
	return result;
}

void TransactionSecretStorage::DropSecretByName(const Identifier &name, OnEntryNotFound on_entry_not_found,
                                                optional_ptr<CatalogTransaction> transaction) {
	lock_guard<mutex> guard(lock);
	auto entry = secrets.find(name);
	if (entry == secrets.end()) {
		if (on_entry_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			throw InvalidInputException("Failed to remove non-existent transaction secret %s", name);
		}
		return;
	}
	secrets.erase(entry);
}

SecretMatch TransactionSecretStorage::LookupSecret(const string &path, const string &type,
                                                   optional_ptr<CatalogTransaction> transaction) {
	lock_guard<mutex> guard(lock);
	auto best_match = SecretMatch();
	for (auto &entry : secrets) {
		if (entry.second->secret->GetType() == type) {
			best_match = SelectBestMatch(*entry.second, path, tie_break_offset, best_match);
		}
	}
	return best_match;
}

unique_ptr<SecretEntry> TransactionSecretStorage::GetSecretByName(const string &name,
                                                                  optional_ptr<CatalogTransaction> transaction) {
	lock_guard<mutex> guard(lock);
	auto entry = secrets.find(Identifier(name));
	if (entry == secrets.end()) {
		return nullptr;
	}
	return make_uniq<SecretEntry>(*entry->second);
}

SecretMatch SecretStorage::SelectBestMatch(SecretEntry &secret_entry, const string &path, int64_t offset,
                                           SecretMatch &current_best) {
	// Get secret match score
	auto match_score = secret_entry.secret->MatchScore(path);

	// On no match
	if (match_score == NumericLimits<int64_t>::Minimum()) {
		return current_best;
	}

	// The number of characters that match, where 0 means matching the catchall of "*"
	D_ASSERT(match_score >= 0);

	// Apply storage tie-break offset
	match_score = 100 * match_score - offset;

	// Choose the best matching score, tie-breaking on secret name when necessary
	if (match_score > current_best.score) {
		return SecretMatch(secret_entry, match_score);
	} else if (match_score == current_best.score &&
	           secret_entry.secret->GetName() < current_best.GetSecret().GetName()) {
		return SecretMatch(secret_entry, match_score);
	} else {
		return current_best;
	}
}

GlobalSecretStorage::GlobalSecretStorage(DatabaseInstance &db_instance, const string &name_p, const int64_t offset)
    : SecretStorage(name_p, offset), db(db_instance) {
}

GlobalSecretStorage::~GlobalSecretStorage() {
}

unique_ptr<SecretEntry> GlobalSecretStorage::StoreSecret(unique_ptr<const BaseSecret> secret,
                                                         OnCreateConflict on_conflict,
                                                         optional_ptr<CatalogTransaction> transaction) {
	lock_guard<mutex> guard(store_lock);
	auto secret_name = secret->GetName();
	LoadSecret(secret_name);
	auto existing = GetSecretInternal(secret_name);
	if (existing) {
		if (on_conflict == OnCreateConflict::ERROR_ON_CONFLICT) {
			string persist_string = persistent ? "Persistent" : "Temporary";
			string storage_string = persistent ? " in secret storage '" + storage_name + "'" : "";
			throw InvalidInputException("%s secret with name %s already exists%s!", persist_string, secret_name,
			                            storage_string);
		} else if (on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			return nullptr;
		} else if (on_conflict != OnCreateConflict::REPLACE_ON_CONFLICT) {
			throw InternalException("unknown OnCreateConflict found while registering secret");
		}
	}

	// the secret is written completely before it is stored, so a failed write leaves the stored secrets as they were
	WriteSecret(*secret, on_conflict);
	auto secret_entry = make_uniq<SecretEntry>(std::move(secret));
	secret_entry->storage_mode = storage_name;
	secret_entry->persist_type = persistent ? SecretPersistType::PERSISTENT : SecretPersistType::TEMPORARY;
	auto result = make_uniq<SecretEntry>(*secret_entry);
	lock_guard<mutex> secret_guard(secret_lock);
	secrets[secret_name] = std::move(secret_entry);
	return result;
}

vector<SecretEntry> GlobalSecretStorage::AllSecrets(optional_ptr<CatalogTransaction> transaction) {
	LoadAllSecrets();
	vector<SecretEntry> ret_value;
	lock_guard<mutex> secret_guard(secret_lock);
	for (auto &entry : secrets) {
		ret_value.push_back(*entry.second);
	}
	return ret_value;
}

void GlobalSecretStorage::DropSecretByName(const Identifier &name, OnEntryNotFound on_entry_not_found,
                                           optional_ptr<CatalogTransaction> transaction) {
	lock_guard<mutex> guard(store_lock);
	LoadSecret(name);
	if (!GetSecretInternal(name)) {
		if (on_entry_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			string persist_string = persistent ? "persistent" : "temporary";
			string storage_string = persistent ? " in secret storage '" + storage_name + "'" : "";
			throw InvalidInputException("Failed to remove non-existent %s secret %s%s", persist_string, name,
			                            storage_string);
		}
		return;
	}

	{
		lock_guard<mutex> secret_guard(secret_lock);
		secrets.erase(name);
	}
	RemoveSecret(name.GetIdentifierName(), on_entry_not_found);
}

SecretMatch GlobalSecretStorage::LookupSecret(const string &path, const string &type,
                                              optional_ptr<CatalogTransaction> transaction) {
	LoadAllSecrets();
	auto best_match = SecretMatch();
	lock_guard<mutex> secret_guard(secret_lock);
	for (auto &entry : secrets) {
		if (entry.second->secret->GetType() == type) {
			best_match = SelectBestMatch(*entry.second, path, tie_break_offset, best_match);
		}
	}
	return best_match;
}

unique_ptr<SecretEntry> GlobalSecretStorage::GetSecretByName(const string &name,
                                                             optional_ptr<CatalogTransaction> transaction) {
	Identifier secret_name(name);
	LoadSecret(secret_name);
	return GetSecretInternal(secret_name);
}

unique_ptr<SecretEntry> GlobalSecretStorage::GetSecretInternal(const Identifier &name) {
	lock_guard<mutex> secret_guard(secret_lock);
	auto entry = secrets.find(name);
	if (entry == secrets.end()) {
		return nullptr;
	}
	return make_uniq<SecretEntry>(*entry->second);
}

void GlobalSecretStorage::AddLoadedSecret(const Identifier &name, unique_ptr<SecretEntry> secret) {
	lock_guard<mutex> secret_guard(secret_lock);
	secrets.emplace(name, std::move(secret));
}

void GlobalSecretStorage::WriteSecret(const BaseSecret &secret, OnCreateConflict on_conflict) {
	// By default, this writes nothing
}

void GlobalSecretStorage::RemoveSecret(const string &name, OnEntryNotFound on_entry_not_found) {
	// By default, this writes nothing
}

void GlobalSecretStorage::LoadSecret(const Identifier &name) {
	// By default, all secrets are in memory
}

void GlobalSecretStorage::LoadAllSecrets() {
	// By default, all secrets are in memory
}

void PersistentSecretFiles::Set(const Identifier &secret_name, const string &path) {
	lock_guard<mutex> guard(lock);
	paths[secret_name] = path;
}

void PersistentSecretFiles::Remove(const Identifier &secret_name) {
	lock_guard<mutex> guard(lock);
	paths.erase(secret_name);
}

string PersistentSecretFiles::Get(const Identifier &secret_name) {
	lock_guard<mutex> guard(lock);
	auto entry = paths.find(secret_name);
	return entry == paths.end() ? string() : entry->second;
}

bool PersistentSecretFiles::TryGetOtherSecretAt(const string &path, const Identifier &secret_name,
                                                string &other_secret_name) {
	lock_guard<mutex> guard(lock);
	for (auto &entry : paths) {
		if (entry.second == path && entry.first != secret_name) {
			other_secret_name = entry.first.GetIdentifierName();
			return true;
		}
	}
	return false;
}

//! Reads the name that is stored in a secret file, without loading the secret
static bool TryReadSecretName(Context &context, FileSystem &fs, const string &path, string &name) {
	try {
		BufferedFileReader reader(fs, path.c_str());
		if (reader.Finished()) {
			return false;
		}
		BinaryDeserializer deserializer(reader);
		deserializer.Begin();
		deserializer.ReadProperty<Identifier>(100, "type");
		deserializer.ReadProperty<Identifier>(101, "provider");
		name = deserializer.ReadProperty<Identifier>(102, "name").GetIdentifierName();
		return true;
	} catch (std::exception &) {
		return false;
	}
}

LocalFileSecretStorage::LocalFileSecretStorage(SecretManager &manager, DatabaseInstance &db_p, const string &name_p,
                                               const string &secret_path_p)
    : GlobalSecretStorage(db_p, name_p, LOCAL_FILE_STORAGE_OFFSET), manager(manager),
      files(make_shared_ptr<PersistentSecretFiles>()),
      secret_path(FileSystem::ExpandPathWithHome(secret_path_p, FileSystem::GetDefaultHomeDirectory())) {
	persistent = true;

	// Check existence of persistent secret dir
	try {
		auto &fs = FileSystem::GetLocal(db);
		if (fs.DirectoryExists(secret_path)) {
			fs.ListFiles(secret_path, [&](const string &fname, bool is_dir) {
				string full_path = fs.JoinPath(secret_path, fname);

				if (StringUtil::EndsWith(full_path, ".duckdb_secret")) {
					string file_stem = fname.substr(0, fname.size() - 14); // size of file ext
					string secret_name = SecretNameFromFileName(file_stem);
					if (secret_name != file_stem) {
						// the file is either the escaped file of a secret, or a file written before names were
						// escaped that is named after a secret that looks escaped: the file tells which
						TryReadSecretName(db.GetContext(), fs, full_path, secret_name);
					}
					persistent_secrets.insert(Identifier(secret_name));
					files->Set(Identifier(secret_name), full_path);
				}
			});
		}
	} catch (PermissionException &ex) {
		// If LocalFileSystem is specifically disabled (not all external access), skip loading persistent secrets
		if (!VirtualFileSystem::Get(db).SubSystemIsDisabled("LocalFileSystem")) {
			throw;
		}
	}
}

void LocalFileSecretStorage::LoadSecret(const Identifier &entry_name) {
	lock_guard<mutex> guard(load_lock);
	auto secret_lu = persistent_secrets.find(entry_name);
	if (secret_lu == persistent_secrets.end()) {
		return;
	}

	auto &fs = FileSystem::GetLocal(db);

	// the file that was found for this secret, as the file name does not always identify the secret
	string secret_path = files->Get(entry_name);
	if (secret_path.empty()) {
		return;
	}

	// Note each file should contain 1 secret
	try {
		auto file_reader = BufferedFileReader(fs, secret_path.c_str());

		if (!LocalFileSystem::IsPrivateFile(secret_path)) {
			throw IOException(
			    "The secret file '%s' has incorrect permissions! Please set correct permissions or remove file",
			    secret_path);
		}

		if (!file_reader.Finished()) {
			BinaryDeserializer deserializer(file_reader);

			deserializer.Begin();
			auto deserialized_secret = manager.DeserializeSecret(deserializer, secret_path);
			deserializer.End();

			auto entry = make_uniq<SecretEntry>(std::move(deserialized_secret));
			entry->storage_mode = SecretManager::LOCAL_FILE_STORAGE_NAME;
			entry->persist_type = SecretPersistType::PERSISTENT;

			persistent_secrets.erase(secret_lu);
			files->Set(entry->secret->GetName(), secret_path);
			AddLoadedSecret(entry_name, std::move(entry));
			return;
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		switch (error.Type()) {
		case ExceptionType::SERIALIZATION:
			throw SerializationException(
			    "Failed to deserialize the persistent secret file: '%s'. The file maybe be "
			    "corrupt, please remove the file, restart and try again. (error message: '%s')",
			    secret_path, error.RawMessage());
		case ExceptionType::IO:
		case ExceptionType::FILE_NOT_FOUND:
			throw IOException(
			    "Failed to open the persistent secret file: '%s'. Some other process may have removed it, "
			    "please restart and try again. (error message: '%s')",
			    secret_path, error.RawMessage());
		default:
			throw;
		}
	}

	throw SerializationException("Failed to deserialize secret %s from '%s': file appears empty! Please remove the "
	                             "file, restart and try again",
	                             entry_name, secret_path);
}

void LocalFileSecretStorage::LoadAllSecrets() {
	vector<Identifier> names;
	{
		lock_guard<mutex> guard(load_lock);
		for (auto &name : persistent_secrets) {
			names.push_back(name);
		}
	}
	for (auto &name : names) {
		LoadSecret(name);
	}
}

static void WriteSecretFileToDisk(Context &context, FileSystem &fs, const string &path, const BaseSecret &secret) {
	auto open_flags = FileFlags::FILE_FLAGS_WRITE;
	// Ensure we are writing to a private file with 600 permission
	open_flags |= FileFlags::FILE_FLAGS_PRIVATE;
	// Create the file, which must not exist yet
	open_flags |= FileFlags::FILE_FLAGS_FILE_CREATE_NEW;

	auto file_writer = BufferedFileWriter(fs, context, path, open_flags);

	auto serializer = BinarySerializer(file_writer);
	serializer.Begin();
	secret.Serialize(serializer);
	serializer.End();

	// a file system can report a failed write only when the file is synced or closed
	file_writer.Sync();
	file_writer.Close();
}

struct SecretNameEscape {
	char character;
	const char *escaped;
};

static const SecretNameEscape SECRET_NAME_ESCAPES[] = {{'%', "%25"}, {'/', "%2F"},  {'\\', "%5C"},
                                                       {':', "%3A"}, {'\0', "%00"}, {'.', "%2E"}};

string LocalFileSecretStorage::SecretFileName(const string &secret_name) {
	string result;
	for (idx_t i = 0; i < secret_name.size(); i++) {
		auto c = secret_name[i];
		bool escaped = false;
		for (auto &escape : SECRET_NAME_ESCAPES) {
			// a dot is only escaped at the start of the name, so that the file is never "." or ".." or hidden
			if (c == escape.character && (c != '.' || i == 0)) {
				result += escape.escaped;
				escaped = true;
				break;
			}
		}
		if (!escaped) {
			result += c;
		}
	}
	return result + ".duckdb_secret";
}

string LocalFileSecretStorage::SecretNameFromFileName(const string &file_name) {
	string result;
	for (idx_t i = 0; i < file_name.size(); i++) {
		bool unescaped = false;
		for (auto &escape : SECRET_NAME_ESCAPES) {
			if (file_name.compare(i, 3, escape.escaped) == 0) {
				result += escape.character;
				i += 2;
				unescaped = true;
				break;
			}
		}
		if (!unescaped) {
			result += file_name[i];
		}
	}
	return result;
}

void LocalFileSecretStorage::WriteSecret(const BaseSecret &secret, OnCreateConflict on_conflict) {
	auto &fs = FileSystem::GetLocal(db);

	// We may need to create the secret dir here if the directory was not present during LocalFileSecretStorage
	// construction
	if (!fs.DirectoryExists(secret_path)) {
		try {
			fs.CreateDirectoriesRecursive(secret_path);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			if (error.Type() == ExceptionType::IO || error.Type() == ExceptionType::FILE_NOT_FOUND) {
				throw IOException("Failed to initialize persistent storage directory. (original error: '%s')",
				                  error.RawMessage());
			}
			throw;
		}
	}

	auto &secret_name = secret.GetName();
	// a replaced secret keeps its file, which can predate escaped names, and a new secret gets its escaped name
	string file_path = files->Get(secret_name);
	if (file_path.empty()) {
		file_path = fs.JoinPath(secret_path, SecretFileName(secret_name.GetIdentifierName()));
		string other_secret;
		if (files->TryGetOtherSecretAt(file_path, secret_name, other_secret)) {
			throw IOException(
			    "Failed to write the file '%s' of the secret \"%s\": the file belongs to the secret \"%s\"", file_path,
			    secret_name.GetIdentifierName(), other_secret);
		}
	}
	string temp_path = file_path + ".tmp-" + UUID::ToString(UUID::GenerateRandomUUID());

	// the complete file is renamed over the secret's file in one step, so a crash leaves the old file or the new one
	try {
		WriteSecretFileToDisk(db.GetContext(), fs, temp_path, secret);
		fs.MoveFile(temp_path, file_path);
	} catch (...) {
		// the secret is not stored, so the temporary file goes, and its error cannot replace the one being reported
		try {
			fs.TryRemoveFile(temp_path);
		} catch (...) { // NOLINT
		}
		throw;
	}
	files->Set(secret_name, file_path);
}

void LocalFileSecretStorage::RemoveSecret(const string &secret, OnEntryNotFound on_entry_not_found) {
	auto &fs = FileSystem::GetLocal(db);
	string file = files->Get(Identifier(secret));
	if (file.empty()) {
		file = fs.JoinPath(secret_path, SecretFileName(secret));
	}
	files->Remove(Identifier(secret));
	{
		lock_guard<mutex> guard(load_lock);
		persistent_secrets.erase(Identifier(secret));
	}
	try {
		fs.RemoveFile(file);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() == ExceptionType::IO || error.Type() == ExceptionType::FILE_NOT_FOUND) {
			throw IOException("Failed to remove secret file '%s', the file may have been removed by another duckdb "
			                  "instance. (original error: '%s')",
			                  file, error.RawMessage());
		}
		throw;
	}
}

//===--------------------------------------------------------------------===//
// ConnectionSecretStorage
//===--------------------------------------------------------------------===//
namespace {

constexpr const char *CONNECTION_SECRET_STATE_KEY = "connection_secret_storage";

//! Per-connection secret container. Lives on the ClientContext's RegisteredStateManager, so it is destroyed exactly
//! when the connection (its ClientContext) goes away - giving automatic, crash-robust cleanup with no cooperation.
//! Rollback needs no versioning: the container is private to a single connection, and a connection runs one
//! transaction at a time, so there is never a second snapshot to serve.
//! All that is needed is undo - the pre-image of every secret the active transaction touched, replayed if it aborts.
struct ConnectionSecretState : public ClientContextState {
	mutex lock;
	//! The secrets of this connection: the last committed state, plus the changes of the active transaction
	identifier_map_t<unique_ptr<SecretEntry>> secrets;

	//! Records the pre-image of `name` before the active transaction modifies it, so that a rollback can restore it.
	//! Only the first change per name is recorded, making the undo replay order-independent.
	void StageChange(MetaTransaction &transaction, const Identifier &name) {
		if (undo_transaction_id != transaction.global_transaction_id) {
			// First change of a new transaction: any leftover pre-images belong to a transaction that already ended
			undo_log.clear();
			undo_transaction_id = transaction.global_transaction_id;
		}
		if (undo_log.find(name) != undo_log.end()) {
			return;
		}
		auto entry = secrets.find(name);
		auto pre_image = entry == secrets.end() ? nullptr : make_uniq<SecretEntry>(*entry->second);
		undo_log.emplace(name, std::move(pre_image));
	}

	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override {
		lock_guard<mutex> guard(lock);
		undo_log.clear();
	}

	void TransactionRollback(MetaTransaction &transaction, ClientContext &context) override {
		lock_guard<mutex> guard(lock);
		for (auto &entry : undo_log) {
			if (entry.second) {
				secrets[entry.first] = std::move(entry.second);
			} else {
				// The secret did not exist before the transaction
				secrets.erase(entry.first);
			}
		}
		undo_log.clear();
	}

private:
	//! Pre-images of the secrets modified by the active transaction, a null entry meaning "did not exist"
	identifier_map_t<unique_ptr<SecretEntry>> undo_log;
	//! The transaction the pre-images belong to
	transaction_t undo_transaction_id = 0;
};

//! Fetch the calling connection's secret container. With create=false returns nullptr when there is no context or no
//! container yet; with create=true it allocates the container on the context (used by StoreSecret).
optional_ptr<ConnectionSecretState> GetConnectionState(optional_ptr<CatalogTransaction> transaction, bool create) {
	if (!transaction || !transaction->HasContext()) {
		return nullptr;
	}
	auto &context = transaction->GetContext();
	if (create) {
		return context.GetContext()
		    .GetRegisteredState()
		    .GetOrCreate<ConnectionSecretState>(CONNECTION_SECRET_STATE_KEY)
		    .get();
	}
	return context.GetContext().GetRegisteredState().Get<ConnectionSecretState>(CONNECTION_SECRET_STATE_KEY).get();
}

} // namespace

unique_ptr<SecretEntry> ConnectionSecretStorage::StoreSecret(unique_ptr<const BaseSecret> secret,
                                                             OnCreateConflict on_conflict,
                                                             optional_ptr<CatalogTransaction> transaction) {
	auto state = GetConnectionState(transaction, true);
	if (!state) {
		throw InvalidInputException("Cannot create a connection-scoped secret without an active client context");
	}
	lock_guard<mutex> guard(state->lock);
	// Copy the name: we std::move(secret) below, after which a reference into it would dangle and the entry would be
	// inserted under a garbage key (breaking later name-keyed lookups like DROP / GetSecretByName).
	auto name = secret->GetName();

	auto existing = state->secrets.find(name);
	if (existing != state->secrets.end()) {
		switch (on_conflict) {
		case OnCreateConflict::ERROR_ON_CONFLICT:
			throw InvalidInputException("Connection secret with name '%s' already exists", name.GetIdentifierName());
		case OnCreateConflict::IGNORE_ON_CONFLICT:
			return nullptr;
		default: // REPLACE_ON_CONFLICT
			break;
		}
	}

	auto entry = make_uniq<SecretEntry>(std::move(secret));
	entry->persist_type = SecretPersistType::TEMPORARY;
	entry->storage_mode = storage_name;
	auto result = make_uniq<SecretEntry>(*entry);
	state->StageChange(MetaTransaction::Get(transaction->GetContext()), name);
	state->secrets[name] = std::move(entry);
	return result;
}

SecretMatch ConnectionSecretStorage::LookupSecret(const string &path, const string &type,
                                                  optional_ptr<CatalogTransaction> transaction) {
	auto state = GetConnectionState(transaction, false);
	if (!state) {
		// No connection context (or nothing stored yet) - decline, so the global storages serve this lookup.
		return SecretMatch();
	}
	lock_guard<mutex> guard(state->lock);
	auto best_match = SecretMatch();
	for (auto &entry : state->secrets) {
		if (entry.second->secret->GetType() == type) {
			best_match = SelectBestMatch(*entry.second, path, tie_break_offset, best_match);
		}
	}
	return best_match;
}

unique_ptr<SecretEntry> ConnectionSecretStorage::GetSecretByName(const string &name,
                                                                 optional_ptr<CatalogTransaction> transaction) {
	auto state = GetConnectionState(transaction, false);
	if (!state) {
		return nullptr;
	}
	lock_guard<mutex> guard(state->lock);
	auto entry = state->secrets.find(Identifier(name));
	if (entry == state->secrets.end()) {
		return nullptr;
	}
	return make_uniq<SecretEntry>(*entry->second);
}

void ConnectionSecretStorage::DropSecretByName(const Identifier &name, OnEntryNotFound on_entry_not_found,
                                               optional_ptr<CatalogTransaction> transaction) {
	auto state = GetConnectionState(transaction, false);
	idx_t erased = 0;
	if (state) {
		lock_guard<mutex> guard(state->lock);
		if (state->secrets.find(name) != state->secrets.end()) {
			state->StageChange(MetaTransaction::Get(transaction->GetContext()), name);
			erased = state->secrets.erase(name);
		}
	}
	if (erased == 0 && on_entry_not_found == OnEntryNotFound::THROW_EXCEPTION) {
		throw InvalidInputException("Connection secret with name '%s' not found", name.GetIdentifierName());
	}
}

vector<SecretEntry> ConnectionSecretStorage::AllSecrets(optional_ptr<CatalogTransaction> transaction) {
	vector<SecretEntry> result;
	auto state = GetConnectionState(transaction, false);
	if (!state) {
		return result;
	}
	lock_guard<mutex> guard(state->lock);
	for (auto &entry : state->secrets) {
		result.push_back(*entry.second);
	}
	return result;
}

} // namespace duckdb
