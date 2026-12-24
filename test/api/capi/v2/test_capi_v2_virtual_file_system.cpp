#include "test_capi_v2.hpp"
#include "duckdb/main/capi_v2/capi_v2_internal.hpp"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

// ---------------------------------------------------------------------------
// V2 virtual file system tests: register an in-memory file system under the
// "mem://" scheme and drive it through SQL (read_csv, glob, COPY TO) and
// through the C file API.
//
// Callbacks avoid Catch assertions: a REQUIRE would throw through the C
// callback boundary into the engine. On failure they populate the provided
// error slot and return; the failure then surfaces as a query error that the
// test asserts on. Cross-callback observations are latched into the file
// system's own state and asserted after the query.
// ---------------------------------------------------------------------------

namespace test_capi_v2 {

namespace {

constexpr const char *SCHEME = "mem://";

// The backing store: full path -> contents, plus explicitly created directories. Directories also exist implicitly
// as prefixes of file paths, the way an object store behaves.
// A path whose stat runs `MemFs::on_probe_stat`, so a test can use the context the stat callback receives.
constexpr const char *CONTEXT_PROBE_PATH = "mem://context_probe";

struct MemFs {
	std::mutex lock;
	std::map<std::string, std::string> files;
	std::set<std::string> dirs;

	std::atomic<int> opens {0};
	std::atomic<int> failed_opens {0};
	std::atomic<int> closes {0};
	std::atomic<int> aborts {0};
	std::atomic<int> file_data_destroyed {0};
	std::atomic<int> read_at_calls {0};
	std::atomic<int> write_at_calls {0};
	std::atomic<int> sync_calls {0};
	std::atomic<int> user_data_destroyed {0};

	// Whether a read or write ever started anywhere but where the previous one on that file ended.
	std::atomic<bool> read_out_of_order {false};
	std::atomic<bool> write_out_of_order {false};

	// What the open callback reports for every file.
	bool seekable = true;
	bool on_disk = false;
	// Whether listing a directory that does not exist is reported as such, rather than as empty.
	bool strict_dirs = false;
	// Whether the path stat describes a file without reporting that it exists.
	bool stat_forgets_exists = false;
	// Whether the path stat leaves out the type of a file.
	bool stat_omits_type = false;
	// Whether the open reports what it learned, rather than leave the engine with what it was given.
	bool open_reports_metadata = true;
	// Whether the truncate callback reports an error.
	bool truncate_fails = false;
	// Whether the close callback reports an error, as an upload that did not complete would.
	bool close_fails = false;
	// Whether both stat callbacks report every file as a pipe.
	bool report_pipe = false;
	// Whether the open looks up a secret through its client's context, as a file system taking credentials from one
	// would, and the name it looks up.
	bool open_looks_up_secret = false;
	std::string open_secret_name = "absent";
	// Whether the close and sync callbacks try what the context of the database instance they receive offers.
	bool probe_instance_context = false;
	// Run by the stat callback of CONTEXT_PROBE_PATH with the context it receives, while set.
	std::function<void(duckdb_v2_context_handle)> on_probe_stat;
	// Set while the database is destroyed: the list callback then counts the contexts it is handed.
	std::atomic<bool> tearing_down {false};
	// Whether the close callback counts them too, while set.
	bool teardown_counts_closes = false;
	std::atomic<int> teardown_lists {0};
	std::atomic<int> teardown_closes {0};
	std::atomic<int> teardown_contexts {0};
	std::atomic<int> teardown_context_errors {0};

	// Latched by the callbacks.
	std::string last_open_path;
	bool last_open_for_write = false;
	bool last_open_parallel = false;
	int last_open_lock = 0; // 0 none, 1 shared, 2 exclusive
	std::vector<DUCKDB_V2_FILE_FLAG> last_open_flags;
	bool last_open_had_context = false;
	// How many opens looked up a secret through their context, and how many found it.
	int secret_lookups = 0;
	int secrets_found = 0;
	// What the close and sync callbacks saw through the context of the database instance.
	struct InstanceProbe {
		std::atomic<int> probes {0};
		std::atomic<int> not_instance {0};
		std::atomic<int> failed_calls {0};
		std::atomic<int> refused_client_calls {0};
		std::atomic<int> secrets_found {0};
		std::atomic<int> connection_secrets_found {0};
		// Set while the database shuts down, to tell the probes of its closing checkpoint from earlier ones.
		std::atomic<bool> shutting_down {false};
		std::atomic<int> shutdown_probes {0};
		std::atomic<int> shutdown_failed_calls {0};
		std::atomic<int> shutdown_secrets_found {0};
		// Shutdown probes whose search_path read and option write both failed for want of a connection.
		std::atomic<int> shutdown_connection_refusals {0};
		std::mutex lock;
		std::string setting;
		std::string shutdown_setting;
		std::string last_error;
	} instance_probe;
	// Every path an open for writing was given the context of a connection for.
	std::set<std::string> written_with_context;
	// Every path an open for writing was given the context of the database instance for.
	std::set<std::string> written_with_instance_context;
	std::string last_open_value;
	std::map<std::string, idx_t> listed_sizes; // path -> size a listing reported at open

	bool IsDirectory(const std::string &path) {
		if (dirs.count(path)) {
			return true;
		}
		auto prefix = path + "/";
		auto it = files.lower_bound(prefix);
		return it != files.end() && it->first.compare(0, prefix.size(), prefix) == 0;
	}
};

struct MemHandle {
	MemFs *fs;
	std::string path;
	// Where the previous read and write ended.
	idx_t read_end = 0;
	idx_t write_end = 0;
};

void VfsFail(duckdb_v2_error_info_handle *err, DUCKDB_V2_ERROR code, const std::string &message) {
	duckdb_v2_error_info_set_code(*err, code);
	auto message_str = std::string_view(message);
	duckdb_v2_error_info_set_text(*err, message_str.data(), message_str.size());
}

// The file system, from the shared info handle a callback holds.
// The per-file state the open stashed, and the file system reached through it.
MemHandle &VfsFile(void *file) {
	return *static_cast<MemHandle *>(file);
}
MemFs &VfsOf(void *file) {
	return *VfsFile(file).fs;
}
MemFs &VfsOf(duckdb_v2_vfs_info_handle info, duckdb_v2_error_info_handle *err) {
	void *data = nullptr;
	duckdb_v2_vfs_info_get_user_data(info, &data, err);
	return *static_cast<MemFs *>(data);
}

// The scope of a context, or -1 for none.
int ScopeOf(duckdb_v2_context_handle context) {
	DUCKDB_V2_CONTEXT_SCOPE scope = DUCKDB_V2_CONTEXT_SCOPE_INSTANCE;
	if (!context || duckdb_v2_context_get_scope(context, &scope, nullptr) != DUCKDB_V2_ERROR_NONE) {
		return -1;
	}
	return scope;
}

// The context of the client performing the operation, or null when it is that of the database instance.
duckdb_v2_context_handle ClientContextOf(duckdb_v2_vfs_info_handle info, duckdb_v2_error_info_handle *err) {
	duckdb_v2_context_handle context = nullptr;
	duckdb_v2_vfs_info_try_get_context(info, &context, err);
	return ScopeOf(context) == DUCKDB_V2_CONTEXT_SCOPE_CONNECTION ? context : nullptr;
}

// Whether a call failed with `expected`, destroying the error it reported.
bool FailsWith(DUCKDB_V2_ERROR code, duckdb_v2_error_info_handle &err, DUCKDB_V2_ERROR expected) {
	duckdb_v2_error_info_destroy(&err);
	return code == expected;
}

bool HasSecret(duckdb_v2_context_handle context, std::string_view name) {
	duckdb_v2_secret_handle secret = nullptr;
	duckdb_v2_error_info_handle err = nullptr;
	auto code = duckdb_v2_context_get_secret_by_name(context, name.data(), name.size(), &secret, &err);
	duckdb_v2_error_info_destroy(&err);
	auto found = code == DUCKDB_V2_ERROR_NONE && secret;
	duckdb_v2_secret_destroy(&secret);
	return found;
}

void NoStateInit(duckdb_v2_context_handle, void *, duckdb_v2_context_state_handle, duckdb_v2_error_info_handle *) {
}

// Tries what a context of the database instance offers, latching what worked into the file system.
void ProbeInstanceContext(MemFs &fs, duckdb_v2_vfs_info_handle info) {
	auto &probe = fs.instance_probe;
	bool shutting_down = probe.shutting_down;
	probe.probes++;
	if (shutting_down) {
		probe.shutdown_probes++;
	}
	duckdb_v2_error_info_handle err = nullptr;
	duckdb_v2_context_handle context = nullptr;
	if (duckdb_v2_vfs_info_try_get_context(info, &context, &err) != DUCKDB_V2_ERROR_NONE ||
	    ScopeOf(context) != DUCKDB_V2_CONTEXT_SCOPE_INSTANCE) {
		duckdb_v2_error_info_destroy(&err);
		probe.not_instance++;
		return;
	}
	// What works without a client: logging, the global settings, the factory, the interrupt check and the secrets.
	auto message = std::string_view("mem instance probe");
	bool ok = duckdb_v2_context_log(context, DUCKDB_V2_LOG_LEVEL_INFO, nullptr, 0, message.data(), message.size(),
	                                &err) == DUCKDB_V2_ERROR_NONE;
	ok = ok && duckdb_v2_context_interrupt_check(context, &err) == DUCKDB_V2_ERROR_NONE;
	duckdb_v2_factory_handle factory = nullptr;
	ok = ok && duckdb_v2_context_get_factory(context, &factory, &err) == DUCKDB_V2_ERROR_NONE;
	duckdb_v2_config_handle config = nullptr;
	duckdb_v2_value_handle value = nullptr;
	DUCKDB_V2_SETTING_SCOPE scope = DUCKDB_V2_SETTING_SCOPE_DEFAULT;
	auto setting = std::string_view("default_null_order");
	ok = ok && duckdb_v2_context_get_config(context, &config, &err) == DUCKDB_V2_ERROR_NONE &&
	     duckdb_v2_config_get_option_value(config, setting.data(), setting.size(), &value, &scope, &err) ==
	         DUCKDB_V2_ERROR_NONE &&
	     scope == DUCKDB_V2_SETTING_SCOPE_GLOBAL;
	if (value) {
		char text[64];
		idx_t length = 0;
		if (duckdb_v2_value_to_string(value, text, sizeof(text), &length, nullptr) == DUCKDB_V2_ERROR_NONE) {
			std::lock_guard<std::mutex> guard(probe.lock);
			(shutting_down ? probe.shutdown_setting : probe.setting) = std::string(text, length);
		}
	}
	duckdb_v2_value_destroy(&value);
	if (!ok) {
		probe.failed_calls++;
		if (shutting_down) {
			probe.shutdown_failed_calls++;
		}
		const char *text = nullptr;
		idx_t length = 0;
		if (err && duckdb_v2_error_info_get_text(err, &text, &length) == DUCKDB_V2_ERROR_NONE) {
			std::lock_guard<std::mutex> guard(probe.lock);
			probe.last_error = std::string(text, length);
		}
	}
	duckdb_v2_error_info_destroy(&err);
	if (HasSecret(context, "vfs_temporary")) {
		probe.secrets_found++;
		if (shutting_down) {
			probe.shutdown_secrets_found++;
		}
	}
	if (HasSecret(context, "vfs_connection")) {
		probe.connection_secrets_found++;
	}
	// What needs a client fails.
	auto key = std::string_view("mem_probe");
	int refused = 0;
	refused += FailsWith(
	    duckdb_v2_context_get_or_create_state(context, key.data(), key.size(), NoStateInit, nullptr, nullptr, &err),
	    err, DUCKDB_V2_ERROR_INPUT_INVALID);
	bool found = false;
	refused += FailsWith(duckdb_v2_context_get_state(context, key.data(), key.size(), &found, nullptr, &err), err,
	                     DUCKDB_V2_ERROR_INPUT_INVALID);
	refused += FailsWith(duckdb_v2_context_remove_state(context, key.data(), key.size(), &err), err,
	                     DUCKDB_V2_ERROR_INPUT_INVALID);
	duckdb_v2_connection_handle conn = nullptr;
	refused +=
	    FailsWith(duckdb_v2_connection_create_in_transaction(context, &conn, &err), err, DUCKDB_V2_ERROR_INPUT_INVALID);
	duckdb_v2_secret_handle secret = nullptr;
	duckdb_v2_secret_create(factory, &secret, nullptr);
	auto type = std::string_view("http");
	duckdb_v2_secret_set_property(secret, DUCKDB_V2_SECRET_PROPERTY_TYPE, type.data(), type.size(), nullptr);
	refused +=
	    FailsWith(duckdb_v2_context_create_secret(context, secret, DUCKDB_V2_SECRET_ON_CONFLICT_ERROR, nullptr, &err),
	              err, DUCKDB_V2_ERROR_INPUT_INVALID);
	duckdb_v2_secret_destroy(&secret);
	ArrowSchema schema {};
	duckdb_v2_arrow_importer_handle importer = nullptr;
	refused += FailsWith(duckdb_v2_arrow_importer_create(context, &schema, 0, &importer, &err), err,
	                     DUCKDB_V2_ERROR_INPUT_INVALID);
	duckdb_v2_arrow_exporter_handle exporter = nullptr;
	refused += FailsWith(duckdb_v2_arrow_exporter_create(context, nullptr, nullptr, nullptr, 0, 0, &exporter, &err),
	                     err, DUCKDB_V2_ERROR_INPUT_INVALID);
	if (refused == 7) {
		probe.refused_client_calls++;
	}
	if (shutting_down) {
		// No connection can be created while the database shuts down.
		auto search_path = std::string_view("search_path");
		int connection_refusals = FailsWith(
		    duckdb_v2_config_get_option_value(config, search_path.data(), search_path.size(), &value, &scope, &err),
		    err, DUCKDB_V2_ERROR_RESOURCE_CONNECTION);
		duckdb_v2_value_destroy(&value);
		auto order = std::string_view("nulls_first");
		connection_refusals +=
		    FailsWith(duckdb_v2_config_set_option_text(config, setting.data(), setting.size(), order.data(),
		                                               order.size(), DUCKDB_V2_SETTING_SCOPE_GLOBAL, &err),
		              err, DUCKDB_V2_ERROR_RESOURCE_CONNECTION);
		if (connection_refusals == 2) {
			probe.shutdown_connection_refusals++;
		}
	}
}

// ---------------------------------------------------------------------------
// Callbacks
// ---------------------------------------------------------------------------

void MemClaim(duckdb_v2_vfs_info_handle, duckdb_v2_vfs_claim_info_handle, const char *path, idx_t path_length,
              bool *claim, duckdb_v2_error_info_handle *) {
	auto p = std::string(path, path_length);
	*claim = p.rfind(SCHEME, 0) == 0;
}

void MemDestroyHandle(void *data) {
	auto handle = static_cast<MemHandle *>(data);
	handle->fs->file_data_destroyed++;
	delete handle;
}

void MemOpen(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_file_open_info_handle open_info, const char *path_view,
             idx_t path_view_length, const DUCKDB_V2_FILE_FLAG *flags, idx_t flag_count,
             duckdb_v2_file_metadata_view_handle listed, duckdb_v2_file_metadata_handle *out_metadata,
             duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(info, err);
	auto path = std::string(path_view, path_view_length);
	// Look the secret up before taking the lock: outside a query the lookup takes the client's lock, which a query
	// holds while it calls into this file system.
	bool looked_up_secret = false;
	bool found_secret = false;
	if (fs.open_looks_up_secret) {
		if (auto secret_context = ClientContextOf(info, err)) {
			duckdb_v2_secret_handle secret = nullptr;
			auto &name = fs.open_secret_name;
			if (duckdb_v2_context_get_secret_by_name(secret_context, name.data(), name.size(), &secret, err) !=
			    DUCKDB_V2_ERROR_NONE) {
				return;
			}
			found_secret = secret != nullptr;
			duckdb_v2_secret_destroy(&secret);
			looked_up_secret = true;
		}
	}
	// Opens run on several threads at once, and every one latches what it saw.
	std::lock_guard<std::mutex> guard(fs.lock);

	// Walk the complete flag list first: an open carrying a flag this file system does not know is refused.
	fs.last_open_flags.assign(flags, flags + flag_count);
	for (idx_t i = 0; i < flag_count; i++) {
		if (flags[i] > DUCKDB_V2_FILE_FLAG_DISABLE_LOGGING) {
			VfsFail(err, DUCKDB_V2_ERROR_QUERY_NOT_IMPLEMENTED, "mem: unknown file flag");
			return;
		}
	}

	auto has = [&](DUCKDB_V2_FILE_FLAG flag) {
		return std::find(flags, flags + flag_count, flag) != flags + flag_count;
	};
	const bool write = has(DUCKDB_V2_FILE_FLAG_WRITE), append = has(DUCKDB_V2_FILE_FLAG_APPEND);
	const bool create = has(DUCKDB_V2_FILE_FLAG_CREATE), create_new = has(DUCKDB_V2_FILE_FLAG_CREATE_NEW);
	const bool exclusive = has(DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE),
	           parallel = has(DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS);
	const bool shared_lock = has(DUCKDB_V2_FILE_FLAG_SHARED_LOCK),
	           exclusive_lock = has(DUCKDB_V2_FILE_FLAG_EXCLUSIVE_LOCK);

	duckdb_v2_value_handle value = nullptr;
	auto mem_hint_str = std::string_view("mem_hint");
	if (duckdb_v2_file_metadata_view_get_value(listed, mem_hint_str.data(), mem_hint_str.size(), &value, err) !=
	    DUCKDB_V2_ERROR_NONE) {
		return;
	}
	idx_t listed_size = 0;
	bool listed_size_known = false;
	duckdb_v2_file_metadata_view_get_size(listed, &listed_size, &listed_size_known, err);
	auto context = ClientContextOf(info, err);
	if (looked_up_secret) {
		fs.secret_lookups++;
	}
	if (found_secret) {
		fs.secrets_found++;
	}

	// Attach the state first: a failure after this point must still destroy it.
	auto handle = new MemHandle();
	handle->fs = &fs;
	handle->path = path;
	duckdb_v2_opaque data {handle, MemDestroyHandle, nullptr};
	duckdb_v2_vfs_file_open_set_data(open_info, &data, err);
	duckdb_v2_vfs_file_open_set_property(open_info, DUCKDB_V2_FILE_PROPERTY_IS_SEEKABLE, fs.seekable, err);
	duckdb_v2_vfs_file_open_set_property(open_info, DUCKDB_V2_FILE_PROPERTY_IS_ON_DISK, fs.on_disk, err);

	fs.last_open_path = path;
	fs.last_open_for_write = write || append;
	fs.last_open_parallel = parallel;
	fs.last_open_lock = exclusive_lock ? 2 : shared_lock ? 1 : 0;
	fs.last_open_had_context = context != nullptr;
	if (context && (write || append)) {
		fs.written_with_context.insert(path);
	}
	duckdb_v2_context_handle any_context = nullptr;
	duckdb_v2_vfs_info_try_get_context(info, &any_context, err);
	if (ScopeOf(any_context) == DUCKDB_V2_CONTEXT_SCOPE_INSTANCE && (write || append)) {
		fs.written_with_instance_context.insert(path);
	}
	fs.last_open_value = value ? Render(value) : "";
	if (listed_size_known) {
		fs.listed_sizes[path] = listed_size;
	}
	duckdb_v2_value_destroy(&value);

	auto exists = fs.files.count(path) > 0;
	if (exists && exclusive) {
		fs.failed_opens++;
		VfsFail(err, DUCKDB_V2_ERROR_IO_FILE_EXISTS, "mem: file already exists: " + path);
		return;
	}
	if (!exists) {
		if (create || create_new) {
			fs.files[path] = std::string();
		} else {
			fs.failed_opens++;
			VfsFail(err, DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND, "mem: no such file: " + path);
			return;
		}
	} else if (create_new) {
		fs.files[path].clear();
	}
	handle->write_end = append ? fs.files[path].size() : 0;
	if (fs.open_reports_metadata) {
		// What the engine reports about the file when there is no file stat callback: what it was given, completed.
		duckdb_v2_file_metadata_create(out_metadata, err);
		duckdb_v2_file_metadata_copy(*out_metadata, listed, err);
		duckdb_v2_file_metadata_set_size(*out_metadata, fs.files[path].size(), err);
	}
	fs.opens++;
}

// Counts the context a callback run while the database is destroyed is handed.
void CountTeardownContext(MemFs &fs, duckdb_v2_vfs_info_handle info) {
	duckdb_v2_context_handle context = nullptr;
	if (duckdb_v2_vfs_info_try_get_context(info, &context, nullptr) != DUCKDB_V2_ERROR_NONE) {
		fs.teardown_context_errors++;
	} else if (context) {
		fs.teardown_contexts++;
	}
}

void MemClose(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_file_close_info_handle, void *file,
              duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(file);
	if (fs.tearing_down && fs.teardown_counts_closes) {
		fs.teardown_closes++;
		CountTeardownContext(fs, info);
	}
	if (fs.probe_instance_context) {
		ProbeInstanceContext(fs, info);
	}
	fs.closes++;
	if (fs.close_fails) {
		VfsFail(err, DUCKDB_V2_ERROR_IO_GENERAL, "mem: close failed (upload not completed)");
	}
}

void MemAbort(duckdb_v2_vfs_info_handle, duckdb_v2_vfs_file_abort_info_handle, void *file,
              duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(file);
	auto &handle = VfsFile(file);
	fs.aborts++;
	// Abandon what was written: the file never becomes visible.
	std::lock_guard<std::mutex> guard(fs.lock);
	fs.files.erase(handle.path);
}

void MemReadAt(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_file_read_at_info_handle, void *file, void *buffer,
               idx_t buffer_size, idx_t location, idx_t *bytes_read, duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(file);
	auto &handle = VfsFile(file);
	fs.read_at_calls++;
	// A file callback's info reaches the file system's user data, and the context of the database instance only.
	void *user_data = nullptr;
	duckdb_v2_vfs_info_get_user_data(info, &user_data, err);
	duckdb_v2_context_handle context = nullptr;
	duckdb_v2_vfs_info_try_get_context(info, &context, err);
	if (user_data != &fs || ScopeOf(context) != DUCKDB_V2_CONTEXT_SCOPE_INSTANCE) {
		VfsFail(err, DUCKDB_V2_ERROR_IO_GENERAL, "mem: unexpected info in a file callback");
		return;
	}
	std::lock_guard<std::mutex> guard(fs.lock);
	if (location != handle.read_end) {
		fs.read_out_of_order = true;
	}
	auto &data = fs.files[handle.path];
	if (location >= data.size()) {
		*bytes_read = 0;
		return;
	}
	// pread semantics: a short read at the end, never an error.
	auto count = std::min<idx_t>(buffer_size, data.size() - location);
	std::memcpy(buffer, data.data() + location, count);
	handle.read_end = location + count;
	*bytes_read = count;
}

void MemWriteAt(duckdb_v2_vfs_info_handle, duckdb_v2_vfs_file_write_at_info_handle, void *file, const void *buffer,
                idx_t buffer_size, idx_t location, idx_t *bytes_written, duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(file);
	auto &handle = VfsFile(file);
	fs.write_at_calls++;
	std::lock_guard<std::mutex> guard(fs.lock);
	if (location != handle.write_end) {
		fs.write_out_of_order = true;
	}
	handle.write_end = location + buffer_size;
	auto &data = fs.files[handle.path];
	if (location + buffer_size > data.size()) {
		data.resize(location + buffer_size, '\0');
	}
	std::memcpy(&data[location], buffer, buffer_size);
	*bytes_written = buffer_size;
}

void MemStat(duckdb_v2_vfs_info_handle, duckdb_v2_vfs_file_stat_info_handle, void *file,
             duckdb_v2_file_metadata_handle *metadata, duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(file);
	auto &handle = VfsFile(file);
	std::lock_guard<std::mutex> guard(fs.lock);
	duckdb_v2_file_metadata_create(metadata, err);
	duckdb_v2_file_metadata_set_size(*metadata, fs.files[handle.path].size(), err);
	if (fs.report_pipe) {
		duckdb_v2_file_metadata_set_type(*metadata, DUCKDB_V2_FILE_TYPE_PIPE, err);
	}
}

void MemSync(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_file_sync_info_handle, void *file,
             duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(file);
	if (fs.probe_instance_context) {
		ProbeInstanceContext(fs, info);
	}
	fs.sync_calls++;
}

void MemTruncate(duckdb_v2_vfs_info_handle, duckdb_v2_vfs_file_truncate_info_handle, void *file, idx_t size,
                 duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(file);
	auto &handle = VfsFile(file);
	if (fs.truncate_fails) {
		VfsFail(err, DUCKDB_V2_ERROR_IO_GENERAL, "mem: truncate refused");
		return;
	}
	std::lock_guard<std::mutex> guard(fs.lock);
	fs.files[handle.path].resize(size);
}

void MemStatPath(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_stat_info_handle, const char *path_view,
                 idx_t path_view_length, duckdb_v2_file_metadata_handle *metadata, bool *exists,
                 duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(info, err);
	auto path = std::string(path_view, path_view_length);
	if (fs.on_probe_stat && path == CONTEXT_PROBE_PATH) {
		duckdb_v2_context_handle context = nullptr;
		duckdb_v2_vfs_info_try_get_context(info, &context, err);
		fs.on_probe_stat(context);
		return;
	}
	std::lock_guard<std::mutex> guard(fs.lock);
	auto file = fs.files.find(path);
	if (file != fs.files.end()) {
		duckdb_v2_file_metadata_create(metadata, err);
		if (!fs.stat_omits_type) {
			duckdb_v2_file_metadata_set_type(
			    *metadata, fs.report_pipe ? DUCKDB_V2_FILE_TYPE_PIPE : DUCKDB_V2_FILE_TYPE_REGULAR, err);
		}
		duckdb_v2_file_metadata_set_size(*metadata, file->second.size(), err);
		*exists = !fs.stat_forgets_exists;
		return;
	}
	if (fs.IsDirectory(path)) {
		duckdb_v2_file_metadata_create(metadata, err);
		duckdb_v2_file_metadata_set_type(*metadata, DUCKDB_V2_FILE_TYPE_DIRECTORY, err);
		*exists = true;
	}
}

void MemList(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_list_info_handle, const char *path_view,
             idx_t path_view_length, duckdb_v2_file_listing_handle *list, duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(info, err);
	if (fs.tearing_down) {
		fs.teardown_lists++;
		CountTeardownContext(fs, info);
	}
	auto prefix = std::string(path_view, path_view_length);
	if (prefix.back() != '/') {
		prefix += '/';
	}
	std::lock_guard<std::mutex> guard(fs.lock);
	if (fs.strict_dirs && !fs.IsDirectory(prefix.substr(0, prefix.size() - 1))) {
		VfsFail(err, DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND, "mem: no such directory: " + prefix);
		return;
	}
	if (duckdb_v2_file_listing_create(list, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	// One owned metadata, refilled for every entry: adding an entry copies it.
	duckdb_v2_file_metadata_handle metadata = nullptr;
	if (duckdb_v2_file_metadata_create(&metadata, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	std::set<std::string> seen;
	auto add = [&](const std::string &full, bool is_dir) {
		if (full.compare(0, prefix.size(), prefix) != 0) {
			return;
		}
		auto rest = full.substr(prefix.size());
		auto slash = rest.find('/');
		auto name = slash == std::string::npos ? rest : rest.substr(0, slash);
		if (name.empty() || !seen.insert(name).second) {
			return;
		}
		auto type =
		    (slash != std::string::npos || is_dir) ? DUCKDB_V2_FILE_TYPE_DIRECTORY : DUCKDB_V2_FILE_TYPE_REGULAR;
		auto name_str = std::string_view(name);
		if (type == DUCKDB_V2_FILE_TYPE_REGULAR) {
			// The listing knows the size; hand it along so the open sees it.
			duckdb_v2_file_metadata_set_size(metadata, fs.files[full].size(), err);
			duckdb_v2_file_listing_add_entry(*list, name_str.data(), name_str.size(), type, ViewOf(metadata), err);
		} else {
			duckdb_v2_file_listing_add_entry(*list, name_str.data(), name_str.size(), type, nullptr, err);
		}
	};
	for (auto &entry : fs.files) {
		add(entry.first, false);
	}
	for (auto &dir : fs.dirs) {
		add(dir, true);
	}
	duckdb_v2_file_metadata_destroy(&metadata);
}

// `*` and `?` match within one path component, `**` across components.
bool VfsMatch(const char *pattern, const char *text) {
	while (*pattern) {
		if (*pattern == '*') {
			const bool deep = pattern[1] == '*';
			const char *rest = deep ? pattern + 2 : pattern + 1;
			for (const char *t = text;; t++) {
				if (VfsMatch(rest, t)) {
					return true;
				}
				if (!*t || (!deep && *t == '/')) {
					return false;
				}
			}
		}
		if (!*text || *text == '/' ? *pattern != *text : (*pattern != '?' && *pattern != *text)) {
			return false;
		}
		pattern++;
		text++;
	}
	return !*text;
}

void MemGlob(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_glob_info_handle, const char *pattern_view,
             idx_t pattern_view_length, duckdb_v2_file_listing_handle *list, duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(info, err);
	auto pattern = std::string(pattern_view, pattern_view_length);
	std::lock_guard<std::mutex> guard(fs.lock);
	if (duckdb_v2_file_listing_create(list, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	for (auto &entry : fs.files) {
		if (!VfsMatch(pattern.c_str(), entry.first.c_str())) {
			continue;
		}
		// The glob knows the size; hand it along so the open sees it.
		duckdb_v2_file_metadata_handle metadata = nullptr;
		duckdb_v2_file_metadata_create(&metadata, err);
		duckdb_v2_file_metadata_set_size(metadata, entry.second.size(), err);
		auto entry_first_str = std::string_view(entry.first);
		duckdb_v2_file_listing_add_entry(*list, entry_first_str.data(), entry_first_str.size(),
		                                 DUCKDB_V2_FILE_TYPE_REGULAR, ViewOf(metadata), err);
		duckdb_v2_file_metadata_destroy(&metadata);
	}
}

void MemRemoveFile(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_remove_file_info_handle, const char *path_view,
                   idx_t path_view_length, duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(info, err);
	auto path = std::string(path_view, path_view_length);
	std::lock_guard<std::mutex> guard(fs.lock);
	if (fs.files.erase(path) == 0) {
		VfsFail(err, DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND, "mem: no such file: " + path);
	}
}

void MemCreateDirectory(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_create_directory_info_handle,
                        const char *path_view, idx_t path_view_length, duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(info, err);
	auto path = std::string(path_view, path_view_length);
	std::lock_guard<std::mutex> guard(fs.lock);
	fs.dirs.insert(path);
}

void MemRemoveDirectory(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_remove_directory_info_handle,
                        const char *path_view, idx_t path_view_length, duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(info, err);
	auto path = std::string(path_view, path_view_length);
	auto prefix = path + "/";
	std::lock_guard<std::mutex> guard(fs.lock);
	if (fs.strict_dirs && !fs.IsDirectory(path)) {
		VfsFail(err, DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND, "mem: no such directory: " + path);
		return;
	}
	for (auto it = fs.files.begin(); it != fs.files.end();) {
		if (it->first.compare(0, prefix.size(), prefix) == 0) {
			it = fs.files.erase(it);
		} else {
			++it;
		}
	}
	for (auto it = fs.dirs.begin(); it != fs.dirs.end();) {
		if (*it == path || it->compare(0, prefix.size(), prefix) == 0) {
			it = fs.dirs.erase(it);
		} else {
			++it;
		}
	}
}

void MemMove(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_move_info_handle, const char *source_view,
             idx_t source_view_length, const char *target_view, idx_t target_view_length,
             duckdb_v2_error_info_handle *err) {
	auto &fs = VfsOf(info, err);
	auto source = std::string(source_view, source_view_length);
	auto target = std::string(target_view, target_view_length);
	std::lock_guard<std::mutex> guard(fs.lock);
	auto it = fs.files.find(source);
	if (it == fs.files.end()) {
		VfsFail(err, DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND, "mem: no such file: " + source);
		return;
	}
	fs.files[target] = std::move(it->second);
	fs.files.erase(it);
}

// Runs when the database closes, so a test declares its MemFs before the EnvFixture that owns the database.
void MemDestroyUserData(void *data) {
	static_cast<MemFs *>(data)->user_data_destroyed++;
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

struct MemFsOptions {
	bool write_at = true;
	bool path_callbacks = true; // stat path / list / glob / remove / mkdir / rmdir / move
	bool stat_path = true;      // the stat path callback, when the path callbacks are set
	bool glob = true;           // the glob callback, when the path callbacks are set
	bool file_stat = true;      // the file stat callback
	bool close_callback = true;
	bool abort_callback = false;
	bool route_by_callback = false; // a claim callback instead of a prefix
};

// Builds and registers the in-memory file system with the given callbacks.
void RegisterMemFs(duckdb_v2_connection_handle conn, MemFs &fs, const MemFsOptions &options = MemFsOptions(),
                   const char *name = "mem") {
	duckdb_v2_vfs_handle vfs = nullptr;
	REQUIRE(duckdb_v2_vfs_create_with_connection(conn, &vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto name_str = std::string_view(name);
	REQUIRE(duckdb_v2_vfs_set_name(vfs, name_str.data(), name_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_opaque user_data {&fs, MemDestroyUserData, nullptr};
	REQUIRE(duckdb_v2_vfs_set_user_data(vfs, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	if (options.route_by_callback) {
		REQUIRE(duckdb_v2_vfs_set_claim_callback(vfs, MemClaim, nullptr) == DUCKDB_V2_ERROR_NONE);
	} else {
		auto scheme_str = std::string_view(SCHEME);
		REQUIRE(duckdb_v2_vfs_add_prefix(vfs, scheme_str.data(), scheme_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	}

	REQUIRE(duckdb_v2_vfs_set_file_open_callback(vfs, MemOpen, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_read_at_callback(vfs, MemReadAt, nullptr) == DUCKDB_V2_ERROR_NONE);
	if (options.file_stat) {
		REQUIRE(duckdb_v2_vfs_set_file_stat_callback(vfs, MemStat, nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	REQUIRE(duckdb_v2_vfs_set_file_sync_callback(vfs, MemSync, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_truncate_callback(vfs, MemTruncate, nullptr) == DUCKDB_V2_ERROR_NONE);
	if (options.close_callback) {
		REQUIRE(duckdb_v2_vfs_set_file_close_callback(vfs, MemClose, nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	if (options.abort_callback) {
		REQUIRE(duckdb_v2_vfs_set_file_abort_callback(vfs, MemAbort, nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	if (options.write_at) {
		REQUIRE(duckdb_v2_vfs_set_file_write_at_callback(vfs, MemWriteAt, nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	if (options.path_callbacks) {
		if (options.stat_path) {
			REQUIRE(duckdb_v2_vfs_set_stat_callback(vfs, MemStatPath, nullptr) == DUCKDB_V2_ERROR_NONE);
		}
		REQUIRE(duckdb_v2_vfs_set_list_callback(vfs, MemList, nullptr) == DUCKDB_V2_ERROR_NONE);
		if (options.glob) {
			REQUIRE(duckdb_v2_vfs_set_glob_callback(vfs, MemGlob, nullptr) == DUCKDB_V2_ERROR_NONE);
		}
		REQUIRE(duckdb_v2_vfs_set_remove_file_callback(vfs, MemRemoveFile, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_vfs_set_create_directory_callback(vfs, MemCreateDirectory, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_vfs_set_remove_directory_callback(vfs, MemRemoveDirectory, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_vfs_set_move_callback(vfs, MemMove, nullptr) == DUCKDB_V2_ERROR_NONE);
	}

	REQUIRE(duckdb_v2_vfs_register(vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_destroy(&vfs) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(vfs == nullptr);
}

// ---------------------------------------------------------------------------
// Query helpers
// ---------------------------------------------------------------------------

std::string ErrorTextOf(duckdb_v2_error_info_handle *err) {
	REQUIRE(*err != nullptr);
	const char *text = nullptr;
	idx_t text_length = 0;
	REQUIRE(duckdb_v2_error_info_get_text(*err, &text, &text_length) == DUCKDB_V2_ERROR_NONE);
	std::string out(text, text_length);
	duckdb_v2_error_info_destroy(err);
	return out;
}

// Runs a query and collects the first column as strings, casting in SQL so any type renders.
std::vector<std::string> VfsQueryStrings(duckdb_v2_connection_handle conn, const std::string &sql) {
	auto wrapped = "SELECT CAST(#1 AS VARCHAR) FROM (" + sql + ")";
	duckdb_v2_result_handle result = nullptr;
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = Query(conn, wrapped.c_str(), &result, &err);
	if (rc != DUCKDB_V2_ERROR_NONE) {
		// Catch's INFO does not surface under the suite's reporter; say what went wrong directly.
		fprintf(stderr, "query failed: %s\n", ErrorTextOf(&err).c_str());
	}
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
	std::vector<std::string> out;
	while (auto chunk = StepChunk(result)) {
		idx_t size = 0;
		duckdb_v2_data_chunk_get_size(chunk, &size, nullptr);
		duckdb_v2_vector_handle vec = nullptr;
		duckdb_v2_data_chunk_get_vector(chunk, 0, &vec, nullptr);
		duckdb_v2_vector_view view {};
		duckdb_v2_vector_get_view(vec, &view, nullptr);
		auto data = static_cast<const duckdb_v2_bytes *>(view.data);
		for (idx_t i = 0; i < size; i++) {
			out.push_back(std::string(Convert(data[SelAt(view.sel, i)])));
		}
		duckdb_v2_data_chunk_destroy(&chunk);
	}
	duckdb_v2_result_destroy(&result);
	return out;
}

// Runs a query expected to fail, returning the error text.
std::string VfsQueryError(duckdb_v2_connection_handle conn, const char *sql) {
	duckdb_v2_result_handle result = nullptr;
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = Query(conn, sql, &result, &err);
	if (rc == DUCKDB_V2_ERROR_NONE) {
		// Execution is lazy: the failure may only surface once the result is stepped.
		auto status = DUCKDB_V2_RESULT_STEP_STATUS_WAITING;
		while (rc == DUCKDB_V2_ERROR_NONE && status != DUCKDB_V2_RESULT_STEP_STATUS_FINISHED) {
			duckdb_v2_data_chunk_handle chunk = nullptr;
			rc = duckdb_v2_result_step(result, &chunk, &status, &err);
			if (chunk) {
				duckdb_v2_data_chunk_destroy(&chunk);
			}
			if (rc == DUCKDB_V2_ERROR_NONE && status == DUCKDB_V2_RESULT_STEP_STATUS_WAITING) {
				rc = duckdb_v2_result_wait(result, &err);
			}
		}
		duckdb_v2_result_destroy(&result);
	}
	REQUIRE(rc != DUCKDB_V2_ERROR_NONE);
	return ErrorTextOf(&err);
}

// C file API helpers
duckdb_v2_file_system_handle VfsEngineFs(duckdb_v2_connection_handle conn) {
	duckdb_v2_file_system_handle fs = nullptr;
	REQUIRE(duckdb_v2_connection_get_file_system(conn, &fs, nullptr) == DUCKDB_V2_ERROR_NONE);
	return fs;
}

DUCKDB_V2_ERROR VfsTryOpen(duckdb_v2_file_system_handle fs, const std::string &path,
                           const std::vector<DUCKDB_V2_FILE_FLAG> &flags, duckdb_v2_file_handle *out,
                           duckdb_v2_error_info_handle *err = nullptr, duckdb_v2_value_handle hint = nullptr) {
	duckdb_v2_file_metadata_handle metadata = nullptr;
	if (hint) {
		REQUIRE(duckdb_v2_file_metadata_create(&metadata, nullptr) == DUCKDB_V2_ERROR_NONE);
		auto mem_hint_str = std::string_view("mem_hint");
		REQUIRE(duckdb_v2_file_metadata_set_value(metadata, mem_hint_str.data(), mem_hint_str.size(), hint, nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
	}
	auto path_str = std::string_view(path);
	auto rc = duckdb_v2_file_system_open(fs, path_str.data(), path_str.size(), flags.data(), flags.size(),
	                                     ViewOf(metadata), out, err);
	duckdb_v2_file_metadata_destroy(&metadata);
	return rc;
}

duckdb_v2_file_handle VfsOpen(duckdb_v2_file_system_handle fs, const std::string &path,
                              const std::vector<DUCKDB_V2_FILE_FLAG> &flags) {
	duckdb_v2_file_handle handle = nullptr;
	REQUIRE(VfsTryOpen(fs, path, flags, &handle) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(handle != nullptr);
	return handle;
}

const char *CSV_A = "i,s\n1,one\n2,two\n";
const char *CSV_B = "i,s\n3,three\n";
const char *CSV_C = "i,s\n4,four\n5,five\n6,six\n";

} // namespace

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

TEST_CASE("V2 virtual file system: registration requires a name, routing and the core callbacks", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;

	duckdb_v2_vfs_handle vfs = nullptr;
	REQUIRE(duckdb_v2_vfs_create_with_connection(fx.conn, &vfs, nullptr) == DUCKDB_V2_ERROR_NONE);

	auto expect_failure = [&](const char *needle) {
		duckdb_v2_error_info_handle err = nullptr;
		REQUIRE(duckdb_v2_vfs_register(vfs, &err) != DUCKDB_V2_ERROR_NONE);
		REQUIRE(ErrorTextOf(&err).find(needle) != std::string::npos);
	};

	expect_failure("name");
	auto mem_str = std::string_view("mem");
	REQUIRE(duckdb_v2_vfs_set_name(vfs, mem_str.data(), mem_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	expect_failure("prefix or a claim callback");
	auto empty_str = std::string_view("");
	REQUIRE(duckdb_v2_vfs_add_prefix(vfs, empty_str.data(), empty_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	auto scheme_str = std::string_view(SCHEME);
	REQUIRE(duckdb_v2_vfs_add_prefix(vfs, scheme_str.data(), scheme_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	expect_failure("Open");
	REQUIRE(duckdb_v2_vfs_set_file_open_callback(vfs, MemOpen, nullptr) == DUCKDB_V2_ERROR_NONE);
	expect_failure("Read at");
	REQUIRE(duckdb_v2_vfs_set_file_read_at_callback(vfs, MemReadAt, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_opaque user_data {&mem, nullptr, nullptr};
	REQUIRE(duckdb_v2_vfs_set_user_data(vfs, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_register(vfs, nullptr) == DUCKDB_V2_ERROR_NONE);

	// The name is now taken, and under another name the same handle registers a second file system.
	expect_failure("already been registered");
	auto mem_again_str = std::string_view("mem_again");
	REQUIRE(duckdb_v2_vfs_set_name(vfs, mem_again_str.data(), mem_again_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_register(vfs, nullptr) == DUCKDB_V2_ERROR_NONE);

	REQUIRE(duckdb_v2_vfs_destroy(&vfs) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(vfs == nullptr);
	// Null-safe.
	REQUIRE(duckdb_v2_vfs_destroy(&vfs) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_destroy(nullptr) == DUCKDB_V2_ERROR_NONE);

	// Null arguments are reported, not dereferenced.
	REQUIRE(duckdb_v2_vfs_create_with_connection(nullptr, &vfs, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_vfs_register(nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_vfs_file_open_set_property(nullptr, DUCKDB_V2_FILE_PROPERTY_IS_ON_DISK, true, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
}

TEST_CASE("V2 virtual file system: a claim callback routes paths without a prefix", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://data/a.csv"] = CSV_A;
	MemFsOptions options;
	options.route_by_callback = true;
	RegisterMemFs(fx.conn, mem, options);

	auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://data/a.csv')");
	REQUIRE(rows == std::vector<std::string> {"2"});
	auto other = VfsQueryError(fx.conn, "SELECT * FROM read_csv('other://data/a.csv')");
	REQUIRE(other.find("mem:") == std::string::npos);
}

// ---------------------------------------------------------------------------
// Reading through SQL
// ---------------------------------------------------------------------------

TEST_CASE("V2 virtual file system: read_csv reads a seekable file at offsets", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://data/a.csv"] = CSV_A;
	RegisterMemFs(fx.conn, mem);

	auto rows = VfsQueryStrings(fx.conn, "SELECT s FROM read_csv('mem://data/a.csv') ORDER BY i");
	REQUIRE(rows == std::vector<std::string> {"one", "two"});

	REQUIRE(mem.read_at_calls > 0);
	REQUIRE(mem.opens > 0);
	REQUIRE(mem.opens == mem.closes);
	REQUIRE(mem.opens == mem.file_data_destroyed);
	// Opened from inside a query, so the open saw a context.
	REQUIRE(mem.last_open_had_context);
}

TEST_CASE("V2 virtual file system: a stream-like file is read from front to back", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://data/a.csv"] = CSV_A;
	MemFsOptions options;
	// A file that cannot seek is only ever read from where the previous read ended.
	mem.seekable = false;
	RegisterMemFs(fx.conn, mem, options);

	auto rows = VfsQueryStrings(fx.conn, "SELECT i FROM read_csv('mem://data/a.csv') ORDER BY i");
	REQUIRE(rows == std::vector<std::string> {"1", "2"});
	REQUIRE(mem.read_at_calls > 0);
	REQUIRE(!mem.read_out_of_order);
}

TEST_CASE("V2 virtual file system: patterns are expanded by the glob callback", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://data/a.csv"] = CSV_A;
	mem.files["mem://data/b.csv"] = CSV_B;
	mem.files["mem://data/notes.txt"] = "not a csv";
	mem.files["mem://data/sub/c.csv"] = CSV_C;
	RegisterMemFs(fx.conn, mem);

	auto direct = VfsQueryStrings(fx.conn, "SELECT file FROM glob('mem://data/*.csv')");
	REQUIRE(direct == std::vector<std::string> {"mem://data/a.csv", "mem://data/b.csv"});

	auto nested = VfsQueryStrings(fx.conn, "SELECT file FROM glob('mem://data/*/*.csv')");
	REQUIRE(nested == std::vector<std::string> {"mem://data/sub/c.csv"});

	auto crawl = VfsQueryStrings(fx.conn, "SELECT file FROM glob('mem://data/**.csv')");
	REQUIRE(crawl == std::vector<std::string> {"mem://data/a.csv", "mem://data/b.csv", "mem://data/sub/c.csv"});

	auto nothing = VfsQueryStrings(fx.conn, "SELECT file FROM glob('mem://data/*.parquet')");
	REQUIRE(nothing.empty());

	// The callback sees plain paths too: one that exists is its own expansion, one that does not is none.
	auto plain = VfsQueryStrings(fx.conn, "SELECT file FROM glob('mem://data/sub/c.csv')");
	REQUIRE(plain == std::vector<std::string> {"mem://data/sub/c.csv"});
	auto missing = VfsQueryStrings(fx.conn, "SELECT file FROM glob('mem://data/missing.csv')");
	REQUIRE(missing.empty());

	// The whole thing feeds a multi-file reader.
	auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://data/**.csv')");
	REQUIRE(rows == std::vector<std::string> {"6"});

	// What a listing knew about an entry reaches the open that is handed the entry's metadata.
	auto fs = VfsEngineFs(fx.conn);
	duckdb_v2_file_listing_handle listing = nullptr;
	auto sub_str = std::string_view("mem://data/sub");
	REQUIRE(duckdb_v2_file_system_list(fs, sub_str.data(), sub_str.size(), &listing, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_metadata_view_handle entry = nullptr;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_metadata(ViewOf(listing), 0, &entry, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	const DUCKDB_V2_FILE_FLAG read_flag = DUCKDB_V2_FILE_FLAG_READ;
	duckdb_v2_file_handle handle = nullptr;
	auto c_csv_str = std::string_view("mem://data/sub/c.csv");
	REQUIRE(duckdb_v2_file_system_open(fs, c_csv_str.data(), c_csv_str.size(), &read_flag, 1, entry, &handle,
	                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_destroy(&handle);
	duckdb_v2_file_listing_destroy(&listing);
	REQUIRE(mem.listed_sizes["mem://data/sub/c.csv"] == std::strlen(CSV_C));
}

TEST_CASE("V2 virtual file system: the glob callback decides what a pattern expands to", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://data/a.csv"] = CSV_A;
	mem.files["mem://data/b.csv"] = CSV_B;

	duckdb_v2_vfs_handle vfs = nullptr;
	REQUIRE(duckdb_v2_vfs_create_with_connection(fx.conn, &vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto mem_str = std::string_view("mem");
	REQUIRE(duckdb_v2_vfs_set_name(vfs, mem_str.data(), mem_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_opaque user_data {&mem, nullptr, nullptr};
	REQUIRE(duckdb_v2_vfs_set_user_data(vfs, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto scheme_str = std::string_view(SCHEME);
	REQUIRE(duckdb_v2_vfs_add_prefix(vfs, scheme_str.data(), scheme_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_open_callback(vfs, MemOpen, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_read_at_callback(vfs, MemReadAt, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_stat_callback(vfs, MemStat, nullptr) == DUCKDB_V2_ERROR_NONE);
	// A glob that ignores the pattern and always reports b.csv: proves the callback, not the listing, was used.
	REQUIRE(duckdb_v2_vfs_set_glob_callback(
	            vfs,
	            [](duckdb_v2_vfs_info_handle, duckdb_v2_vfs_glob_info_handle, const char *, idx_t,
	               duckdb_v2_file_listing_handle *list, duckdb_v2_error_info_handle *err) {
		            // The metadata of an entry is optional.
		            auto mem_data_b_csv_str = std::string_view("mem://data/b.csv");
		            duckdb_v2_file_listing_create(list, err);
		            duckdb_v2_file_listing_add_entry(*list, mem_data_b_csv_str.data(), mem_data_b_csv_str.size(),
		                                             DUCKDB_V2_FILE_TYPE_REGULAR, nullptr, err);
	            },
	            nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_register(vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_vfs_destroy(&vfs);

	auto files = VfsQueryStrings(fx.conn, "SELECT file FROM glob('mem://data/*.csv')");
	REQUIRE(files == std::vector<std::string> {"mem://data/b.csv"});
	auto rows = VfsQueryStrings(fx.conn, "SELECT s FROM read_csv('mem://data/a*.csv')");
	REQUIRE(rows == std::vector<std::string> {"three"});
}

TEST_CASE("V2 virtual file system: without a glob callback every path names one file", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://data/a.csv"] = CSV_A;
	mem.files["mem://data/[x]*.csv"] = CSV_A;
	MemFsOptions options;
	options.path_callbacks = false;
	RegisterMemFs(fx.conn, mem, options);

	auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://data/a.csv')");
	REQUIRE(rows == std::vector<std::string> {"2"});

	// Glob characters mean nothing here: the path is opened as written.
	rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://data/[x]*.csv')");
	REQUIRE(rows == std::vector<std::string> {"2"});

	// So a pattern is a file that does not exist.
	auto text = VfsQueryError(fx.conn, "SELECT * FROM read_csv('mem://data/*.csv')");
	REQUIRE(text.find("mem://data/*.csv") != std::string::npos);
	REQUIRE(mem.last_open_path == "mem://data/*.csv");
}

TEST_CASE("V2 virtual file system: without a glob callback a path stat decides what a path names", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://p.csv"] = CSV_A;
	MemFsOptions options;
	options.glob = false;
	RegisterMemFs(fx.conn, mem, options);

	auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://p.csv')");
	REQUIRE(rows == std::vector<std::string> {"2"});
	// A pipe exists and is opened as well.
	mem.report_pipe = true;
	rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://p.csv')");
	REQUIRE(rows == std::vector<std::string> {"2"});
	REQUIRE(mem.last_open_path == "mem://p.csv");
	// A directory or a missing path names no file.
	mem.dirs.insert("mem://dir");
	auto text = VfsQueryError(fx.conn, "SELECT * FROM read_csv('mem://dir')");
	REQUIRE(text.find("mem://dir") != std::string::npos);
	text = VfsQueryError(fx.conn, "SELECT * FROM read_csv('mem://missing.csv')");
	REQUIRE(text.find("mem://missing.csv") != std::string::npos);
	REQUIRE(mem.last_open_path == "mem://p.csv");
}

// ---------------------------------------------------------------------------
// Writing through SQL
// ---------------------------------------------------------------------------

TEST_CASE("V2 virtual file system: COPY TO appends to a file that cannot seek", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	MemFsOptions options;
	// Every write must then start where the previous one ended.
	mem.seekable = false;
	RegisterMemFs(fx.conn, mem, options);

	ExecSQL(fx.conn, "COPY (SELECT range AS i, 'v' || range AS s FROM range(5)) TO 'mem://out/x.csv' (HEADER)");
	REQUIRE(mem.write_at_calls > 0);
	REQUIRE(!mem.write_out_of_order);
	REQUIRE(mem.files.count("mem://out/x.csv") == 1);
	// The engine's writers ask for an exclusive lock, and the open callback is told.
	REQUIRE(mem.last_open_lock == 2);

	auto rows = VfsQueryStrings(fx.conn, "SELECT s FROM read_csv('mem://out/x.csv') ORDER BY i");
	REQUIRE(rows == std::vector<std::string> {"v0", "v1", "v2", "v3", "v4"});

	// Overwriting truncates through the open flags.
	ExecSQL(fx.conn, "COPY (SELECT 42 AS i, 'again' AS s) TO 'mem://out/x.csv' (HEADER)");
	auto again = VfsQueryStrings(fx.conn, "SELECT s FROM read_csv('mem://out/x.csv')");
	REQUIRE(again == std::vector<std::string> {"again"});

	REQUIRE(mem.opens == mem.closes);
	REQUIRE(mem.opens == mem.file_data_destroyed);
}

TEST_CASE("V2 virtual file system: COPY TO is served through write_at", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	RegisterMemFs(fx.conn, mem);

	ExecSQL(fx.conn, "COPY (SELECT range AS i FROM range(3)) TO 'mem://out/y.csv' (HEADER)");
	REQUIRE(mem.write_at_calls > 0);

	auto rows = VfsQueryStrings(fx.conn, "SELECT i FROM read_csv('mem://out/y.csv') ORDER BY i");
	REQUIRE(rows == std::vector<std::string> {"0", "1", "2"});
}

TEST_CASE("V2 virtual file system: partitioned COPY TO uses the directory callbacks", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	MemFsOptions options;
	RegisterMemFs(fx.conn, mem, options);

	ExecSQL(fx.conn, "COPY (SELECT range % 2 AS p, range AS i FROM range(6)) TO 'mem://part' "
	                 "(FORMAT CSV, PARTITION_BY (p))");
	REQUIRE(mem.dirs.count("mem://part/p=0") == 1);
	REQUIRE(mem.dirs.count("mem://part/p=1") == 1);

	auto rows =
	    VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://part/**/*.csv', hive_partitioning = true) "
	                             "WHERE p = 1");
	REQUIRE(rows == std::vector<std::string> {"3"});
}

TEST_CASE("V2 virtual file system: a failed partitioned COPY keeps the directories", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	MemFsOptions options;
	options.abort_callback = true;
	RegisterMemFs(fx.conn, mem, options);
	// An empty directory that was there before the COPY.
	mem.dirs.insert("mem://out/p=1");

	ExecSQL(fx.conn, "SET partitioned_write_flush_threshold = 1");
	ExecSQL(fx.conn, "SET threads = 1");
	auto text =
	    VfsQueryError(fx.conn, "COPY (SELECT range % 2 AS p, CASE WHEN range = 5000 THEN error('boom') ELSE "
	                           "range END AS i FROM range(10000)) TO 'mem://out' (FORMAT CSV, PARTITION_BY (p), "
	                           "OVERWRITE_OR_IGNORE)");
	REQUIRE(text.find("boom") != std::string::npos);
	// The file system cannot say which directories the COPY created, nor remove one only if it is empty, so the
	// engine removes none of them.
	REQUIRE(mem.dirs.count("mem://out/p=1") == 1);
	REQUIRE(mem.dirs.count("mem://out/p=0") == 1);
}

TEST_CASE("V2 virtual file system: a file system without write callbacks is read-only", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://data/a.csv"] = CSV_A;
	MemFsOptions options;
	options.write_at = false;
	RegisterMemFs(fx.conn, mem, options);

	auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://data/a.csv')");
	REQUIRE(rows == std::vector<std::string> {"2"});

	auto text = VfsQueryError(fx.conn, "COPY (SELECT 1) TO 'mem://out/z.csv'");
	REQUIRE(text.find("read-only") != std::string::npos);
	REQUIRE(mem.files.count("mem://out/z.csv") == 0);
}

TEST_CASE("V2 virtual file system: a failed COPY aborts the file instead of closing it", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	MemFsOptions options;
	options.abort_callback = true;
	RegisterMemFs(fx.conn, mem, options);

	auto text = VfsQueryError(fx.conn, "COPY (SELECT CASE WHEN range = 3 THEN error('boom') ELSE range END AS i "
	                                   "FROM range(5)) TO 'mem://out/partial.csv'");
	REQUIRE(text.find("boom") != std::string::npos);
	REQUIRE(mem.aborts == 1);
	// Abort takes the place of close, and the file data is still released.
	REQUIRE(mem.closes == 0);
	REQUIRE(mem.opens == mem.file_data_destroyed);
	REQUIRE(mem.files.count("mem://out/partial.csv") == 0);
}

TEST_CASE("V2 virtual file system: file_abort reaches the abort callback", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	MemFsOptions options;
	options.abort_callback = true;
	RegisterMemFs(fx.conn, mem, options);
	auto fs = VfsEngineFs(fx.conn);

	auto handle = VfsOpen(fs, "mem://aborted.bin", {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	REQUIRE(duckdb_v2_file_abort(handle, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(mem.aborts == 1);
	// Destroying the aborted file neither closes nor aborts it again.
	duckdb_v2_file_destroy(&handle);
	REQUIRE(mem.aborts == 1);
	REQUIRE(mem.closes == 0);
	REQUIRE(mem.opens == mem.file_data_destroyed);
}

TEST_CASE("V2 virtual file system: a file reported as a pipe is still closed and aborted", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	MemFsOptions options;
	options.abort_callback = true;
	mem.report_pipe = true;
	RegisterMemFs(fx.conn, mem, options);
	auto fs = VfsEngineFs(fx.conn);

	// An aborted write is never published.
	auto handle = VfsOpen(fs, "mem://aborted.bin", {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	idx_t written = 0;
	REQUIRE(duckdb_v2_file_write(handle, "partial", 7, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(written == 7);
	REQUIRE(duckdb_v2_file_abort(handle, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(mem.aborts == 1);
	duckdb_v2_file_destroy(&handle);
	REQUIRE(mem.aborts == 1);
	REQUIRE(mem.closes == 0);
	REQUIRE(mem.files.count("mem://aborted.bin") == 0);

	// A closed one is closed once, by the close.
	handle = VfsOpen(fs, "mem://closed.bin", {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	REQUIRE(duckdb_v2_file_write(handle, "complete", 8, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_close(handle, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(mem.closes == 1);
	duckdb_v2_file_destroy(&handle);
	REQUIRE(mem.closes == 1);
	REQUIRE(mem.files["mem://closed.bin"] == "complete");

	// A failed close fails the write.
	mem.close_fails = true;
	handle = VfsOpen(fs, "mem://unclosed.bin", {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	duckdb_v2_error_info_handle err = nullptr;
	REQUIRE(duckdb_v2_file_close(handle, &err) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(ErrorTextOf(&err).find("close failed") != std::string::npos);
	duckdb_v2_file_destroy(&handle);

	auto text = VfsQueryError(fx.conn, "COPY (SELECT i FROM range(10) t(i)) TO 'mem://stream.csv' (FORMAT csv)");
	REQUIRE(text.find("close failed") != std::string::npos);
	// A failed COPY aborts what it wrote.
	text = VfsQueryError(fx.conn, "COPY (SELECT CASE WHEN i = 3 THEN error('boom') ELSE i END FROM range(5) t(i)) "
	                              "TO 'mem://partial.csv'");
	REQUIRE(text.find("boom") != std::string::npos);
	REQUIRE(mem.files.count("mem://partial.csv") == 0);
	REQUIRE(mem.opens == mem.file_data_destroyed);
}

TEST_CASE("V2 virtual file system: a database file is closed, not aborted, on DETACH", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	MemFsOptions options;
	// The abort callback deletes the file, so an abort on DETACH would lose the database.
	options.abort_callback = true;
	RegisterMemFs(fx.conn, mem, options);

	ExecSQL(fx.conn, "ATTACH 'mem://db.duckdb' AS m");
	ExecSQL(fx.conn, "CREATE TABLE m.t AS SELECT 42 AS x");
	ExecSQL(fx.conn, "CHECKPOINT m");
	ExecSQL(fx.conn, "DETACH m");
	REQUIRE(mem.aborts == 0);
	REQUIRE(mem.closes > 0);
	REQUIRE(mem.opens == mem.closes);
	REQUIRE(mem.files.count("mem://db.duckdb") == 1);

	ExecSQL(fx.conn, "ATTACH 'mem://db.duckdb' AS m2");
	auto rows = VfsQueryStrings(fx.conn, "SELECT x FROM m2.t");
	REQUIRE(rows == std::vector<std::string> {"42"});
	ExecSQL(fx.conn, "DETACH m2");
	REQUIRE(mem.aborts == 0);
	REQUIRE(mem.opens == mem.closes);
}

TEST_CASE("V2 virtual file system: a file shared between clients is opened with the context of its opener",
          "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	RegisterMemFs(fx.conn, mem);

	// The database is attached through one connection, which is gone before another one writes to it.
	duckdb_v2_connection_handle first = nullptr;
	REQUIRE(duckdb_v2_connection_create(fx.instance, &first, nullptr) == DUCKDB_V2_ERROR_NONE);
	ExecSQL(first, "ATTACH 'mem://shared.duckdb' AS d");
	ExecSQL(first, "CREATE TABLE d.t AS SELECT range AS i FROM range(1000)");
	duckdb_v2_connection_destroy(&first);

	ExecSQL(fx.conn, "INSERT INTO d.t SELECT range FROM range(10)");
	ExecSQL(fx.conn, "CHECKPOINT d");
	auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM d.t");
	REQUIRE(rows == std::vector<std::string> {"1010"});
	ExecSQL(fx.conn, "DETACH d");

	// The database outlives the client that opened it, but its open saw that client.
	REQUIRE(mem.files.count("mem://shared.duckdb") == 1);
	REQUIRE(mem.written_with_context.count("mem://shared.duckdb") == 1);
	// No client opens the WAL: it is opened at its first write, with the context of the database instance.
	REQUIRE(mem.written_with_instance_context.count("mem://shared.duckdb.wal") == 1);
	REQUIRE(mem.written_with_context.count("mem://shared.duckdb.wal") == 0);
	// A file a query writes is opened with the query's context.
	ExecSQL(fx.conn, "COPY (SELECT 1 AS i) TO 'mem://out/c.csv'");
	REQUIRE(mem.written_with_context.count("mem://out/c.csv") == 1);
}

TEST_CASE("V2 virtual file system: an open through a connection's file system can look up secrets", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://ctx.csv"] = CSV_A;
	mem.open_looks_up_secret = true;
	RegisterMemFs(fx.conn, mem);
	auto fs = VfsEngineFs(fx.conn);

	// Outside a query and a transaction, the lookup runs in a transaction of its own.
	duckdb_v2_file_handle handle = nullptr;
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = VfsTryOpen(fs, "mem://ctx.csv", {DUCKDB_V2_FILE_FLAG_READ}, &handle, &err);
	if (rc != DUCKDB_V2_ERROR_NONE) {
		fprintf(stderr, "open failed: %s\n", ErrorTextOf(&err).c_str());
	}
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
	REQUIRE(mem.last_open_had_context);
	REQUIRE(mem.secret_lookups == 1);
	duckdb_v2_file_destroy(&handle);
	// That transaction is over, so the connection can begin one of its own.
	ExecSQL(fx.conn, "BEGIN TRANSACTION");
	handle = VfsOpen(fs, "mem://ctx.csv", {DUCKDB_V2_FILE_FLAG_READ});
	REQUIRE(mem.secret_lookups == 2);
	duckdb_v2_file_destroy(&handle);
	auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://ctx.csv')");
	REQUIRE(rows == std::vector<std::string> {"2"});
	ExecSQL(fx.conn, "COMMIT");
	REQUIRE(mem.secret_lookups > 2);

	auto lookups = mem.secret_lookups;
	rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://ctx.csv')");
	REQUIRE(rows == std::vector<std::string> {"2"});
	REQUIRE(mem.secret_lookups > lookups);
}

TEST_CASE("V2 virtual file system: the open of an attached database sees the secrets of its connection",
          "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.open_looks_up_secret = true;
	mem.open_secret_name = "vfs_connection";
	RegisterMemFs(fx.conn, mem);
	// Only the connection creating it sees a secret in the connection storage.
	ExecSQL(fx.conn, "CREATE SECRET vfs_connection IN connection (TYPE http, SCOPE 'mem://')");
	ExecSQL(fx.conn, "ATTACH 'mem://secret.duckdb' AS d");
	ExecSQL(fx.conn, "CREATE TABLE d.t AS SELECT 42 AS i");
	ExecSQL(fx.conn, "DETACH d");
	// The open of the database file received the context of the connection attaching it.
	REQUIRE(mem.written_with_context.count("mem://secret.duckdb") == 1);
	REQUIRE(mem.secret_lookups >= 1);
	REQUIRE(mem.secrets_found >= 1);
}

TEST_CASE("V2 virtual file system: a file callback receives the context of the database instance", "[capi_v2][vfs]") {
	MemFs mem;
	auto fx = std::unique_ptr<EnvFixture>(new EnvFixture());
	auto conn = fx->conn;
	mem.probe_instance_context = true;
	RegisterMemFs(conn, mem);
	ExecSQL(conn, "SET GLOBAL default_null_order = 'nulls_first'");
	ExecSQL(conn, "SET SESSION default_null_order = 'nulls_last'");
	ExecSQL(conn, "SET enable_logging = true");
	ExecSQL(conn, "CREATE TEMPORARY SECRET vfs_temporary (TYPE http, SCOPE 'mem://')");
	ExecSQL(conn, "CREATE SECRET vfs_connection IN connection (TYPE http, SCOPE 'mem://')");
	// The database file is synced on a checkpoint and closed on DETACH, with no client performing either.
	ExecSQL(conn, "ATTACH 'mem://instance.duckdb' AS d");
	ExecSQL(conn, "CREATE TABLE d.t AS SELECT 42 AS i");
	ExecSQL(conn, "CHECKPOINT d");
	ExecSQL(conn, "DETACH d");

	auto &probe = mem.instance_probe;
	INFO(probe.last_error);
	REQUIRE(probe.probes >= 2);
	REQUIRE(probe.not_instance == 0);
	REQUIRE(probe.failed_calls == 0);
	REQUIRE(probe.refused_client_calls == probe.probes);
	// It sees the committed secrets of the instance, not those of a connection.
	REQUIRE(probe.secrets_found == probe.probes);
	REQUIRE(probe.connection_secrets_found == 0);
	// It reads the global value of a setting, not the session's.
	duckdb_v2_value_handle global_value = nullptr;
	DUCKDB_V2_SETTING_SCOPE scope = DUCKDB_V2_SETTING_SCOPE_DEFAULT;
	auto setting = std::string_view("default_null_order");
	REQUIRE(duckdb_v2_config_get_option_value(fx->instance_config, setting.data(), setting.size(), &global_value,
	                                          &scope, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto global_setting = Render(global_value);
	duckdb_v2_value_destroy(&global_value);
	REQUIRE(probe.setting == global_setting);
	auto session = VfsQueryStrings(conn, "SELECT current_setting('default_null_order')");
	REQUIRE(session.size() == 1);
	REQUIRE(probe.setting != session[0]);
	// What it logged is attributed to no connection.
	auto logged = VfsQueryStrings(conn, "SELECT count(*) > 0 FROM duckdb_logs WHERE message = 'mem instance probe' "
	                                    "AND scope = 'DATABASE'");
	REQUIRE(logged == std::vector<std::string> {"true"});
	ExecSQL(conn, "SET enable_logging = false");

	// A database still attached as the instance shuts down is synced and closed by its closing checkpoint.
	ExecSQL(conn, "ATTACH 'mem://shutdown.duckdb' AS s");
	ExecSQL(conn, "CREATE TABLE s.t AS SELECT range AS i FROM range(1000)");
	probe.shutting_down = true;
	fx.reset();
	INFO(probe.last_error);
	REQUIRE(probe.shutdown_probes >= 1);
	REQUIRE(probe.shutdown_failed_calls == 0);
	REQUIRE(probe.shutdown_secrets_found == probe.shutdown_probes);
	REQUIRE(probe.shutdown_setting == global_setting);
	REQUIRE(probe.shutdown_connection_refusals == probe.shutdown_probes);
	REQUIRE(probe.not_instance == 0);
	REQUIRE(probe.refused_client_calls == probe.probes);
}

namespace {

// The first scope of a secret, or "missing" for none.
std::string FirstScopeOf(duckdb_v2_secret_handle secret) {
	if (!secret) {
		return "missing";
	}
	const char *scope = nullptr;
	idx_t scope_length = 0;
	if (duckdb_v2_secret_get_scope(secret, 0, &scope, &scope_length, nullptr) != DUCKDB_V2_ERROR_NONE) {
		return "no scope";
	}
	return std::string(scope, scope_length);
}

// The first scope of the secret the context finds by name.
std::string ScopeByName(duckdb_v2_context_handle context, std::string_view name) {
	duckdb_v2_secret_handle secret = nullptr;
	if (duckdb_v2_context_get_secret_by_name(context, name.data(), name.size(), &secret, nullptr) !=
	    DUCKDB_V2_ERROR_NONE) {
		return "error";
	}
	auto result = FirstScopeOf(secret);
	duckdb_v2_secret_destroy(&secret);
	return result;
}

// The first scope of the http secret the context finds for a path.
std::string ScopeByPath(duckdb_v2_context_handle context, std::string_view path) {
	duckdb_v2_secret_handle secret = nullptr;
	auto type = std::string_view("http");
	if (duckdb_v2_context_lookup_secret(context, path.data(), path.size(), type.data(), type.size(), &secret, nullptr,
	                                    nullptr) != DUCKDB_V2_ERROR_NONE) {
		return "error";
	}
	auto result = FirstScopeOf(secret);
	duckdb_v2_secret_destroy(&secret);
	return result;
}

// Stats CONTEXT_PROBE_PATH through the file system of the instance, which no client performs.
bool StatProbePath(duckdb_v2_file_system_handle file_system) {
	duckdb_v2_file_metadata_handle metadata = nullptr;
	bool exists = false;
	auto path = std::string_view(CONTEXT_PROBE_PATH);
	auto code = duckdb_v2_file_system_stat(file_system, path.data(), path.size(), &metadata, &exists, nullptr);
	duckdb_v2_file_metadata_destroy(&metadata);
	return code == DUCKDB_V2_ERROR_NONE;
}

duckdb_v2_file_system_handle InstanceFileSystem(EnvFixture &fx) {
	duckdb_v2_file_system_handle file_system = nullptr;
	duckdb_v2_instance_get_file_system(fx.instance, &file_system, nullptr);
	return file_system;
}

// Runs `probe` in a stat callback, through the context of the database instance that callback receives.
std::string InInstanceContext(EnvFixture &fx, MemFs &mem,
                              const std::function<std::string(duckdb_v2_context_handle)> &probe) {
	std::string result = "not called";
	mem.on_probe_stat = [&](duckdb_v2_context_handle context) {
		result = ScopeOf(context) == DUCKDB_V2_CONTEXT_SCOPE_INSTANCE ? probe(context) : "not of the instance";
	};
	auto file_system = InstanceFileSystem(fx);
	if (!file_system || !StatProbePath(file_system)) {
		result = "stat failed";
	}
	mem.on_probe_stat = nullptr;
	return result;
}

std::string InstanceScopeByName(EnvFixture &fx, MemFs &mem, std::string_view name) {
	return InInstanceContext(fx, mem, [&](duckdb_v2_context_handle context) { return ScopeByName(context, name); });
}

std::string InstanceScopeByPath(EnvFixture &fx, MemFs &mem, std::string_view path) {
	return InInstanceContext(fx, mem, [&](duckdb_v2_context_handle context) { return ScopeByPath(context, path); });
}

} // namespace

TEST_CASE("V2 virtual file system: the context of the database instance sees the latest committed secrets",
          "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	RegisterMemFs(fx.conn, mem);
	ExecSQL(fx.conn, "CREATE TEMPORARY SECRET s4 (TYPE http, SCOPE 'mem://p4a')");
	// Another connection holds a transaction open, which keeps the versions it sees.
	duckdb_v2_connection_handle reader = nullptr;
	REQUIRE(duckdb_v2_connection_create(fx.instance, &reader, nullptr) == DUCKDB_V2_ERROR_NONE);
	ExecSQL(reader, "BEGIN TRANSACTION");
	REQUIRE(VfsQueryStrings(reader, "SELECT count(*) > 0 FROM duckdb_secrets()") == std::vector<std::string> {"true"});
	REQUIRE(InstanceScopeByName(fx, mem, "s4") == "mem://p4a");

	ExecSQL(fx.conn, "CREATE OR REPLACE TEMPORARY SECRET s4 (TYPE http, SCOPE 'mem://p4b')");
	REQUIRE(InstanceScopeByName(fx, mem, "s4") == "mem://p4b");
	REQUIRE(InstanceScopeByPath(fx, mem, "mem://p4b/f") == "mem://p4b");
	REQUIRE(InstanceScopeByPath(fx, mem, "mem://p4a/f") == "missing");
	ExecSQL(fx.conn, "CREATE TEMPORARY SECRET s4new (TYPE http, SCOPE 'mem://p4c')");
	REQUIRE(InstanceScopeByName(fx, mem, "s4new") == "mem://p4c");
	REQUIRE(InstanceScopeByPath(fx, mem, "mem://p4c/f") == "mem://p4c");
	ExecSQL(fx.conn, "DROP TEMPORARY SECRET s4");
	REQUIRE(InstanceScopeByName(fx, mem, "s4") == "missing");
	REQUIRE(InstanceScopeByPath(fx, mem, "mem://p4b/f") == "missing");
	// The open transaction still sees the secret as it was when it began.
	REQUIRE(VfsQueryStrings(reader, "SELECT scope[1] FROM duckdb_secrets() WHERE name = 's4'") ==
	        std::vector<std::string> {"mem://p4a"});

	// A secret created in a transaction is seen once it commits.
	ExecSQL(fx.conn, "BEGIN TRANSACTION");
	ExecSQL(fx.conn, "CREATE TEMPORARY SECRET s4tx (TYPE http, SCOPE 'mem://p4d')");
	REQUIRE(InstanceScopeByName(fx, mem, "s4tx") == "missing");
	REQUIRE(InstanceScopeByPath(fx, mem, "mem://p4d/f") == "missing");
	ExecSQL(fx.conn, "COMMIT");
	REQUIRE(InstanceScopeByName(fx, mem, "s4tx") == "mem://p4d");
	REQUIRE(InstanceScopeByPath(fx, mem, "mem://p4d/f") == "mem://p4d");

	ExecSQL(reader, "COMMIT");
	duckdb_v2_connection_destroy(&reader);
}

TEST_CASE("V2 virtual file system: secret lookups through the context of the database instance race commits",
          "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	RegisterMemFs(fx.conn, mem);
	auto file_system = InstanceFileSystem(fx);
	REQUIRE(file_system);
	auto token = std::string(10000, 't');
	auto create = "CREATE OR REPLACE TEMPORARY SECRET s5 (TYPE http, SCOPE 'mem://p5', BEARER_TOKEN '" + token + "')";

	// A found secret is a complete copy: its token is intact.
	std::atomic<bool> stop {false};
	std::atomic<int> lookups {0};
	std::atomic<int> broken {0};
	// The reader thread must not use Catch macros, which are not thread-safe.
	auto value_text = [](duckdb_v2_value_handle value, std::string &out) {
		idx_t len = 0;
		if (duckdb_v2_value_to_string(value, nullptr, 0, &len, nullptr) != DUCKDB_V2_ERROR_NONE) {
			return false;
		}
		std::string buf(len + 1, '\0');
		if (duckdb_v2_value_to_string(value, &buf[0], buf.size(), &len, nullptr) != DUCKDB_V2_ERROR_NONE) {
			return false;
		}
		out.assign(buf.data(), len);
		return true;
	};
	auto check = [&](DUCKDB_V2_ERROR code, duckdb_v2_secret_handle &secret) {
		if (code != DUCKDB_V2_ERROR_NONE) {
			broken++;
		} else if (secret) {
			duckdb_v2_value_handle value = nullptr;
			std::string text;
			auto key = std::string_view("bearer_token");
			if (duckdb_v2_secret_get_value(secret, key.data(), key.size(), &value, nullptr) != DUCKDB_V2_ERROR_NONE ||
			    !value || !value_text(value, text) || text != token) {
				broken++;
			}
			duckdb_v2_value_destroy(&value);
		}
		duckdb_v2_secret_destroy(&secret);
	};
	// Each stat of the reader looks the secret up through the context its callback receives.
	mem.on_probe_stat = [&](duckdb_v2_context_handle context) {
		if (ScopeOf(context) != DUCKDB_V2_CONTEXT_SCOPE_INSTANCE) {
			broken++;
			return;
		}
		auto name = std::string_view("s5");
		auto path = std::string_view("mem://p5/f");
		auto type = std::string_view("http");
		duckdb_v2_secret_handle secret = nullptr;
		check(duckdb_v2_context_get_secret_by_name(context, name.data(), name.size(), &secret, nullptr), secret);
		check(duckdb_v2_context_lookup_secret(context, path.data(), path.size(), type.data(), type.size(), &secret,
		                                      nullptr, nullptr),
		      secret);
		lookups++;
	};
	std::thread reader([&]() {
		while (!stop) {
			if (!StatProbePath(file_system)) {
				broken++;
			}
		}
	});
	for (int i = 0; i < 4000; i++) {
		if (i % 4 == 3) {
			ExecSQL(fx.conn, "DROP TEMPORARY SECRET IF EXISTS s5");
		}
		ExecSQL(fx.conn, create);
	}
	// Let the reader look up the final secret too.
	auto seen = lookups.load();
	while (lookups < seen + 2 && broken == 0) {
		std::this_thread::yield();
	}
	stop = true;
	reader.join();
	mem.on_probe_stat = nullptr;
	REQUIRE(broken == 0);
	REQUIRE(InstanceScopeByName(fx, mem, "s5") == "mem://p5");
}

TEST_CASE("V2 virtual file system: a lookup through the context of the database instance finds a replaced secret",
          "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	RegisterMemFs(fx.conn, mem);
	auto file_system = InstanceFileSystem(fx);
	REQUIRE(file_system);
	ExecSQL(fx.conn, "CREATE TEMPORARY SECRET s6 (TYPE http, SCOPE 'mem://p6', BEARER_TOKEN 'tok')");

	// The secret always exists: each replacement drops and creates it in one commit.
	std::atomic<bool> stop {false};
	std::atomic<int> lookups {0};
	std::atomic<int> misses {0};
	std::atomic<int> errors {0};
	// The reader threads must not use Catch macros, which are not thread-safe.
	auto count = [&](DUCKDB_V2_ERROR code, duckdb_v2_secret_handle &secret) {
		if (code != DUCKDB_V2_ERROR_NONE) {
			errors++;
		} else if (!secret) {
			misses++;
		}
		duckdb_v2_secret_destroy(&secret);
	};
	// Each stat of a reader looks the secret up through the context its callback receives.
	mem.on_probe_stat = [&](duckdb_v2_context_handle context) {
		if (ScopeOf(context) != DUCKDB_V2_CONTEXT_SCOPE_INSTANCE) {
			errors++;
			return;
		}
		auto name = std::string_view("s6");
		auto path = std::string_view("mem://p6/f");
		auto type = std::string_view("http");
		duckdb_v2_secret_handle secret = nullptr;
		count(duckdb_v2_context_get_secret_by_name(context, name.data(), name.size(), &secret, nullptr), secret);
		count(duckdb_v2_context_lookup_secret(context, path.data(), path.size(), type.data(), type.size(), &secret,
		                                      nullptr, nullptr),
		      secret);
		lookups++;
	};
	auto read = [&]() {
		while (!stop) {
			if (!StatProbePath(file_system)) {
				errors++;
			}
		}
	};
	std::thread first(read);
	std::thread second(read);
	for (int i = 0; i < 2000; i++) {
		ExecSQL(fx.conn, "CREATE OR REPLACE TEMPORARY SECRET s6 (TYPE http, SCOPE 'mem://p6', BEARER_TOKEN 'tok" +
		                     std::to_string(i) + "')");
	}
	stop = true;
	first.join();
	second.join();
	mem.on_probe_stat = nullptr;
	REQUIRE(lookups > 0);
	REQUIRE(errors == 0);
	REQUIRE(misses == 0);
}

TEST_CASE("V2 virtual file system: the final cleanup of a temporary directory receives no context", "[capi_v2][vfs]") {
	MemFs mem;
	auto fx = std::unique_ptr<EnvFixture>(new EnvFixture());
	auto conn = fx->conn;
	RegisterMemFs(conn, mem);
	ExecSQL(conn, "SET threads = 1");
	ExecSQL(conn, "SET memory_limit = '16MB'");
	ExecSQL(conn, "SET temp_directory = 'mem://teardown_tmp'");
	ExecSQL(conn, "CREATE TEMPORARY SECRET teardown_secret (TYPE http, SCOPE 'mem://teardown')");
	ExecSQL(conn, "CREATE TABLE spill AS SELECT range::BIGINT AS id FROM range(4000000)");
	bool spilled = false;
	{
		std::lock_guard<std::mutex> guard(mem.lock);
		for (auto &entry : mem.files) {
			spilled = spilled || entry.first.rfind("mem://teardown_tmp/", 0) == 0;
		}
	}
	REQUIRE(spilled);

	// The database lists its temporary directory once its catalog, logger and caches are freed.
	mem.tearing_down = true;
	fx.reset();
	REQUIRE(mem.teardown_lists >= 1);
	REQUIRE(mem.teardown_context_errors == 0);
	REQUIRE(mem.teardown_contexts == 0);
}

namespace {

// A file kept open by the user data of a scalar function, so it is closed as the system catalog is freed.
void DestroyHeldFile(void *data) {
	auto file = static_cast<duckdb_v2_file_handle *>(data);
	duckdb_v2_file_destroy(file);
	delete file;
}

void HoldsFileExec(duckdb_v2_scalar_function_exec_info_handle, duckdb_v2_context_handle,
                   duckdb_v2_error_info_handle *) {
}

} // namespace

TEST_CASE("V2 virtual file system: a file closed as the system catalog is freed receives no context",
          "[capi_v2][vfs]") {
	MemFs mem;
	mem.files["mem://held.bin"] = "held";
	mem.teardown_counts_closes = true;
	auto fx = std::unique_ptr<EnvFixture>(new EnvFixture());
	RegisterMemFs(fx->conn, mem);
	duckdb_v2_file_system_handle fs = nullptr;
	REQUIRE(duckdb_v2_instance_get_file_system(fx->instance, &fs, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto held = new duckdb_v2_file_handle(VfsOpen(fs, "mem://held.bin", {DUCKDB_V2_FILE_FLAG_READ}));

	duckdb_v2_scalar_function_handle function = nullptr;
	REQUIRE(duckdb_v2_scalar_function_create(fx->factory, &function, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto name = std::string_view("holds_file");
	REQUIRE(duckdb_v2_scalar_function_set_name(function, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_function_signature_handle sig = nullptr;
	REQUIRE(duckdb_v2_scalar_function_get_signature(function, &sig, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto integer = MakeType(fx->factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
	REQUIRE(duckdb_v2_function_signature_set_return_type(sig, integer, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_logical_type_destroy(&integer);
	REQUIRE(duckdb_v2_scalar_function_set_exec_callback(function, HoldsFileExec, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_opaque user_data {held, DestroyHeldFile, nullptr};
	REQUIRE(duckdb_v2_scalar_function_set_user_data(function, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_connection_register_scalar_function(fx->conn, function, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_scalar_function_destroy(&function);
	REQUIRE(mem.closes == 0);

	// The system catalog is freed after the database's services are released.
	mem.tearing_down = true;
	fx.reset();
	REQUIRE(mem.teardown_closes == 1);
	REQUIRE(mem.teardown_context_errors == 0);
	REQUIRE(mem.teardown_contexts == 0);
}

TEST_CASE("V2 virtual file system: the profiler's output open can look up secrets", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.open_looks_up_secret = true;
	RegisterMemFs(fx.conn, mem);
	ExecSQL(fx.conn, "SET enable_profiling = 'json'");
	ExecSQL(fx.conn, "SET profiling_output = 'mem://profile.json'");
	// The output is opened after the commit, while the engine holds the client's lock.
	ExecSQL(fx.conn, "SELECT 42");
	REQUIRE(mem.secret_lookups == 1);
	REQUIRE(mem.last_open_had_context);
	REQUIRE(!mem.files["mem://profile.json"].empty());
	ExecSQL(fx.conn, "SET enable_profiling = 'no_output'");
}

namespace {

struct CommitOpener {
	std::atomic<int> opens {0};
	//! What the last open returned.
	std::atomic<DUCKDB_V2_ERROR> last_code {DUCKDB_V2_ERROR_NONE};
};

void OpenOnCommit(duckdb_v2_context_handle context, void *user_data) {
	auto &opener = *static_cast<CommitOpener *>(user_data);
	duckdb_v2_file_system_handle fs = nullptr;
	duckdb_v2_file_handle file = nullptr;
	duckdb_v2_error_info_handle err = nullptr;
	auto code = duckdb_v2_context_get_file_system(context, &fs, &err);
	if (code == DUCKDB_V2_ERROR_NONE) {
		code = VfsTryOpen(fs, "mem://commit.csv", {DUCKDB_V2_FILE_FLAG_READ}, &file, &err);
	}
	duckdb_v2_error_info_destroy(&err);
	duckdb_v2_file_destroy(&file);
	opener.last_code = code;
	opener.opens++;
}

void InitCommitOpener(duckdb_v2_context_handle, void *init_user_data, duckdb_v2_context_state_handle state,
                      duckdb_v2_error_info_handle *err) {
	duckdb_v2_opaque data = {init_user_data, nullptr, nullptr};
	duckdb_v2_context_state_set_user_data(state, &data, err);
	duckdb_v2_context_state_set_transaction_commit_callback(state, OpenOnCommit, err);
}

} // namespace

TEST_CASE("V2 virtual file system: an open as a transaction commits does not hang", "[capi_v2][vfs]") {
	MemFs mem;
	// Outlives the connection, whose state points to it.
	CommitOpener opener;
	EnvFixture fx;
	mem.files["mem://commit.csv"] = CSV_A;
	RegisterMemFs(fx.conn, mem);
	auto key = std::string_view("opens_on_commit");
	REQUIRE(duckdb_v2_connection_get_or_create_state(fx.conn, key.data(), key.size(), InitCommitOpener, &opener,
	                                                 nullptr, nullptr) == DUCKDB_V2_ERROR_NONE);

	// The commit callbacks run with the client's lock held, after the autocommit query ended.
	ExecSQL(fx.conn, "SELECT 42");
	REQUIRE(opener.opens == 1);
	REQUIRE(opener.last_code == DUCKDB_V2_ERROR_NONE);
	// And while the query of an explicit COMMIT is active.
	ExecSQL(fx.conn, "BEGIN TRANSACTION");
	ExecSQL(fx.conn, "SELECT 42");
	ExecSQL(fx.conn, "COMMIT");
	REQUIRE(opener.opens == 2);
	REQUIRE(opener.last_code == DUCKDB_V2_ERROR_NONE);

	// No transaction can begin while one ends, so a secret lookup fails, and the open with it.
	mem.open_looks_up_secret = true;
	ExecSQL(fx.conn, "SELECT 42");
	REQUIRE(opener.opens == 3);
	REQUIRE(opener.last_code == DUCKDB_V2_ERROR_DATABASE_TRANSACTION);
	REQUIRE(mem.secret_lookups == 0);
	ExecSQL(fx.conn, "BEGIN TRANSACTION");
	ExecSQL(fx.conn, "COMMIT");
	REQUIRE(opener.opens == 4);
	REQUIRE(opener.last_code == DUCKDB_V2_ERROR_DATABASE_TRANSACTION);
	// The connection is still usable.
	auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://commit.csv')");
	REQUIRE(rows == std::vector<std::string> {"2"});
}

TEST_CASE("V2 virtual file system: without a file stat the open reports the file", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://data.csv"] = "1\n2\n3\n";
	MemFsOptions options;
	options.file_stat = false;
	RegisterMemFs(fx.conn, mem, options);
	auto fs = VfsEngineFs(fx.conn);

	auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://data.csv', header = false)");
	REQUIRE(rows == std::vector<std::string> {"3"});

	auto size_of = [](duckdb_v2_file_handle handle, idx_t &size) {
		duckdb_v2_file_metadata_handle metadata = nullptr;
		REQUIRE(duckdb_v2_file_stat(handle, &metadata, nullptr) == DUCKDB_V2_ERROR_NONE);
		bool known = false;
		REQUIRE(duckdb_v2_file_metadata_view_get_size(ViewOf(metadata), &size, &known, nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		duckdb_v2_file_metadata_destroy(&metadata);
		return known;
	};

	auto reader = VfsOpen(fs, "mem://data.csv", {DUCKDB_V2_FILE_FLAG_READ});
	idx_t size = 0;
	REQUIRE(size_of(reader, size));
	REQUIRE(size == 6);
	duckdb_v2_file_destroy(&reader);

	// A write moves the file on from what the open knew.
	auto writer = VfsOpen(fs, "mem://data.csv", {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS});
	REQUIRE(size_of(writer, size));
	idx_t written = 0;
	REQUIRE(duckdb_v2_file_write_at(writer, "4\n", 2, 6, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(!size_of(writer, size));
	duckdb_v2_file_destroy(&writer);
}

TEST_CASE("V2 virtual file system: a missing directory is told from an empty one", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	RegisterMemFs(fx.conn, mem);
	auto fs = VfsEngineFs(fx.conn);

	// A backend without directories cannot tell, and lists nothing.
	duckdb_v2_file_listing_handle listing = nullptr;
	auto mem_nowhere_str = std::string_view("mem://nowhere");
	REQUIRE(duckdb_v2_file_system_list(fs, mem_nowhere_str.data(), mem_nowhere_str.size(), &listing, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	idx_t count = 1;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_count(ViewOf(listing), &count, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(count == 0);
	duckdb_v2_file_listing_destroy(&listing);
	REQUIRE(duckdb_v2_file_system_remove_directory(fs, mem_nowhere_str.data(), mem_nowhere_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);

	// One that can reports it, and the caller sees the same code.
	mem.strict_dirs = true;
	REQUIRE(duckdb_v2_file_system_list(fs, mem_nowhere_str.data(), mem_nowhere_str.size(), &listing, nullptr) ==
	        DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND);
	REQUIRE(listing == nullptr);

	REQUIRE(duckdb_v2_file_system_remove_directory(fs, mem_nowhere_str.data(), mem_nowhere_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND);
	// Removing a file that is not there reports it as a result, and opening one as the same code.
	bool removed = true;
	auto mem_nowhere_txt_str = std::string_view("mem://nowhere.txt");
	REQUIRE(duckdb_v2_file_system_path_remove(fs, mem_nowhere_txt_str.data(), mem_nowhere_txt_str.size(), &removed,
	                                          nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(!removed);
	duckdb_v2_file_handle handle = nullptr;
	REQUIRE(VfsTryOpen(fs, "mem://nowhere.txt", {DUCKDB_V2_FILE_FLAG_READ}, &handle) ==
	        DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND);
}

TEST_CASE("V2 virtual file system: every type of a listing entry comes through the engine", "[capi_v2][vfs]") {
	EnvFixture fx;
	duckdb_v2_vfs_handle vfs = nullptr;
	REQUIRE(duckdb_v2_vfs_create_with_connection(fx.conn, &vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto name = std::string_view("types");
	REQUIRE(duckdb_v2_vfs_set_name(vfs, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	auto scheme = std::string_view("types://");
	REQUIRE(duckdb_v2_vfs_add_prefix(vfs, scheme.data(), scheme.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_open_callback(vfs, MemOpen, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_read_at_callback(vfs, MemReadAt, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_list_callback(
	            vfs,
	            [](duckdb_v2_vfs_info_handle, duckdb_v2_vfs_list_info_handle, const char *, idx_t,
	               duckdb_v2_file_listing_handle *list, duckdb_v2_error_info_handle *err) {
		            duckdb_v2_file_listing_create(list, err);
		            const std::pair<const char *, DUCKDB_V2_FILE_TYPE> entries[] = {
		                {"file", DUCKDB_V2_FILE_TYPE_REGULAR},
		                {"dir", DUCKDB_V2_FILE_TYPE_DIRECTORY},
		                {"pipe", DUCKDB_V2_FILE_TYPE_PIPE},
		                {"device", DUCKDB_V2_FILE_TYPE_OTHER}};
		            for (auto &entry : entries) {
			            duckdb_v2_file_listing_add_entry(*list, entry.first, std::strlen(entry.first), entry.second,
			                                             nullptr, err);
		            }
	            },
	            nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_register(vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_vfs_destroy(&vfs);

	auto fs = VfsEngineFs(fx.conn);
	duckdb_v2_file_listing_handle listing = nullptr;
	auto path = std::string_view("types://x");
	REQUIRE(duckdb_v2_file_system_list(fs, path.data(), path.size(), &listing, nullptr) == DUCKDB_V2_ERROR_NONE);
	std::vector<DUCKDB_V2_FILE_TYPE> types;
	for (idx_t i = 0; i < 4; i++) {
		DUCKDB_V2_FILE_TYPE type = DUCKDB_V2_FILE_TYPE_INVALID;
		REQUIRE(duckdb_v2_file_listing_view_get_entry_type(ViewOf(listing), i, &type, nullptr) == DUCKDB_V2_ERROR_NONE);
		types.push_back(type);
	}
	duckdb_v2_file_listing_destroy(&listing);
	REQUIRE(types == std::vector<DUCKDB_V2_FILE_TYPE> {DUCKDB_V2_FILE_TYPE_REGULAR, DUCKDB_V2_FILE_TYPE_DIRECTORY,
	                                                   DUCKDB_V2_FILE_TYPE_PIPE, DUCKDB_V2_FILE_TYPE_OTHER});
}

TEST_CASE("V2 virtual file system: an open that reports nothing leaves what it was given", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://data/a.csv"] = CSV_A;
	mem.open_reports_metadata = false;
	MemFsOptions options;
	options.file_stat = false;
	RegisterMemFs(fx.conn, mem, options);
	auto fs = VfsEngineFs(fx.conn);
	const DUCKDB_V2_FILE_FLAG read_flag = DUCKDB_V2_FILE_FLAG_READ;
	auto a_csv_str = std::string_view("mem://data/a.csv");

	// Opened with the metadata of its listing entry, the file is known by what the listing knew.
	duckdb_v2_file_listing_handle listing = nullptr;
	auto data_str = std::string_view("mem://data");
	REQUIRE(duckdb_v2_file_system_list(fs, data_str.data(), data_str.size(), &listing, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_metadata_view_handle entry = nullptr;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_metadata(ViewOf(listing), 0, &entry, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_handle handle = nullptr;
	REQUIRE(duckdb_v2_file_system_open(fs, a_csv_str.data(), a_csv_str.size(), &read_flag, 1, entry, &handle,
	                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_listing_destroy(&listing);
	duckdb_v2_file_metadata_handle metadata = nullptr;
	REQUIRE(duckdb_v2_file_stat(handle, &metadata, nullptr) == DUCKDB_V2_ERROR_NONE);
	idx_t size = 0;
	bool known = false;
	REQUIRE(duckdb_v2_file_metadata_view_get_size(ViewOf(metadata), &size, &known, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(known);
	REQUIRE(size == std::strlen(CSV_A));
	duckdb_v2_file_metadata_destroy(&metadata);
	duckdb_v2_file_destroy(&handle);

	// Opened with nothing, nothing is known.
	REQUIRE(duckdb_v2_file_system_open(fs, a_csv_str.data(), a_csv_str.size(), &read_flag, 1, nullptr, &handle,
	                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_stat(handle, &metadata, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_metadata_view_get_size(ViewOf(metadata), &size, &known, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(!known);
	duckdb_v2_file_metadata_destroy(&metadata);
	duckdb_v2_file_destroy(&handle);
}

TEST_CASE("V2 virtual file system: a path stat reports existence explicitly", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://f.txt"] = "data";
	RegisterMemFs(fx.conn, mem);
	auto fs = VfsEngineFs(fx.conn);

	// A path that exists without a type is a regular file.
	mem.stat_omits_type = true;
	duckdb_v2_file_metadata_handle metadata = nullptr;
	bool exists = false;
	auto mem_f_txt_str = std::string_view("mem://f.txt");
	REQUIRE(duckdb_v2_file_system_stat(fs, mem_f_txt_str.data(), mem_f_txt_str.size(), &metadata, &exists, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(exists);
	DUCKDB_V2_FILE_TYPE type = DUCKDB_V2_FILE_TYPE_INVALID;
	REQUIRE(duckdb_v2_file_metadata_view_get_type(ViewOf(metadata), &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(type == DUCKDB_V2_FILE_TYPE_REGULAR);
	duckdb_v2_file_metadata_destroy(&metadata);

	// A path that does not exist produces no metadata.
	auto mem_gone_txt_str = std::string_view("mem://gone.txt");
	REQUIRE(duckdb_v2_file_system_stat(fs, mem_gone_txt_str.data(), mem_gone_txt_str.size(), &metadata, &exists,
	                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(!exists);
	REQUIRE(metadata == nullptr);

	// Describing a path without reporting that it exists is a mistake, not an absent path.
	mem.stat_forgets_exists = true;
	duckdb_v2_error_info_handle err = nullptr;
	REQUIRE(duckdb_v2_file_system_stat(fs, mem_f_txt_str.data(), mem_f_txt_str.size(), &metadata, &exists, &err) !=
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(ErrorTextOf(&err).find("without reporting that it exists") != std::string::npos);

	// Not a type, so it cannot be set.
	duckdb_v2_file_metadata_handle owned = nullptr;
	mem.stat_forgets_exists = false;
	REQUIRE(duckdb_v2_file_system_stat(fs, mem_f_txt_str.data(), mem_f_txt_str.size(), &owned, &exists, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_metadata_set_type(owned, DUCKDB_V2_FILE_TYPE_INVALID, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	duckdb_v2_file_metadata_destroy(&owned);
}

TEST_CASE("V2 virtual file system: without a path stat the engine opens the file to find out", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://f.txt"] = "data";
	MemFsOptions options;
	options.stat_path = false;
	RegisterMemFs(fx.conn, mem, options);
	auto fs = VfsEngineFs(fx.conn);

	duckdb_v2_file_metadata_handle metadata = nullptr;
	bool exists = false;
	auto mem_f_txt_str = std::string_view("mem://f.txt");
	REQUIRE(duckdb_v2_file_system_stat(fs, mem_f_txt_str.data(), mem_f_txt_str.size(), &metadata, &exists, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(exists);
	DUCKDB_V2_FILE_TYPE type = DUCKDB_V2_FILE_TYPE_INVALID;
	REQUIRE(duckdb_v2_file_metadata_view_get_type(ViewOf(metadata), &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(type == DUCKDB_V2_FILE_TYPE_REGULAR);
	duckdb_v2_file_metadata_destroy(&metadata);

	auto mem_gone_txt_str = std::string_view("mem://gone.txt");
	REQUIRE(duckdb_v2_file_system_stat(fs, mem_gone_txt_str.data(), mem_gone_txt_str.size(), &metadata, &exists,
	                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(!exists);
	REQUIRE(metadata == nullptr);
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

TEST_CASE("V2 virtual file system: callback errors surface with their text", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	// Without a metadata path callback a plain path is handed straight to open, whose error is the one reported.
	MemFsOptions options;
	options.path_callbacks = false;
	RegisterMemFs(fx.conn, mem, options);

	auto text = VfsQueryError(fx.conn, "SELECT * FROM read_csv('mem://data/missing.csv')");
	REQUIRE(text.find("mem: no such file: mem://data/missing.csv") != std::string::npos);
	// The open attached its state before failing; the failure released it.
	REQUIRE(mem.failed_opens == 1);
	REQUIRE(mem.file_data_destroyed == mem.opens + mem.failed_opens);

	// Paths the file system does not claim go elsewhere.
	auto other = VfsQueryError(fx.conn, "SELECT * FROM read_csv('other://data/missing.csv')");
	REQUIRE(other.find("mem:") == std::string::npos);
}

// ---------------------------------------------------------------------------
// The C file API against the registered file system
// ---------------------------------------------------------------------------

TEST_CASE("V2 virtual file system: parallel access reads and writes at offsets", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	MemFsOptions options;
	RegisterMemFs(fx.conn, mem, options);
	auto fs = VfsEngineFs(fx.conn);

	{
		auto handle =
		    VfsOpen(fs, "mem://p.bin",
		            {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW, DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS});
		REQUIRE(mem.last_open_parallel);
		REQUIRE(mem.last_open_for_write);
		idx_t written = 0;
		REQUIRE(duckdb_v2_file_write_at(handle, "world", 5, 6, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(written == 5);
		REQUIRE(duckdb_v2_file_write_at(handle, "hello ", 6, 0, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(written == 6);
		REQUIRE(duckdb_v2_file_sync(handle, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_file_destroy(&handle);
	}
	REQUIRE(mem.files["mem://p.bin"] == "hello world");
	REQUIRE(mem.write_at_calls == 2);
	// The one sync is the explicit one: closing a written file does not sync it.
	REQUIRE(mem.sync_calls == 1);

	{
		auto handle = VfsOpen(fs, "mem://p.bin", {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS});
		char buffer[5];
		idx_t bytes_read = 0;
		REQUIRE(duckdb_v2_file_read_at(handle, buffer, 5, 6, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(bytes_read == 5);
		REQUIRE(std::string(buffer, 5) == "world");
		// A read crossing the end comes up short.
		REQUIRE(duckdb_v2_file_read_at(handle, buffer, 5, 9, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(bytes_read == 2);
		REQUIRE(std::string(buffer, 2) == "ld");
		duckdb_v2_file_destroy(&handle);
	}

	// Several threads write disjoint ranges of one file at once, then read them back at once.
	static constexpr idx_t THREADS = 4;
	static constexpr idx_t CHUNKS = 32;
	static constexpr idx_t CHUNK = 64;
	auto chunk_of = [&](idx_t thread, idx_t chunk) {
		return std::string(CHUNK, static_cast<char>('a' + (thread * CHUNKS + chunk) % 26));
	};
	auto run = [&](const std::function<bool(idx_t, idx_t)> &work) {
		std::atomic<int> failures {0};
		std::vector<std::thread> threads;
		for (idx_t t = 0; t < THREADS; t++) {
			threads.emplace_back([&, t]() {
				for (idx_t c = 0; c < CHUNKS; c++) {
					if (!work(t, c)) {
						failures++;
					}
				}
			});
		}
		for (auto &thread : threads) {
			thread.join();
		}
		return failures.load();
	};
	auto shared = VfsOpen(fs, "mem://q.bin",
	                      {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW,
	                       DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS});
	REQUIRE(run([&](idx_t t, idx_t c) {
		        auto data = chunk_of(t, c);
		        idx_t written = 0;
		        // Interleave the threads' chunks, so that neighbouring ranges belong to different threads.
		        auto location = (c * THREADS + t) * CHUNK;
		        return duckdb_v2_file_write_at(shared, data.data(), CHUNK, location, &written, nullptr) ==
		                   DUCKDB_V2_ERROR_NONE &&
		               written == CHUNK;
	        }) == 0);
	REQUIRE(mem.files["mem://q.bin"].size() == THREADS * CHUNKS * CHUNK);
	REQUIRE(run([&](idx_t t, idx_t c) {
		        char buffer[CHUNK];
		        idx_t read = 0;
		        auto location = (c * THREADS + t) * CHUNK;
		        return duckdb_v2_file_read_at(shared, buffer, CHUNK, location, &read, nullptr) ==
		                   DUCKDB_V2_ERROR_NONE &&
		               std::string(buffer, read) == chunk_of(t, c);
	        }) == 0);
	duckdb_v2_file_destroy(&shared);
	REQUIRE(mem.opens == mem.closes);
}

TEST_CASE("V2 virtual file system: a size beyond what the engine holds is invalid input", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://a.csv"] = CSV_A;
	RegisterMemFs(fx.conn, mem);
	auto fs = VfsEngineFs(fx.conn);
	const idx_t too_large = static_cast<idx_t>(INT64_MAX) + 1;

	// A file struct's size hint.
	auto text = VfsQueryError(
	    fx.conn, "SELECT * FROM read_csv([{'filename': 'mem://a.csv', 'file_size': 18446744073709551615::UBIGINT}])");
	REQUIRE(text.find("Invalid Input Error") != std::string::npos);
	REQUIRE(text.find("larger than the largest file size") != std::string::npos);

	// A metadata's size.
	duckdb_v2_file_metadata_handle metadata = nullptr;
	REQUIRE(duckdb_v2_file_metadata_create(&metadata, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_metadata_set_size(metadata, too_large, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_metadata_set_size(metadata, too_large - 1, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_metadata_destroy(&metadata);

	// A truncate.
	auto handle = VfsOpen(fs, "mem://a.csv", {DUCKDB_V2_FILE_FLAG_WRITE});
	REQUIRE(duckdb_v2_file_truncate(handle, too_large, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(mem.files["mem://a.csv"] == CSV_A);
	duckdb_v2_file_destroy(&handle);
}

TEST_CASE("V2 virtual file system: a positional read needs no size and comes up short at the end", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://r.bin"] = "abcdef";
	// Neither a file stat nor a size reported by the open: the size of the file is not known.
	mem.open_reports_metadata = false;
	MemFsOptions options;
	options.file_stat = false;
	RegisterMemFs(fx.conn, mem, options);
	auto fs = VfsEngineFs(fx.conn);

	auto handle = VfsOpen(fs, "mem://r.bin",
	                      {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS});
	char buffer[8];
	idx_t read = 0;
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 8, 2, &read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(std::string(buffer, read) == "cdef");
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 8, 6, &read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(read == 0);

	// After a truncate through the same file, a read comes up short at the new end.
	REQUIRE(duckdb_v2_file_truncate(handle, 2, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 8, 0, &read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(std::string(buffer, read) == "ab");
	duckdb_v2_file_destroy(&handle);
}

TEST_CASE("V2 virtual file system: the engine keeps the position of sequential reads and writes", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://c.txt"] = "0123456789";
	RegisterMemFs(fx.conn, mem);
	auto fs = VfsEngineFs(fx.conn);

	auto handle = VfsOpen(fs, "mem://c.txt", {DUCKDB_V2_FILE_FLAG_READ});
	char buffer[4];
	idx_t read = 0;
	REQUIRE(duckdb_v2_file_read(handle, buffer, 4, &read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(std::string(buffer, read) == "0123");
	idx_t position = 0;
	REQUIRE(duckdb_v2_file_tell(handle, &position, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(position == 4);

	REQUIRE(duckdb_v2_file_seek(handle, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_read(handle, buffer, 4, &read, nullptr) == DUCKDB_V2_ERROR_NONE);
	// A short read at the end, straight from read_at.
	REQUIRE(std::string(buffer, read) == "89");
	REQUIRE(duckdb_v2_file_read(handle, buffer, 4, &read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(read == 0);
	duckdb_v2_file_destroy(&handle);

	// Appending starts at the end.
	handle = VfsOpen(fs, "mem://c.txt", {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_APPEND});
	idx_t written = 0;
	REQUIRE(duckdb_v2_file_write(handle, "ab", 2, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_destroy(&handle);
	REQUIRE(mem.files["mem://c.txt"] == "0123456789ab");
	REQUIRE(mem.write_at_calls == 1);

	// A truncate that fails leaves the end where it was.
	mem.truncate_fails = true;
	handle = VfsOpen(fs, "mem://c.txt", {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_APPEND});
	duckdb_v2_error_info_handle err = nullptr;
	REQUIRE(duckdb_v2_file_truncate(handle, 0, &err) == DUCKDB_V2_ERROR_IO_GENERAL);
	REQUIRE(ErrorTextOf(&err).find("truncate refused") != std::string::npos);
	REQUIRE(duckdb_v2_file_write(handle, "Z", 1, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_destroy(&handle);
	REQUIRE(mem.files["mem://c.txt"] == "0123456789abZ");
}

TEST_CASE("V2 virtual file system: a file that cannot seek is only accessed in order", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://s.txt"] = "0123456789";
	mem.seekable = false;
	RegisterMemFs(fx.conn, mem);
	auto fs = VfsEngineFs(fx.conn);

	auto handle = VfsOpen(fs, "mem://s.txt", {DUCKDB_V2_FILE_FLAG_READ});
	char buffer[4];
	idx_t read = 0;
	REQUIRE(duckdb_v2_file_read(handle, buffer, 4, &read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(std::string(buffer, read) == "0123");
	idx_t position = 0;
	REQUIRE(duckdb_v2_file_tell(handle, &position, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(position == 4);

	// Going back fails before it reaches the file system, by seek or by offset.
	duckdb_v2_error_info_handle err = nullptr;
	REQUIRE(duckdb_v2_file_seek(handle, 0, &err) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(ErrorTextOf(&err).find("not seekable") != std::string::npos);
	auto calls = mem.read_at_calls.load();
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 4, 0, &read, &err) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(ErrorTextOf(&err).find("not seekable") != std::string::npos);
	REQUIRE(mem.read_at_calls == calls);

	// Even at the position, a positional read would move it, so it is rejected too.
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 4, 4, &read, &err) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(ErrorTextOf(&err).find("not seekable") != std::string::npos);
	REQUIRE(mem.read_at_calls == calls);

	// Continuing from where the previous read ended is fine.
	REQUIRE(duckdb_v2_file_read(handle, buffer, 4, &read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(std::string(buffer, read) == "4567");
	REQUIRE(duckdb_v2_file_read(handle, buffer, 4, &read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(std::string(buffer, read) == "89");
	REQUIRE(!mem.read_out_of_order);
	duckdb_v2_file_destroy(&handle);
}

TEST_CASE("V2 virtual file system: a positional read of a file that cannot seek leaves it alone", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://s.txt"] = "0123456789";
	mem.seekable = false;
	RegisterMemFs(fx.conn, mem);
	auto file = VfsOpen(VfsEngineFs(fx.conn), "mem://s.txt", {DUCKDB_V2_FILE_FLAG_READ});
	char buffer[4];
	idx_t bytes_read = 0;
	auto rc = duckdb_v2_file_read_at(file, buffer, 4, 0, &bytes_read, nullptr);
	idx_t position = 0;
	REQUIRE(duckdb_v2_file_tell(file, &position, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_destroy(&file);
	REQUIRE(rc != DUCKDB_V2_ERROR_NONE);
	REQUIRE(position == 0);
}

TEST_CASE("V2 virtual file system: a positional write to a file that cannot seek leaves it alone", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.seekable = false;
	RegisterMemFs(fx.conn, mem);
	auto file = VfsOpen(VfsEngineFs(fx.conn), "mem://w.txt", {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE});
	idx_t written = 0;
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = duckdb_v2_file_write_at(file, "abc", 3, 0, &written, &err);
	REQUIRE(rc == DUCKDB_V2_ERROR_QUERY_NOT_IMPLEMENTED);
	REQUIRE(ErrorTextOf(&err).find("not seekable") != std::string::npos);
	REQUIRE(written == 0);
	REQUIRE(mem.write_at_calls == 0);
	idx_t position = 0;
	REQUIRE(duckdb_v2_file_tell(file, &position, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(position == 0);
	// A sequential write still works, starting at the position.
	REQUIRE(duckdb_v2_file_write(file, "abc", 3, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(written == 3);
	REQUIRE(duckdb_v2_file_close(file, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_destroy(&file);
	REQUIRE(mem.files["mem://w.txt"] == "abc");
}

TEST_CASE("V2 virtual file system: the open callback sees flags and attached values", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://v.txt"] = "x";
	RegisterMemFs(fx.conn, mem);
	auto fs = VfsEngineFs(fx.conn);

	duckdb_v2_value_handle hint = nullptr;
	REQUIRE(duckdb_v2_value_create_int(fx.factory, 42, &hint, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_handle handle = nullptr;
	REQUIRE(VfsTryOpen(fs, "mem://v.txt", {DUCKDB_V2_FILE_FLAG_READ}, &handle, nullptr, hint) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_value_destroy(&hint);
	REQUIRE(mem.last_open_path == "mem://v.txt");
	REQUIRE(!mem.last_open_for_write);
	REQUIRE(!mem.last_open_parallel);
	REQUIRE(mem.last_open_lock == 0);
	REQUIRE(mem.last_open_value == "42");
	// A connection's file system opens with the connection's context in hand.
	REQUIRE(mem.last_open_had_context);
	duckdb_v2_file_destroy(&handle);

	// Without the value attached, the lookup comes back empty rather than failing.
	handle = VfsOpen(fs, "mem://v.txt", {DUCKDB_V2_FILE_FLAG_READ});
	REQUIRE(mem.last_open_value.empty());
	duckdb_v2_file_destroy(&handle);

	// Lock requests are reported as flags; exclusive wins over shared whichever order they are applied in.
	handle = VfsOpen(fs, "mem://v.txt", {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_SHARED_LOCK});
	REQUIRE(mem.last_open_lock == 1);
	// The complete list comes in enum order, however the flags were applied.
	REQUIRE(mem.last_open_flags ==
	        std::vector<DUCKDB_V2_FILE_FLAG> {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_SHARED_LOCK});
	duckdb_v2_file_destroy(&handle);
	handle = VfsOpen(fs, "mem://v.txt",
	                 {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_EXCLUSIVE_LOCK, DUCKDB_V2_FILE_FLAG_SHARED_LOCK});
	REQUIRE(mem.last_open_lock == 2);
	duckdb_v2_file_destroy(&handle);

	// Exclusive create is reported to the callback, which refuses an existing file.
	duckdb_v2_error_info_handle err = nullptr;
	REQUIRE(VfsTryOpen(fs, "mem://v.txt",
	                   {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE, DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE},
	                   &handle, &err) == DUCKDB_V2_ERROR_IO_FILE_EXISTS);
	REQUIRE(ErrorTextOf(&err).find("already exists") != std::string::npos);

	// A private file is reported as such, so that an overlay can pass it on.
	handle = VfsOpen(fs, "mem://private.txt",
	                 {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE, DUCKDB_V2_FILE_FLAG_PRIVATE});
	REQUIRE(mem.last_open_flags == std::vector<DUCKDB_V2_FILE_FLAG> {DUCKDB_V2_FILE_FLAG_WRITE,
	                                                                 DUCKDB_V2_FILE_FLAG_CREATE,
	                                                                 DUCKDB_V2_FILE_FLAG_PRIVATE});
	duckdb_v2_file_destroy(&handle);
}

TEST_CASE("V2 virtual file system: user data outlives the builder and dies with the database", "[capi_v2][vfs]") {
	MemFs mem;
	mem.files["mem://data/a.csv"] = CSV_A;
	{
		EnvFixture fx;
		RegisterMemFs(fx.conn, mem);
		// The builder is gone; the registered file system still reaches the user data.
		auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://data/a.csv')");
		REQUIRE(rows == std::vector<std::string> {"2"});
		REQUIRE(mem.user_data_destroyed == 0);
	}
	REQUIRE(mem.user_data_destroyed == 1);
	REQUIRE(mem.opens == mem.closes);
	REQUIRE(mem.opens == mem.file_data_destroyed);
}

TEST_CASE("V2 virtual file system: no close callback still destroys the file data", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://data/a.csv"] = CSV_A;
	MemFsOptions options;
	options.close_callback = false;
	RegisterMemFs(fx.conn, mem, options);

	auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('mem://data/a.csv')");
	REQUIRE(rows == std::vector<std::string> {"2"});
	REQUIRE(mem.closes == 0);
	REQUIRE(mem.opens > 0);
	REQUIRE(mem.opens == mem.file_data_destroyed);
}

TEST_CASE("V2 virtual file system: an open that attaches no file data fails", "[capi_v2][vfs]") {
	EnvFixture fx;
	duckdb_v2_vfs_handle vfs = nullptr;
	REQUIRE(duckdb_v2_vfs_create_with_connection(fx.conn, &vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto bare_str = std::string_view("bare");
	REQUIRE(duckdb_v2_vfs_set_name(vfs, bare_str.data(), bare_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	auto bare_str2 = std::string_view("bare://");
	REQUIRE(duckdb_v2_vfs_add_prefix(vfs, bare_str2.data(), bare_str2.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	// Reports success without attaching any state.
	REQUIRE(duckdb_v2_vfs_set_file_open_callback(
	            vfs,
	            [](duckdb_v2_vfs_info_handle, duckdb_v2_vfs_file_open_info_handle, const char *, idx_t,
	               const DUCKDB_V2_FILE_FLAG *, idx_t, duckdb_v2_file_metadata_view_handle,
	               duckdb_v2_file_metadata_handle *, duckdb_v2_error_info_handle *) {},
	            nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_read_at_callback(vfs, MemReadAt, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_stat_callback(vfs, MemStat, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_register(vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_vfs_destroy(&vfs);

	auto text = VfsQueryError(fx.conn, "SELECT * FROM read_csv('bare://x.csv')");
	REQUIRE(text.find("without attaching file data") != std::string::npos);
}

// ---------------------------------------------------------------------------
// Delegation: an overlay under its own scheme that forwards to what claims the path underneath
// ---------------------------------------------------------------------------

namespace {

// State of the overlay: counts what it forwards.
struct Overlay {
	std::atomic<int> opens {0};
	std::atomic<int> reads {0};
	std::atomic<int> lists {0};
	std::atomic<int> globs {0};
	std::atomic<int> stats {0};
	//! Opens whose file underneath holds the context of a client.
	std::atomic<int> opens_holding_client {0};
	//! Of those, the files still open.
	std::atomic<int> open_files_holding_client {0};
	//! Whether a read-only open requests the external file cache underneath.
	bool request_cache = false;
	//! Opens that requested it.
	std::atomic<int> cached_opens {0};
};

constexpr const char *OVERLAY_SCHEME = "cached+";

std::string Underneath(const char *path, idx_t path_length) {
	return std::string(path, path_length).substr(std::strlen(OVERLAY_SCHEME));
}

// What the overlay stashes on each file: the file underneath, and the way back to the overlay.
struct OverlayFileData {
	Overlay *overlay;
	duckdb_v2_file_handle file;
	bool holds_client = false;
};

Overlay &OverlayOf(void *file) {
	return *static_cast<OverlayFileData *>(file)->overlay;
}
Overlay &OverlayOf(duckdb_v2_vfs_info_handle info, duckdb_v2_error_info_handle *err) {
	void *data = nullptr;
	duckdb_v2_vfs_info_get_user_data(info, &data, err);
	return *static_cast<Overlay *>(data);
}

// The file system to delegate to: the query's when the request has a context, the database's otherwise.
duckdb_v2_file_system_handle DelegateFs(duckdb_v2_vfs_info_handle info, duckdb_v2_error_info_handle *err) {
	duckdb_v2_context_handle context = nullptr;
	duckdb_v2_vfs_info_try_get_context(info, &context, err);
	duckdb_v2_file_system_handle fs = nullptr;
	if (context) {
		duckdb_v2_context_get_file_system(context, &fs, err);
	} else {
		duckdb_v2_vfs_info_get_file_system(info, &fs, err);
	}
	return fs;
}

void OverlayDestroyFile(void *data) {
	auto file_data = static_cast<OverlayFileData *>(data);
	if (file_data->holds_client) {
		file_data->overlay->open_files_holding_client--;
	}
	duckdb_v2_file_destroy(&file_data->file);
	delete file_data;
}

void OverlayOpen(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_file_open_info_handle open_info, const char *path,
                 idx_t path_length, const DUCKDB_V2_FILE_FLAG *flags, idx_t flag_count,
                 duckdb_v2_file_metadata_view_handle metadata, duckdb_v2_file_metadata_handle *,
                 duckdb_v2_error_info_handle *err) {
	auto &overlay = OverlayOf(info, err);
	// Forward the request as received: same flags, same metadata, path with the overlay's prefix stripped.
	std::vector<DUCKDB_V2_FILE_FLAG> forwarded(flags, flags + flag_count);
	auto writes = std::any_of(forwarded.begin(), forwarded.end(), [](DUCKDB_V2_FILE_FLAG flag) {
		return flag == DUCKDB_V2_FILE_FLAG_WRITE || flag == DUCKDB_V2_FILE_FLAG_APPEND;
	});
	if (overlay.request_cache && !writes) {
		forwarded.push_back(DUCKDB_V2_FILE_FLAG_EXTERNAL_FILE_CACHE);
		overlay.cached_opens++;
	}
	duckdb_v2_file_handle file = nullptr;
	auto underneath_path = Underneath(path, path_length);
	auto underneath_path_str = std::string_view(underneath_path);
	if (duckdb_v2_file_system_open(DelegateFs(info, err), underneath_path_str.data(), underneath_path_str.size(),
	                               forwarded.data(), forwarded.size(), metadata, &file, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	auto holds_client = duckdb::capiv2::Convert(file)->query.IsClient();
	if (holds_client) {
		overlay.opens_holding_client++;
		overlay.open_files_holding_client++;
	}
	duckdb_v2_opaque data {new OverlayFileData {&overlay, file, holds_client}, OverlayDestroyFile, nullptr};
	duckdb_v2_vfs_file_open_set_data(open_info, &data, err);
	overlay.opens++;
}

duckdb_v2_file_handle OverlayFile(void *file) {
	return static_cast<OverlayFileData *>(file)->file;
}

void OverlayReadAt(duckdb_v2_vfs_info_handle, duckdb_v2_vfs_file_read_at_info_handle, void *file, void *buffer,
                   idx_t buffer_size, idx_t location, idx_t *bytes_read, duckdb_v2_error_info_handle *err) {
	OverlayOf(file).reads++;
	duckdb_v2_file_read_at(OverlayFile(file), buffer, buffer_size, location, bytes_read, err);
}

void OverlayWriteAt(duckdb_v2_vfs_info_handle, duckdb_v2_vfs_file_write_at_info_handle, void *file, const void *buffer,
                    idx_t buffer_size, idx_t location, idx_t *bytes_written, duckdb_v2_error_info_handle *err) {
	duckdb_v2_file_write_at(OverlayFile(file), buffer, buffer_size, location, bytes_written, err);
}

void OverlayStat(duckdb_v2_vfs_info_handle, duckdb_v2_vfs_file_stat_info_handle, void *file,
                 duckdb_v2_file_metadata_handle *metadata, duckdb_v2_error_info_handle *err) {
	duckdb_v2_file_metadata_handle underneath = nullptr;
	if (duckdb_v2_file_stat(OverlayFile(file), &underneath, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	idx_t size = 0;
	bool known = false;
	duckdb_v2_file_metadata_view_get_size(ViewOf(underneath), &size, &known, err);
	duckdb_v2_file_metadata_destroy(&underneath);
	duckdb_v2_file_metadata_create(metadata, err);
	if (known) {
		duckdb_v2_file_metadata_set_size(*metadata, size, err);
	}
}

void OverlayStatPath(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_stat_info_handle, const char *path,
                     idx_t path_length, duckdb_v2_file_metadata_handle *metadata, bool *exists,
                     duckdb_v2_error_info_handle *err) {
	OverlayOf(info, err).stats++;
	auto underneath_path = Underneath(path, path_length);
	auto underneath_path_str = std::string_view(underneath_path);
	// Everything the file system underneath knew by path comes through, whatever it is: its owned metadata is
	// handed on to the engine as it is.
	duckdb_v2_file_system_stat(DelegateFs(info, err), underneath_path_str.data(), underneath_path_str.size(), metadata,
	                           exists, err);
}

void OverlayList(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_list_info_handle, const char *path, idx_t path_length,
                 duckdb_v2_file_listing_handle *list, duckdb_v2_error_info_handle *err) {
	OverlayOf(info, err).lists++;
	duckdb_v2_file_listing_handle underneath = nullptr;
	auto underneath_path = Underneath(path, path_length);
	auto underneath_path_str = std::string_view(underneath_path);
	if (duckdb_v2_file_system_list(DelegateFs(info, err), underneath_path_str.data(), underneath_path_str.size(),
	                               &underneath, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	// The names are relative to the directory, so the entries pass on as they are, with what was known about each.
	duckdb_v2_file_listing_create(list, err);
	auto view = ViewOf(underneath);
	idx_t count = 0;
	duckdb_v2_file_listing_view_get_entry_count(view, &count, err);
	for (idx_t i = 0; i < count; i++) {
		const char *name = nullptr;
		idx_t name_length = 0;
		DUCKDB_V2_FILE_TYPE type = DUCKDB_V2_FILE_TYPE_INVALID;
		duckdb_v2_file_metadata_view_handle known = nullptr;
		duckdb_v2_file_listing_view_get_entry_path(view, i, &name, &name_length, err);
		duckdb_v2_file_listing_view_get_entry_type(view, i, &type, err);
		duckdb_v2_file_listing_view_get_entry_metadata(view, i, &known, err);
		duckdb_v2_file_listing_add_entry(*list, name, name_length, type, known, err);
	}
	duckdb_v2_file_listing_destroy(&underneath);
}

// Hands each path the file system underneath matched to the overlay's listing, with the overlay's prefix put back on.
void OverlayGlobMatch(const char *path, idx_t path_length, void *user_data, duckdb_v2_error_info_handle *err) {
	auto prefixed = OVERLAY_SCHEME + std::string(path, path_length);
	auto prefixed_str = std::string_view(prefixed);
	duckdb_v2_file_listing_add_entry(static_cast<duckdb_v2_file_listing_handle>(user_data), prefixed_str.data(),
	                                 prefixed_str.size(), DUCKDB_V2_FILE_TYPE_REGULAR, nullptr, err);
}

void OverlayGlob(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_glob_info_handle, const char *pattern,
                 idx_t pattern_length, duckdb_v2_file_listing_handle *list, duckdb_v2_error_info_handle *err) {
	OverlayOf(info, err).globs++;
	auto underneath_pattern = Underneath(pattern, pattern_length);
	auto underneath_pattern_str = std::string_view(underneath_pattern);
	if (duckdb_v2_file_listing_create(list, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	duckdb_v2_file_system_path_glob(DelegateFs(info, err), underneath_pattern_str.data(), underneath_pattern_str.size(),
	                                OverlayGlobMatch, *list, err);
}

void RegisterOverlay(duckdb_v2_connection_handle conn, Overlay &overlay) {
	duckdb_v2_vfs_handle vfs = nullptr;
	REQUIRE(duckdb_v2_vfs_create_with_connection(conn, &vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto cached_str = std::string_view("cached");
	REQUIRE(duckdb_v2_vfs_set_name(vfs, cached_str.data(), cached_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_opaque user_data {&overlay, nullptr, nullptr};
	REQUIRE(duckdb_v2_vfs_set_user_data(vfs, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto overlay_scheme_str = std::string_view(OVERLAY_SCHEME);
	REQUIRE(duckdb_v2_vfs_add_prefix(vfs, overlay_scheme_str.data(), overlay_scheme_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_open_callback(vfs, OverlayOpen, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_read_at_callback(vfs, OverlayReadAt, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_write_at_callback(vfs, OverlayWriteAt, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_stat_callback(vfs, OverlayStat, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_stat_callback(vfs, OverlayStatPath, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_list_callback(vfs, OverlayList, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_glob_callback(vfs, OverlayGlob, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_register(vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_vfs_destroy(&vfs);
}

// An overlay that delegates every read: each "read at" opens the file underneath through the file system of its
// shared info, reads, and closes it again. It keeps the file system handles the callbacks were given.
struct ReopenOverlay {
	std::mutex lock;
	std::set<duckdb_v2_file_system_handle> handles;
	duckdb_v2_file_system_handle kept = nullptr;
	std::atomic<int> reads {0};

	duckdb_v2_file_system_handle Get(duckdb_v2_vfs_info_handle info, duckdb_v2_error_info_handle *err) {
		duckdb_v2_file_system_handle fs = nullptr;
		duckdb_v2_vfs_info_get_file_system(info, &fs, err);
		std::lock_guard<std::mutex> guard(lock);
		handles.insert(fs);
		return fs;
	}
};

constexpr const char *REOPEN_SCHEME = "reopen+";

ReopenOverlay &ReopenOf(duckdb_v2_vfs_info_handle info, duckdb_v2_error_info_handle *err) {
	void *data = nullptr;
	duckdb_v2_vfs_info_get_user_data(info, &data, err);
	return *static_cast<ReopenOverlay *>(data);
}

std::string ReopenUnderneath(const char *path, idx_t path_length) {
	return std::string(path, path_length).substr(std::strlen(REOPEN_SCHEME));
}

void ReopenDestroyFile(void *data) {
	delete static_cast<std::string *>(data);
}

void ReopenOpen(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_file_open_info_handle open_info, const char *path,
                idx_t path_length, const DUCKDB_V2_FILE_FLAG *, idx_t, duckdb_v2_file_metadata_view_handle,
                duckdb_v2_file_metadata_handle *out_metadata, duckdb_v2_error_info_handle *err) {
	auto &overlay = ReopenOf(info, err);
	auto underneath = ReopenUnderneath(path, path_length);
	bool exists = false;
	if (duckdb_v2_file_system_stat(overlay.Get(info, err), underneath.data(), underneath.size(), out_metadata, &exists,
	                               err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	if (!exists) {
		VfsFail(err, DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND, "reopen: no such file: " + underneath);
		return;
	}
	duckdb_v2_opaque data {new std::string(underneath), ReopenDestroyFile, nullptr};
	duckdb_v2_vfs_file_open_set_data(open_info, &data, err);
}

void ReopenReadAt(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_file_read_at_info_handle, void *file, void *buffer,
                  idx_t buffer_size, idx_t location, idx_t *bytes_read, duckdb_v2_error_info_handle *err) {
	auto &overlay = ReopenOf(info, err);
	auto &underneath = *static_cast<std::string *>(file);
	overlay.reads++;
	const DUCKDB_V2_FILE_FLAG read_flag = DUCKDB_V2_FILE_FLAG_READ;
	duckdb_v2_file_handle handle = nullptr;
	if (duckdb_v2_file_system_open(overlay.Get(info, err), underneath.data(), underneath.size(), &read_flag, 1, nullptr,
	                               &handle, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	duckdb_v2_file_read_at(handle, buffer, buffer_size, location, bytes_read, err);
	duckdb_v2_file_destroy(&handle);
}

void ReopenStatPath(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_stat_info_handle, const char *path, idx_t path_length,
                    duckdb_v2_file_metadata_handle *metadata, bool *exists, duckdb_v2_error_info_handle *err) {
	auto &overlay = ReopenOf(info, err);
	auto fs = overlay.Get(info, err);
	{
		// Documented to stay valid for as long as the registered file system does.
		std::lock_guard<std::mutex> guard(overlay.lock);
		overlay.kept = fs;
	}
	auto underneath = ReopenUnderneath(path, path_length);
	duckdb_v2_file_system_stat(fs, underneath.data(), underneath.size(), metadata, exists, err);
}

void RegisterReopenOverlay(duckdb_v2_connection_handle conn, ReopenOverlay &overlay) {
	duckdb_v2_vfs_handle vfs = nullptr;
	REQUIRE(duckdb_v2_vfs_create_with_connection(conn, &vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto name = std::string_view("reopen");
	REQUIRE(duckdb_v2_vfs_set_name(vfs, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_opaque user_data {&overlay, nullptr, nullptr};
	REQUIRE(duckdb_v2_vfs_set_user_data(vfs, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto scheme = std::string_view(REOPEN_SCHEME);
	REQUIRE(duckdb_v2_vfs_add_prefix(vfs, scheme.data(), scheme.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_open_callback(vfs, ReopenOpen, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_read_at_callback(vfs, ReopenReadAt, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_stat_callback(vfs, ReopenStatPath, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_register(vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_vfs_destroy(&vfs);
}

} // namespace

TEST_CASE("V2 virtual file system: one delegate file system serves every callback", "[capi_v2][vfs]") {
	MemFs mem;
	ReopenOverlay overlay;
	EnvFixture fx;
	std::string data;
	for (int i = 0; i < 4096; i++) {
		data += static_cast<char>('a' + i % 26);
	}
	mem.files["mem://big.bin"] = data;
	RegisterMemFs(fx.conn, mem);
	RegisterReopenOverlay(fx.conn, overlay);
	auto fs = VfsEngineFs(fx.conn);

	// The handle a stat callback was given is still usable after the stat returned.
	duckdb_v2_file_metadata_handle metadata = nullptr;
	bool exists = false;
	auto path = std::string_view("reopen+mem://big.bin");
	REQUIRE(duckdb_v2_file_system_stat(fs, path.data(), path.size(), &metadata, &exists, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(exists);
	duckdb_v2_file_metadata_destroy(&metadata);
	REQUIRE(overlay.kept != nullptr);
	bool kept_exists = false;
	auto underneath = std::string_view("mem://big.bin");
	REQUIRE(duckdb_v2_file_system_path_exists(overlay.kept, underneath.data(), underneath.size(), &kept_exists,
	                                          nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(kept_exists);

	// Concurrent reads through one file each delegate from their own thread.
	duckdb_v2_file_handle handle = nullptr;
	REQUIRE(VfsTryOpen(fs, std::string(path), {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS},
	                   &handle) == DUCKDB_V2_ERROR_NONE);
	constexpr int THREADS = 8;
	constexpr int READS = 50;
	std::atomic<int> failures {0};
	std::vector<std::thread> threads;
	for (int t = 0; t < THREADS; t++) {
		threads.emplace_back([&, t]() {
			char buffer[64];
			for (int i = 0; i < READS; i++) {
				idx_t location = static_cast<idx_t>((t * READS + i) * 13 % (4096 - 64));
				idx_t read = 0;
				if (duckdb_v2_file_read_at(handle, buffer, sizeof(buffer), location, &read, nullptr) !=
				        DUCKDB_V2_ERROR_NONE ||
				    read != sizeof(buffer) || std::string(buffer, read) != data.substr(location, read)) {
					failures++;
				}
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	duckdb_v2_file_destroy(&handle);
	REQUIRE(failures == 0);
	REQUIRE(overlay.reads == THREADS * READS);
	// Path and file callbacks were all handed the same file system.
	REQUIRE(overlay.handles.size() == 1);
	REQUIRE(*overlay.handles.begin() == overlay.kept);
}

TEST_CASE("V2 virtual file system: an overlay delegates to the file system underneath", "[capi_v2][vfs]") {
	MemFs mem;
	Overlay overlay;
	EnvFixture fx;
	mem.files["mem://data/a.csv"] = CSV_A;
	mem.files["mem://data/b.csv"] = CSV_B;
	RegisterMemFs(fx.conn, mem);
	RegisterOverlay(fx.conn, overlay);

	// A single file: opened through the overlay, served by the in-memory file system underneath.
	auto rows = VfsQueryStrings(fx.conn, "SELECT s FROM read_csv('cached+mem://data/a.csv') ORDER BY i");
	REQUIRE(rows == std::vector<std::string> {"one", "two"});
	REQUIRE(overlay.opens > 0);
	REQUIRE(overlay.reads > 0);
	REQUIRE(mem.opens > 0);
	// The request was forwarded as received: the file underneath was opened for reading, not writing.
	REQUIRE(!mem.last_open_for_write);
	REQUIRE(mem.last_open_path == "mem://data/a.csv");

	// Globs delegate too, so a pattern through the overlay expands underneath.
	auto files = VfsQueryStrings(fx.conn, "SELECT file FROM glob('cached+mem://data/*.csv')");
	REQUIRE(files == std::vector<std::string> {"cached+mem://data/a.csv", "cached+mem://data/b.csv"});
	REQUIRE(overlay.globs > 0);
	auto total = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('cached+mem://data/*.csv')");
	REQUIRE(total == std::vector<std::string> {"3"});

	// So do listings.
	auto fs = VfsEngineFs(fx.conn);
	duckdb_v2_file_listing_handle listing = nullptr;
	auto cached_mem_data_str = std::string_view("cached+mem://data");
	REQUIRE(duckdb_v2_file_system_list(fs, cached_mem_data_str.data(), cached_mem_data_str.size(), &listing, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	idx_t listed = 0;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_count(ViewOf(listing), &listed, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(listed == 2);
	duckdb_v2_file_listing_destroy(&listing);
	REQUIRE(overlay.lists > 0);

	// A stat by path routes to the overlay, whose stat passes on what the file system underneath knew.
	duckdb_v2_file_metadata_handle metadata = nullptr;
	bool exists = false;
	auto cached_mem_data_b_csv_str = std::string_view("cached+mem://data/b.csv");
	REQUIRE(duckdb_v2_file_system_stat(fs, cached_mem_data_b_csv_str.data(), cached_mem_data_b_csv_str.size(),
	                                   &metadata, &exists, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(exists);
	DUCKDB_V2_FILE_TYPE type = DUCKDB_V2_FILE_TYPE_INVALID;
	REQUIRE(duckdb_v2_file_metadata_view_get_type(ViewOf(metadata), &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(type == DUCKDB_V2_FILE_TYPE_REGULAR);
	idx_t size = 0;
	bool known = false;
	REQUIRE(duckdb_v2_file_metadata_view_get_size(ViewOf(metadata), &size, &known, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(known);
	REQUIRE(size == std::strlen(CSV_B));
	duckdb_v2_file_metadata_destroy(&metadata);
	REQUIRE(overlay.stats > 0);
	// And a path that is not there says so, as a result.
	auto cached_mem_data_missing_csv_str = std::string_view("cached+mem://data/missing.csv");
	REQUIRE(duckdb_v2_file_system_stat(fs, cached_mem_data_missing_csv_str.data(),
	                                   cached_mem_data_missing_csv_str.size(), &metadata, &exists,
	                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(!exists);
	REQUIRE(metadata == nullptr);

	// Every file the overlay opened underneath was closed with it.
	REQUIRE(mem.opens == mem.closes);
	REQUIRE(mem.opens == mem.file_data_destroyed);
}

TEST_CASE("V2 virtual file system: an overlay's file of an attached database outlives the connection attaching it",
          "[capi_v2][vfs]") {
	// Also when the file underneath is read through the external file cache.
	for (bool request_cache : {false, true}) {
		Overlay overlay;
		overlay.request_cache = request_cache;
		EnvFixture fx;
		RegisterOverlay(fx.conn, overlay);
		auto suffix = std::string(request_cache ? "_cached" : "");
		auto path = duckdb::TestCreatePath("v2_vfs_overlay_shared" + suffix + ".duckdb");
		ExecSQL(fx.conn, "ATTACH '" + path + "' AS seed");
		ExecSQL(fx.conn, "CREATE TABLE seed.t AS SELECT range AS id, hash(range) AS payload FROM range(100000)");
		ExecSQL(fx.conn, "DETACH seed");

		if (request_cache) {
			// Local files are only read through the cache when asked to.
			ExecSQL(fx.conn, "SET cache_local_files = true");
		}

		// The overlay delegates the open through the context of the connection attaching the database.
		duckdb_v2_connection_handle attaching = nullptr;
		REQUIRE(duckdb_v2_connection_create(fx.instance, &attaching, nullptr) == DUCKDB_V2_ERROR_NONE);
		ExecSQL(attaching, "ATTACH '" + std::string(OVERLAY_SCHEME) + path + "' AS shared (READ_ONLY)");
		duckdb_v2_connection_destroy(&attaching);
		REQUIRE(overlay.opens > 0);
		REQUIRE((overlay.cached_opens > 0) == request_cache);
		// The file it keeps open underneath holds the database's context, not that of the connection.
		REQUIRE(overlay.open_files_holding_client == 0);
		if (request_cache) {
			// A new cache generation makes the scan reopen the file through the file system the cache handle kept.
			ExecSQL(fx.conn, "SET enable_external_file_cache = false");
			ExecSQL(fx.conn, "SET enable_external_file_cache = true");
		}

		// Reads after the connection is gone reach the profiler and the logger of the reading query.
		ExecSQL(fx.conn, "PRAGMA enable_profiling = 'no_output'");
		ExecSQL(fx.conn, "SET enable_logging = true");
		auto rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM shared.t WHERE payload = hash(id)");
		REQUIRE(rows == std::vector<std::string> {"100000"});
		REQUIRE(overlay.reads > 0);
		ExecSQL(fx.conn, "SET enable_logging = false");
		ExecSQL(fx.conn, "DETACH shared");

		// A file a query opens through the overlay holds the query's context.
		auto csv = duckdb::TestCreatePath("v2_vfs_overlay_query" + suffix + ".csv");
		ExecSQL(fx.conn, "COPY (SELECT 1 AS i) TO '" + csv + "'");
		rows = VfsQueryStrings(fx.conn, "SELECT count(*) FROM read_csv('" + std::string(OVERLAY_SCHEME) + csv + "')");
		REQUIRE(rows == std::vector<std::string> {"1"});
		REQUIRE(overlay.opens_holding_client > 0);
	}
}

TEST_CASE("V2 virtual file system: an overlay forwards a local listing with its version tags", "[capi_v2][vfs]") {
	Overlay overlay;
	EnvFixture fx;
	RegisterOverlay(fx.conn, overlay);
	auto fs = VfsEngineFs(fx.conn);
	auto root = duckdb::TestCreatePath("v2_vfs_local_listing");
	auto root_str = std::string_view(root);
	REQUIRE(duckdb_v2_file_system_create_directory(fs, root_str.data(), root_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	auto file_path = root + "/a.csv";
	{
		auto handle = VfsOpen(fs, file_path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
		idx_t written = 0;
		REQUIRE(duckdb_v2_file_write(handle, CSV_A, std::strlen(CSV_A), &written, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_file_destroy(&handle);
	}

	// The local file system tags each entry with bytes that need not be text; they pass through the overlay as is.
	duckdb_v2_file_listing_handle direct = nullptr;
	REQUIRE(duckdb_v2_file_system_list(fs, root_str.data(), root_str.size(), &direct, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto local = ViewOf(direct);
	duckdb_v2_file_metadata_view_handle direct_entry = nullptr;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_metadata(local, 0, &direct_entry, nullptr) == DUCKDB_V2_ERROR_NONE);
	const char *direct_tag = nullptr;
	idx_t direct_tag_length = 0;
	bool direct_known = false;
	REQUIRE(duckdb_v2_file_metadata_view_get_version_tag(direct_entry, &direct_tag, &direct_tag_length, &direct_known,
	                                                     nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(direct_known);

	auto overlaid = std::string(OVERLAY_SCHEME) + root;
	auto overlaid_str = std::string_view(overlaid);
	duckdb_v2_file_listing_handle listing = nullptr;
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = duckdb_v2_file_system_list(fs, overlaid_str.data(), overlaid_str.size(), &listing, &err);
	if (rc != DUCKDB_V2_ERROR_NONE) {
		fprintf(stderr, "list failed: %s\n", ErrorTextOf(&err).c_str());
	}
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
	idx_t count = 0;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_count(ViewOf(listing), &count, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(count == 1);
	duckdb_v2_file_metadata_view_handle entry = nullptr;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_metadata(ViewOf(listing), 0, &entry, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	const char *tag = nullptr;
	idx_t tag_length = 0;
	bool known = false;
	REQUIRE(duckdb_v2_file_metadata_view_get_version_tag(entry, &tag, &tag_length, &known, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(known == direct_known);
	REQUIRE(std::string(tag, tag_length) == std::string(direct_tag, direct_tag_length));
	duckdb_v2_file_listing_destroy(&listing);
	duckdb_v2_file_listing_destroy(&direct);
	REQUIRE(overlay.lists > 0);

	duckdb_v2_file_system_remove_directory(fs, root_str.data(), root_str.size(), nullptr);
}

TEST_CASE("V2 virtual file system: a log file on an overlay does not deadlock", "[capi_v2][vfs]") {
	Overlay overlay;
	EnvFixture fx;
	RegisterOverlay(fx.conn, overlay);
	auto log = OVERLAY_SCHEME + duckdb::TestCreatePath("v2_vfs_log.csv");
	REQUIRE(RunSql(fx.conn, "CALL enable_logging(['FileSystem'], storage = 'file', storage_config = {'path': '" + log +
	                            "', 'normalize': false, 'buffer_size': 0})") == DUCKDB_V2_ERROR_NONE);
	// The log file is opened underneath with logging disabled, so its open and writes do not log themselves.
	REQUIRE(RunSql(fx.conn, "SELECT 42") == DUCKDB_V2_ERROR_NONE);
	REQUIRE(overlay.opens > 0);
}

// ---------------------------------------------------------------------------
// Consumer-side path operations against the local file system
// ---------------------------------------------------------------------------

TEST_CASE("V2 file system: path operations on the local file system", "[capi_v2][vfs][file_system]") {
	EnvFixture fx;
	auto fs = VfsEngineFs(fx.conn);
	auto root = duckdb::TestCreatePath("v2_fs_paths");
	auto root_str = std::string_view(root);
	duckdb_v2_file_system_remove_directory(fs, root_str.data(), root_str.size(), nullptr);

	// Nothing there yet: a metadata says so as a result, and listing a directory that does not exist is an error.
	duckdb_v2_file_metadata_handle metadata = nullptr;
	bool exists = true;
	REQUIRE(duckdb_v2_file_system_stat(fs, root_str.data(), root_str.size(), &metadata, &exists, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(!exists);
	REQUIRE(metadata == nullptr);
	DUCKDB_V2_FILE_TYPE type = DUCKDB_V2_FILE_TYPE_REGULAR;
	duckdb_v2_file_listing_handle listing = nullptr;
	REQUIRE(duckdb_v2_file_system_list(fs, root_str.data(), root_str.size(), &listing, nullptr) ==
	        DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND);

	// Create a directory tree and a file in it.
	auto root_sub = root + "/sub";
	auto root_sub_str = std::string_view(root_sub);
	REQUIRE(duckdb_v2_file_system_create_directory(fs, root_sub_str.data(), root_sub_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_system_stat(fs, root_sub_str.data(), root_sub_str.size(), &metadata, &exists, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(exists);
	REQUIRE(duckdb_v2_file_metadata_view_get_type(ViewOf(metadata), &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(type == DUCKDB_V2_FILE_TYPE_DIRECTORY);
	duckdb_v2_file_metadata_destroy(&metadata);
	idx_t count = 0;

	auto file_path = root + "/sub/data.txt";
	{
		auto handle = VfsOpen(fs, file_path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
		idx_t written = 0;
		REQUIRE(duckdb_v2_file_write(handle, "hello", 5, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
		// An open file reports its size, and on local disk its modification time.
		REQUIRE(duckdb_v2_file_stat(handle, &metadata, nullptr) == DUCKDB_V2_ERROR_NONE);
		idx_t size = 0;
		bool known = false;
		REQUIRE(duckdb_v2_file_metadata_view_get_size(ViewOf(metadata), &size, &known, nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		REQUIRE(known);
		REQUIRE(size == 5);
		int64_t modified = 0;
		REQUIRE(duckdb_v2_file_metadata_view_get_last_modified(ViewOf(metadata), &modified, &known, nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		REQUIRE(known);
		// Whether a version tag is reported is the file system's business; the call itself must work.
		const char *tag = nullptr;
		idx_t tag_length = 0;
		REQUIRE(duckdb_v2_file_metadata_view_get_version_tag(ViewOf(metadata), &tag, &tag_length, &known, nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		duckdb_v2_file_metadata_destroy(&metadata);
		duckdb_v2_file_destroy(&handle);
	}

	// A metadata by path sees a regular file, and on local disk knows its size without opening it.
	auto file_path_str = std::string_view(file_path);
	REQUIRE(duckdb_v2_file_system_stat(fs, file_path_str.data(), file_path_str.size(), &metadata, &exists, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(exists);
	REQUIRE(duckdb_v2_file_metadata_view_get_type(ViewOf(metadata), &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(type == DUCKDB_V2_FILE_TYPE_REGULAR);
	idx_t metadata_size = 0;
	bool metadata_size_known = false;
	REQUIRE(duckdb_v2_file_metadata_view_get_size(ViewOf(metadata), &metadata_size, &metadata_size_known, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(metadata_size_known);
	REQUIRE(metadata_size == 5);
	duckdb_v2_file_metadata_destroy(&metadata);

	// Listing the directory yields the file by name, with its size.
	REQUIRE(duckdb_v2_file_system_list(fs, root_sub_str.data(), root_sub_str.size(), &listing, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_listing_view_get_entry_count(ViewOf(listing), &count, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(count == 1);
	const char *name = nullptr;
	idx_t name_length = 0;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_path(ViewOf(listing), 0, &name, &name_length, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(std::string(name, name_length) == "data.txt");
	REQUIRE(duckdb_v2_file_listing_view_get_entry_type(ViewOf(listing), 0, &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(type == DUCKDB_V2_FILE_TYPE_REGULAR);
	duckdb_v2_file_metadata_view_handle entry_metadata = nullptr;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_metadata(ViewOf(listing), 0, &entry_metadata, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	idx_t entry_size = 0;
	bool entry_size_known = false;
	REQUIRE(duckdb_v2_file_metadata_view_get_size(entry_metadata, &entry_size, &entry_size_known, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(entry_size_known);
	REQUIRE(entry_size == 5);
	REQUIRE(duckdb_v2_file_listing_view_get_entry_path(ViewOf(listing), 1, &name, &name_length, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	duckdb_v2_file_listing_destroy(&listing);
	REQUIRE(listing == nullptr);

	// Globbing yields full paths; nothing matching is not an error.
	auto glob = [&](const std::string &pattern) {
		std::vector<std::string> matches;
		auto collect = [](const char *path, idx_t path_length, void *user_data, duckdb_v2_error_info_handle *) {
			static_cast<std::vector<std::string> *>(user_data)->push_back(std::string(path, path_length));
		};
		auto pattern_str = std::string_view(pattern);
		REQUIRE(duckdb_v2_file_system_path_glob(fs, pattern_str.data(), pattern_str.size(), collect, &matches,
		                                        nullptr) == DUCKDB_V2_ERROR_NONE);
		return matches;
	};
	auto txt_matches = glob(root + "/*/*.txt");
	REQUIRE(txt_matches.size() == 1);
	REQUIRE(txt_matches[0].find("data.txt") != std::string::npos);
	REQUIRE(glob(root + "/*/*.csv").empty());

	// Move, then remove.
	auto moved_path = root + "/moved.txt";
	auto moved_path_str = std::string_view(moved_path);
	REQUIRE(duckdb_v2_file_system_path_move(fs, file_path_str.data(), file_path_str.size(), moved_path_str.data(),
	                                        moved_path_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(glob(root + "/sub/*").empty());
	bool removed = false;
	REQUIRE(duckdb_v2_file_system_path_remove(fs, moved_path_str.data(), moved_path_str.size(), &removed, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(removed);
	REQUIRE(duckdb_v2_file_system_path_remove(fs, moved_path_str.data(), moved_path_str.size(), &removed, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(!removed);
	REQUIRE(duckdb_v2_file_system_remove_directory(fs, root_str.data(), root_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_system_remove_directory(fs, root_str.data(), root_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND);
	REQUIRE(duckdb_v2_file_system_list(fs, root_str.data(), root_str.size(), &listing, nullptr) ==
	        DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND);

	// Null-safe destroys, null arguments reported.
	REQUIRE(duckdb_v2_file_metadata_destroy(nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_listing_destroy(nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_system_list(nullptr, root_str.data(), root_str.size(), &listing, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_system_stat(nullptr, root_str.data(), root_str.size(), &metadata, &exists, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_system_stat(fs, root_str.data(), root_str.size(), &metadata, nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
}

TEST_CASE("V2 virtual file system: a positional read of a pipe does not report the end", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.report_pipe = true;
	mem.seekable = false;
	mem.files["mem://pipe"] = "abc";
	RegisterMemFs(fx.conn, mem);
	auto file = VfsOpen(VfsEngineFs(fx.conn), "mem://pipe", {DUCKDB_V2_FILE_FLAG_READ});
	char buffer[3];
	idx_t bytes_read = 0;
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = duckdb_v2_file_read_at(file, buffer, 3, 0, &bytes_read, &err);
	// An error, not the end of the file.
	REQUIRE(rc == DUCKDB_V2_ERROR_QUERY_NOT_IMPLEMENTED);
	REQUIRE(ErrorTextOf(&err).find("not seekable") != std::string::npos);
	// The data is still there for a sequential read.
	REQUIRE(duckdb_v2_file_read(file, buffer, 3, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(std::string(buffer, bytes_read) == "abc");
	duckdb_v2_file_destroy(&file);
}

TEST_CASE("V2 virtual file system: an open pipe is stat'ed as a pipe", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.report_pipe = true;
	mem.seekable = false;
	mem.files["mem://pipe"] = "abc";
	RegisterMemFs(fx.conn, mem);
	auto file = VfsOpen(VfsEngineFs(fx.conn), "mem://pipe", {DUCKDB_V2_FILE_FLAG_READ});
	duckdb_v2_file_metadata_handle metadata = nullptr;
	REQUIRE(duckdb_v2_file_stat(file, &metadata, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_metadata_view_handle view = nullptr;
	REQUIRE(duckdb_v2_file_metadata_as_view(metadata, &view, nullptr) == DUCKDB_V2_ERROR_NONE);
	DUCKDB_V2_FILE_TYPE type = DUCKDB_V2_FILE_TYPE_OTHER;
	REQUIRE(duckdb_v2_file_metadata_view_get_type(view, &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_metadata_destroy(&metadata);
	duckdb_v2_file_destroy(&file);
	REQUIRE(type == DUCKDB_V2_FILE_TYPE_PIPE);
}

TEST_CASE("V2 virtual file system: no file callback runs after close", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://closed"] = "abc";
	MemFsOptions options;
	options.abort_callback = true;
	RegisterMemFs(fx.conn, mem, options);
	auto fs = VfsEngineFs(fx.conn);
	auto file = VfsOpen(fs, "mem://closed", {DUCKDB_V2_FILE_FLAG_READ});
	REQUIRE(duckdb_v2_file_close(file, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto calls = mem.read_at_calls.load();
	char buffer[3];
	idx_t bytes_read = 0;
	REQUIRE(duckdb_v2_file_read(file, buffer, 3, &bytes_read, nullptr) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_read_at(file, buffer, 3, 0, &bytes_read, nullptr) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_seek(file, 2, nullptr) != DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_metadata_handle metadata = nullptr;
	REQUIRE(duckdb_v2_file_stat(file, &metadata, nullptr) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(metadata == nullptr);
	duckdb_v2_file_destroy(&file);
	REQUIRE(mem.read_at_calls.load() == calls);

	// Nor after an abort.
	file = VfsOpen(fs, "mem://aborted", {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE});
	REQUIRE(duckdb_v2_file_abort(file, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto writes = mem.write_at_calls.load();
	auto syncs = mem.sync_calls.load();
	idx_t written = 0;
	REQUIRE(duckdb_v2_file_write(file, "abc", 3, &written, nullptr) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_write_at(file, "abc", 3, 0, &written, nullptr) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_sync(file, nullptr) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_truncate(file, 0, nullptr) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_seek(file, 5, nullptr) != DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_destroy(&file);
	REQUIRE(mem.write_at_calls.load() == writes);
	REQUIRE(mem.sync_calls.load() == syncs);
	REQUIRE(mem.aborts == 1);
	REQUIRE(mem.files.count("mem://aborted") == 0);
}

TEST_CASE("V2 virtual file system: a closed file cannot seek", "[capi_v2][vfs]") {
	MemFs mem;
	EnvFixture fx;
	mem.files["mem://closed"] = "abc";
	RegisterMemFs(fx.conn, mem);
	auto file = VfsOpen(VfsEngineFs(fx.conn), "mem://closed", {DUCKDB_V2_FILE_FLAG_READ});
	REQUIRE(duckdb_v2_file_close(file, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = duckdb_v2_file_seek(file, 2, &err);
	auto message = ErrorTextOf(&err);
	duckdb_v2_file_destroy(&file);
	REQUIRE(rc != DUCKDB_V2_ERROR_NONE);
	REQUIRE(message.find("it was closed") != std::string::npos);
}

} // namespace test_capi_v2
