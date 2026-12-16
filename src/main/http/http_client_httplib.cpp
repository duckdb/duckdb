#include "duckdb/main/http/http_util.hpp"
#include "duckdb/common/no_destructor.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb_static_extension.h"

// vendored code with statics we do not control
DUCKDB_ALLOW_STATIC_LIFETIME_BEGIN
#include "httplib.hpp"
DUCKDB_ALLOW_STATIC_LIFETIME_END

#if defined(DUCKDB_DISABLE_BUILTIN_HTTPLIB) || defined(DISABLE_DUCKDB_REMOTE_INSTALL) ||                               \
    defined(DUCKDB_DISABLE_EXTENSION_LOAD)
#define DUCKDB_HTTPLIB_DEFINE_WARNING                                                                                  \
	"DUCKDB_DISABLE_BUILTIN_HTTPLIB, DISABLE_DUCKDB_REMOTE_INSTALL and DUCKDB_DISABLE_EXTENSION_LOAD no longer "       \
	"disable the built-in httplib client: leave duckdb_httplib out of the link instead (ENABLE_BUILTIN_HTTPLIB=OFF, "  \
	"or package_build.py with builtin_httplib=False)"
#if defined(_MSC_VER)
#pragma message("warning: " DUCKDB_HTTPLIB_DEFINE_WARNING)
#else
#pragma GCC warning DUCKDB_HTTPLIB_DEFINE_WARNING
#endif
#endif

namespace duckdb {

class HTTPLibClient : public HTTPClient {
private:
	enum class ProcessingState : uint8_t { AWAITING_HEADERS, BODY, STOPPED };

public:
	HTTPLibClient(HTTPParams &http_params, const string &proto_host_port) : HTTPClient(proto_host_port) {
		client = make_uniq<duckdb_httplib::Client>(proto_host_port);
		Initialize(http_params);
	}

	void Initialize(HTTPParams &http_params) override {
		auto sec = static_cast<time_t>(http_params.timeout);
		auto usec = static_cast<time_t>(http_params.timeout_usec);
		client->set_follow_location(http_params.follow_location);
		client->set_keep_alive(http_params.keep_alive);
		client->set_write_timeout(sec, usec);
		client->set_read_timeout(sec, usec);
		client->set_connection_timeout(sec, usec);
		client->set_decompress(false);
		client->set_payload_max_length(idx_t(2) * 1024 * 1024 * 1024);

		if (!http_params.http_proxy.empty()) {
			client->set_proxy(http_params.http_proxy, static_cast<int>(http_params.http_proxy_port));

			if (!http_params.http_proxy_username.empty()) {
				client->set_proxy_basic_auth(http_params.http_proxy_username, http_params.http_proxy_password);
			}
		}
	}

	unique_ptr<HTTPResponse> Get(GetRequestInfo &info) override {
		duckdb_httplib::Headers headers(info.headers.begin(), info.headers.end());
		auto state = ProcessingState::AWAITING_HEADERS;
		auto result = client->Get(
		    info.path, headers,
		    [&](const duckdb_httplib::Response &response) {
			    state = info.OnResponseHeaders(TransformResponse(response)) ? ProcessingState::BODY
			                                                                : ProcessingState::STOPPED;
			    return state != ProcessingState::STOPPED;
		    },
		    [&](const char *data, size_t data_length) {
			    state = info.OnResponseContent(const_data_ptr_cast(data), data_length) ? ProcessingState::BODY
			                                                                           : ProcessingState::STOPPED;
			    return state != ProcessingState::STOPPED;
		    });
		if (result && state == ProcessingState::AWAITING_HEADERS) {
			// httplib skips the response handler for 204, which has no body to deliver.
			state = info.OnResponseHeaders(TransformResponse(result.value())) ? ProcessingState::BODY
			                                                                  : ProcessingState::STOPPED;
		}
		auto error = result.error();
		if (state == ProcessingState::STOPPED && error == duckdb_httplib::Error::Canceled) {
			// Only cancellation caused by our delivery stop is not a transport failure.
			error = duckdb_httplib::Error::Success;
		}
		if (error == duckdb_httplib::Error::Success) {
			return info.FinalizeResponse();
		}
		return info.FinalizeResponse({ClassifyRequestError(error), to_string(error)});
	}

	unique_ptr<HTTPResponse> Put(PutRequestInfo &info) override {
		throw NotImplementedException("PUT request not implemented");
	}

	unique_ptr<HTTPResponse> Head(HeadRequestInfo &info) override {
		throw NotImplementedException("HEAD request not implemented");
	}

	unique_ptr<HTTPResponse> Delete(DeleteRequestInfo &info) override {
		throw NotImplementedException("DELETE request not implemented");
	}

	unique_ptr<HTTPResponse> Post(PostRequestInfo &info) override {
		throw NotImplementedException("POST request not implemented");
	}

	unique_ptr<HTTPResponse> Options(OptionsRequestInfo &info) override {
		throw NotImplementedException("OPTIONS request not implemented");
	}

	unique_ptr<duckdb_httplib::Client> client;

private:
	unique_ptr<HTTPResponse> TransformResponse(const duckdb_httplib::Response &response) {
		auto status_code = HTTPUtil::ToStatusCode(response.status);
		auto result = make_uniq<HTTPResponse>(status_code);
		result->reason = response.reason;
		for (auto &entry : response.headers) {
			result->headers.Append(entry.first, entry.second);
		}
		return result;
	}

	static HTTPRequestErrorType ClassifyRequestError(duckdb_httplib::Error error) {
		switch (error) {
		case duckdb_httplib::Error::Success:
			return HTTPRequestErrorType::NONE;
		case duckdb_httplib::Error::ConnectionTimeout:
		case duckdb_httplib::Error::Timeout:
			return HTTPRequestErrorType::TIMEOUT;
		case duckdb_httplib::Error::Connection:
		case duckdb_httplib::Error::ProxyConnection:
			return HTTPRequestErrorType::CONNECT;
		case duckdb_httplib::Error::SSLConnection:
		case duckdb_httplib::Error::SSLServerVerification:
		case duckdb_httplib::Error::SSLServerHostnameVerification:
			return HTTPRequestErrorType::TLS;
		case duckdb_httplib::Error::ConnectionClosed:
			return HTTPRequestErrorType::TRANSPORT;
		default:
			return HTTPRequestErrorType::UNKNOWN;
		}
	}
};

class HTTPLibHTTPUtil : public HTTPUtil {
public:
	string GetName() const override {
		return "Built-In";
	}

	unique_ptr<HTTPClient> InitializeClient(HTTPParams &http_params, const string &proto_host_port) override {
		return make_uniq<HTTPLibClient>(http_params, proto_host_port);
	}
};

static void RegisterHTTPLibClient(DatabaseInstance &db) {
	db.config.SetHTTPUtil(make_shared_ptr<HTTPLibHTTPUtil>());
}

} // namespace duckdb

//! Registers the built-in httplib client for every database opened afterwards, through
//! duckdb_register_static_extension. It is not an extension, so it asks for a database callback.
extern "C" int32_t duckdb_extension_httplib_describe(duckdb_extension_descriptor *descriptor) {
	if (descriptor->version < 2) {
		descriptor->set_error(descriptor, "httplib needs descriptor layout 2");
		return 1;
	}
	descriptor->version = 2;
	descriptor->name = "httplib";
	descriptor->database_callback = reinterpret_cast<void (*)(void)>(duckdb::RegisterHTTPLibClient);
	return 0;
}
