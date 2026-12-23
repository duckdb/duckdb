//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/exception/http_exception.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/to_string.hpp"
#include "duckdb/main/http/http_util.hpp"

namespace duckdb {

class HTTPException : public Exception {
public:
	template <typename>
	struct ResponseShape {
		typedef int status; // NOLINT
	};

	explicit HTTPException(const string &message) : Exception(ExceptionType::HTTP, message) {
	}

	//! Rebuild an HTTP exception from extra info captured earlier (e.g. to extend its message).
	explicit HTTPException(const unordered_map<string, string> &extra_info, const string &message)
	    : Exception(extra_info, ExceptionType::HTTP, message) {
	}

	template <typename... ARGS>
	explicit HTTPException(const HTTPResponse &response, const string &msg, ARGS &&...params)
	    : HTTPException(static_cast<int>(response.status), response.body, response.headers, response.GetDiagnostic(),
	                    msg, std::forward<ARGS>(params)...) {
	}

	template <class RESPONSE, typename ResponseShape<decltype(RESPONSE::status)>::status = 0, typename... ARGS>
	explicit HTTPException(const RESPONSE &response, const string &msg, ARGS &&...params)
	    : HTTPException(static_cast<int>(response.status), response.body, response.headers, response.reason, msg,
	                    std::forward<ARGS>(params)...) {
	}

	template <typename>
	struct ResponseWrapperShape {
		typedef int code; // NOLINT
	};

	template <class RESPONSE, typename ResponseWrapperShape<decltype(RESPONSE::code)>::code = 0, typename... ARGS>
	explicit HTTPException(RESPONSE &response, const string &msg, ARGS &&...params)
	    : HTTPException(static_cast<int>(response.code), response.body, response.headers, response.error, msg,
	                    std::forward<ARGS>(params)...) {
	}

	template <class HEADERS, typename... ARGS>
	explicit HTTPException(int status_code, const string &response_body, const HEADERS &headers, const string &reason,
	                       const string &msg, ARGS &&...params)
	    : Exception(HTTPExtraInfo(status_code, response_body, headers, reason), ExceptionType::HTTP,
	                ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	template <class HEADERS>
	static unordered_map<string, string> HTTPExtraInfo(int status_code, const string &response_body,
	                                                   const HEADERS &headers, const string &reason) {
		unordered_map<string, string> extra_info;
		extra_info["status_code"] = to_string(status_code);
		extra_info["reason"] = reason;
		extra_info["response_body"] = response_body;
		// Exception metadata stores only the first field line for each header name.
		case_insensitive_set_t seen;
		for (const auto &entry : headers) {
			const bool first_occurrence = seen.insert(entry.first).second;
			if (first_occurrence) {
				extra_info.emplace("header_" + entry.first, entry.second);
			}
		}
		return extra_info;
	}
};

} // namespace duckdb
