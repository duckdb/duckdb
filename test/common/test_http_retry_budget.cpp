#include "catch.hpp"
#include "test_exception_matcher.hpp"

#include "duckdb/main/http/http_retry_budget.hpp"
#include "duckdb/main/http/http_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb.hpp"
#include "test_helpers.hpp"

#include <chrono>
#include <tuple>

using namespace duckdb;

TEST_CASE("HTTP response success is derived from status and request errors", "[http]") {
	HTTPStatusCode status;
	bool success;
	std::tie(status, success) = GENERATE(table<HTTPStatusCode, bool>({
	    {HTTPStatusCode::INVALID, false},
	    {HTTPStatusCode::OK_200, true},
	    {HTTPStatusCode::NoContent_204, true},
	    {static_cast<HTTPStatusCode>(299), true},
	    {HTTPStatusCode::MultipleChoices_300, false},
	    {HTTPStatusCode::NotModified_304, true},
	    {HTTPStatusCode::NotFound_404, false},
	    {HTTPStatusCode::ServiceUnavailable_503, false},
	}));
	HTTPResponse response(status);
	CHECK(response.retry_stop_reason == HTTPRetryStopReason::NONE);
	response.retry_stop_reason = GENERATE(HTTPRetryStopReason::NONE, HTTPRetryStopReason::RETRY_LIMIT,
	                                      HTTPRetryStopReason::HOST_QUOTA, HTTPRetryStopReason::CORRECTION_LIMIT);
	CHECK(response.Success() == success);
	const auto error_type =
	    GENERATE(HTTPRequestErrorType::UNKNOWN, HTTPRequestErrorType::TIMEOUT, HTTPRequestErrorType::CONNECT,
	             HTTPRequestErrorType::TLS, HTTPRequestErrorType::TRANSPORT);
	response.request_error = {error_type, string()};
	CHECK_FALSE(response.Success());
	response.request_error = {};
	CHECK(response.Success() == success);
}

TEST_CASE("HTTP response diagnostics fall back without changing success or retry decisions", "[http]") {
	HTTPResponse response(HTTPStatusCode::OK_200);
	CHECK(response.GetDiagnostic() == "OK");
	response.reason = "custom server diagnostic";
	CHECK(response.GetDiagnostic() == "custom server diagnostic");
	CHECK(response.Success());
	CHECK_FALSE(response.ShouldRetry());

	response.request_error = {HTTPRequestErrorType::TRANSPORT, "incomplete response"};
	CHECK(response.GetDiagnostic() == "TRANSPORT: incomplete response");
	response.request_error = {HTTPRequestErrorType::TRANSPORT, ""};
	CHECK(response.GetDiagnostic() == "TRANSPORT");
	response.retry_note = " (retry limit reached)";
	CHECK(response.GetDiagnostic() == "TRANSPORT (retry limit reached)");
	CHECK(response.GetRequestError().GetMessage().empty());
	CHECK(response.HasRequestError());
	CHECK_FALSE(response.Success());
	CHECK(response.ShouldRetry());
	CHECK(response.reason == "custom server diagnostic");
}

TEST_CASE("HTTP retry back-off uses full jitter with a cap", "[http]") {
	// Retry 1 sleeps anywhere in [0, wait]
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 1, 0, 0) == 0);
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 1, 0, 100) == 100);
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 1, 0, 101) == 0);
	// Retry 3 grows the window to wait * backoff^2
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 3, 0, 1600) == 1600);
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 3, 0, 1601) == 0);
	// The window never exceeds the cap
	REQUIRE(HTTPRetryBudget::BackoffMs(1000, 2, 40, 0, HTTPRetryBudget::MAX_BACKOFF_MS) ==
	        HTTPRetryBudget::MAX_BACKOFF_MS);
	REQUIRE(HTTPRetryBudget::BackoffMs(1000, 2, 40, 0, HTTPRetryBudget::MAX_BACKOFF_MS + 1) == 0);
	// A Retry-After floor overrides a small jitter and is capped as well
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 1, 3000, 0) == 3000);
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 1, 60000, 0) == HTTPRetryBudget::MAX_BACKOFF_MS);
	// A zero wait never sleeps
	REQUIRE(HTTPRetryBudget::BackoffMs(0, 4, 5, 0, 12345) == 0);
}

TEST_CASE("Throttled HTTP retries keep at least half the back-off window", "[http]") {
	// Retry 1 against a throttling server sleeps in [wait / 2, wait]
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 1, 0, 0, true) == 50);
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 1, 0, 50, true) == 100);
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 1, 0, 51, true) == 50);
	// Retry 3 keeps the proportion
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 3, 0, 0, true) == 800);
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 3, 0, 800, true) == 1600);
	// The cap applies to the whole window
	REQUIRE(HTTPRetryBudget::BackoffMs(1000, 2, 40, 0, 0, true) == HTTPRetryBudget::MAX_BACKOFF_MS / 2);
	// Retry-After still raises the floor
	REQUIRE(HTTPRetryBudget::BackoffMs(100, 4, 1, 3000, 0, true) == 3000);
	// A zero wait never sleeps, throttled or not
	REQUIRE(HTTPRetryBudget::BackoffMs(0, 4, 5, 0, 12345, true) == 0);
}

TEST_CASE("Retry-After header values parse as seconds or HTTP-dates", "[http]") {
	uint64_t ms = 0;
	REQUIRE(HTTPRetryBudget::TryParseRetryAfterMs("3", ms));
	REQUIRE(ms == 3000);
	REQUIRE(HTTPRetryBudget::TryParseRetryAfterMs(" 7 ", ms));
	REQUIRE(ms == 7000);
	REQUIRE(HTTPRetryBudget::TryParseRetryAfterMs("3600", ms));
	REQUIRE(ms == HTTPRetryBudget::MAX_BACKOFF_MS);
	REQUIRE_FALSE(HTTPRetryBudget::TryParseRetryAfterMs("", ms));
	REQUIRE_FALSE(HTTPRetryBudget::TryParseRetryAfterMs("soon", ms));
	REQUIRE_FALSE(HTTPRetryBudget::TryParseRetryAfterMs("-5", ms));
	REQUIRE_FALSE(HTTPRetryBudget::TryParseRetryAfterMs("epoch", ms));
	REQUIRE_FALSE(HTTPRetryBudget::TryParseRetryAfterMs("infinity", ms));
	REQUIRE_FALSE(HTTPRetryBudget::TryParseRetryAfterMs("-infinity", ms));
	// A date in the past asks for no delay
	REQUIRE(HTTPRetryBudget::TryParseRetryAfterMs("Sun, 06 Nov 1994 08:49:37 GMT", ms));
	REQUIRE(ms == 0);
	// A date in the future asks for a positive delay
	REQUIRE(HTTPRetryBudget::TryParseRetryAfterMs("Fri, 31 Dec 2999 23:59:59 GMT", ms));
	REQUIRE(ms > 0);
}

TEST_CASE("Retryable HTTP statuses are the transient ones", "[http]") {
	REQUIRE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::RequestTimeout_408));
	REQUIRE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::TooManyRequests_429));
	REQUIRE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::InternalServerError_500));
	REQUIRE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::BadGateway_502));
	REQUIRE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::ServiceUnavailable_503));
	REQUIRE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::GatewayTimeout_504));
	REQUIRE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::InsufficientStorage_507));
	// Server errors about the request or the server's abilities never clear up on their own
	REQUIRE_FALSE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::NotImplemented_501));
	REQUIRE_FALSE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::HttpVersionNotSupported_505));
	REQUIRE_FALSE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::NetworkAuthenticationRequired_511));
	// Client errors other than the timeouts and throttles are final
	REQUIRE_FALSE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::Forbidden_403));
	REQUIRE_FALSE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::NotFound_404));
	REQUIRE_FALSE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::OK_200));
	REQUIRE_FALSE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::INVALID));
}

TEST_CASE("HTTP retry quota charges retries and refunds successes", "[http]") {
	HTTPRetryQuota quota;
	REQUIRE(quota.Available() == HTTPRetryQuota::INITIAL_CAPACITY);
	REQUIRE(quota.TryAcquire(HTTPRetryQuota::RETRY_COST));
	REQUIRE(quota.Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
	// Refunds never grow the quota beyond its initial capacity
	quota.Release(HTTPRetryQuota::INITIAL_CAPACITY);
	REQUIRE(quota.Available() == HTTPRetryQuota::INITIAL_CAPACITY);
	REQUIRE_FALSE(quota.TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY + 1));
	REQUIRE(quota.Available() == HTTPRetryQuota::INITIAL_CAPACITY);
	REQUIRE(quota.TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY));
	REQUIRE(quota.Available() == 0);
	REQUIRE_FALSE(quota.TryAcquire(1));
}

TEST_CASE("HTTP retry quota is full again after the host was left alone", "[http]") {
	HTTPRetryQuota quota;
	const auto now_ms = TimePoint::GetTickMs();
	REQUIRE(quota.TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY, now_ms));
	REQUIRE(quota.Available() == 0);
	// Use shortly after keeps the quota empty
	REQUIRE_FALSE(quota.TryAcquire(1, now_ms + HTTPRetryQuota::IDLE_RESET_MS - 1));
	REQUIRE(quota.IdleMs(now_ms + HTTPRetryQuota::IDLE_RESET_MS - 1) == 0);
	// Once nothing has touched it for the idle period, the quota starts over
	REQUIRE(quota.TryAcquire(HTTPRetryQuota::RETRY_COST, now_ms + 2 * HTTPRetryQuota::IDLE_RESET_MS));
	REQUIRE(quota.Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
}

TEST_CASE("HTTP retry budget stops when the host quota is exhausted", "[http]") {
	HTTPUtil http_util;
	HTTPParams params(http_util);
	params.retries = 100;
	params.retry_wait_ms = 0;
	auto quota = make_shared_ptr<HTTPRetryQuota>();
	// Leave room for exactly two server-error retries
	REQUIRE(quota->TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY - 2 * HTTPRetryQuota::RETRY_COST));

	HTTPRetryBudget budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
	budget.BindQuota(quota);
	idx_t attempts = 0;
	auto stop_reason = budget.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Retry();
	});
	REQUIRE(attempts == 3);
	REQUIRE(budget.RetriesUsed() == 2);
	REQUIRE(stop_reason == HTTPRetryStopReason::HOST_QUOTA);
	REQUIRE(quota->Available() == 0);

	// The refused retry means the earlier ones did not get the request through: a later success in the same
	// budget refunds only the single token of a request that never retried
	budget.ReportSuccess();
	REQUIRE(quota->Available() == HTTPRetryQuota::NO_RETRY_REFUND);
	quota->Release(HTTPRetryQuota::RETRY_COST - HTTPRetryQuota::NO_RETRY_REFUND);

	// A success right after an admitted retry refunds that retry's cost
	HTTPRetryBudget refunded_budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
	refunded_budget.BindQuota(quota);
	attempts = 0;
	stop_reason = refunded_budget.Run([&]() {
		attempts++;
		return attempts == 1 ? HTTPRetryDecision::Retry() : HTTPRetryDecision::Finish();
	});
	REQUIRE(stop_reason == HTTPRetryStopReason::NONE);
	REQUIRE(attempts == 2);
	REQUIRE(quota->Available() == 0);
	refunded_budget.ReportSuccess();
	REQUIRE(quota->Available() == HTTPRetryQuota::RETRY_COST);

	// A run that starts afresh is not marked by an earlier refusal
	HTTPRetryBudget reused_budget(params);
	reused_budget.BindQuota(quota);
	const auto refused = reused_budget.Run([&]() { return HTTPRetryDecision::Retry(); });
	REQUIRE(refused == HTTPRetryStopReason::HOST_QUOTA);
	REQUIRE(reused_budget.Run([&]() { return HTTPRetryDecision::Finish(); }) == HTTPRetryStopReason::NONE);
	REQUIRE(quota->Available() == 0);

	// Transport failures cost more than server errors
	quota->Release(HTTPRetryQuota::RETRY_COST);
	HTTPRetryBudget transient_budget(params);
	transient_budget.BindQuota(quota);
	attempts = 0;
	stop_reason = transient_budget.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Transient();
	});
	REQUIRE(attempts == 1);
	REQUIRE(stop_reason == HTTPRetryStopReason::HOST_QUOTA);
	quota->Release(HTTPRetryQuota::TRANSIENT_RETRY_COST);
	HTTPRetryBudget transient_budget_with_room(params);
	transient_budget_with_room.BindQuota(quota);
	attempts = 0;
	transient_budget_with_room.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Transient();
	});
	REQUIRE(attempts == 2);
	REQUIRE(quota->Available() == HTTPRetryQuota::RETRY_COST);

	// A request that succeeded without retrying refunds a single token
	HTTPRetryBudget clean_budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
	clean_budget.BindQuota(quota);
	clean_budget.ReportSuccess();
	REQUIRE(quota->Available() == HTTPRetryQuota::RETRY_COST + HTTPRetryQuota::NO_RETRY_REFUND);

	// Throttled retries beyond http_retries are still charged
	params.retries = 1;
	HTTPRetryBudget throttled_budget(params);
	throttled_budget.BindQuota(quota);
	attempts = 0;
	throttled_budget.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Throttled("0");
	});
	REQUIRE(attempts == 2);
	REQUIRE(throttled_budget.ThrottledRetries() == 1);
	REQUIRE(quota->Available() == HTTPRetryQuota::NO_RETRY_REFUND);
}

TEST_CASE("HTTP retry quota is not drained by requests that get through after being throttled", "[http]") {
	HTTPUtil http_util;
	HTTPParams params(http_util);
	params.retry_wait_ms = 0;
	auto quota = make_shared_ptr<HTTPRetryQuota>();
	// start below the capacity, so that a refund beyond what was charged would show
	REQUIRE(quota->TryAcquire(100));
	const auto available = HTTPRetryQuota::INITIAL_CAPACITY - 100;

	// as for a glob over many objects of a host that throttles each object twice (duckdb/duckdb#6153)
	for (idx_t object = 0; object < 1000; object++) {
		HTTPRetryBudget budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
		budget.BindQuota(quota);
		idx_t attempts = 0;
		const auto stop_reason = budget.Run([&]() {
			attempts++;
			return attempts <= 2 ? HTTPRetryDecision::Throttled("0") : HTTPRetryDecision::Finish();
		});
		REQUIRE(attempts == 3);
		REQUIRE(stop_reason == HTTPRetryStopReason::NONE);
		budget.ReportSuccess();
	}
	REQUIRE(quota->Available() == available);

	// a server error before the throttle is not refunded, as for an operation that retried server errors only
	HTTPRetryBudget error_then_throttle(params, HTTPRetryOutcomeOwner::COORDINATOR);
	error_then_throttle.BindQuota(quota);
	idx_t attempts = 0;
	error_then_throttle.Run([&]() {
		attempts++;
		if (attempts == 1) {
			return HTTPRetryDecision::Retry();
		}
		return attempts == 2 ? HTTPRetryDecision::Throttled("0") : HTTPRetryDecision::Finish();
	});
	error_then_throttle.ReportSuccess();
	REQUIRE(quota->Available() == available - HTTPRetryQuota::RETRY_COST);

	// throttles before a server error are refunded with it
	HTTPRetryBudget throttle_then_error(params, HTTPRetryOutcomeOwner::COORDINATOR);
	throttle_then_error.BindQuota(quota);
	attempts = 0;
	throttle_then_error.Run([&]() {
		attempts++;
		if (attempts <= 2) {
			return HTTPRetryDecision::Throttled("0");
		}
		return attempts == 3 ? HTTPRetryDecision::Retry() : HTTPRetryDecision::Finish();
	});
	throttle_then_error.ReportSuccess();
	REQUIRE(quota->Available() == available - HTTPRetryQuota::RETRY_COST);

	// a request that keeps being throttled is not refunded, so the quota still stops a host that never lets one through
	HTTPRetryBudget throttled(params, HTTPRetryOutcomeOwner::COORDINATOR);
	throttled.BindQuota(quota);
	throttled.Run([&]() { return HTTPRetryDecision::Throttled("0"); });
	throttled.ReportFailure();
	REQUIRE(quota->Available() == available - HTTPRetryQuota::RETRY_COST -
	                                  static_cast<int64_t>(throttled.RetriesUsed()) * HTTPRetryQuota::RETRY_COST);

	// a failure after throttles refunds nothing, and a later clean run of the same budget refunds a single token
	const auto before_failure = quota->Available();
	HTTPRetryBudget failed(params, HTTPRetryOutcomeOwner::COORDINATOR);
	failed.BindQuota(quota);
	attempts = 0;
	failed.Run([&]() {
		attempts++;
		return attempts <= 2 ? HTTPRetryDecision::Throttled("0") : HTTPRetryDecision::Failure();
	});
	REQUIRE(quota->Available() == before_failure - 2 * HTTPRetryQuota::RETRY_COST);
	failed.Run([&]() { return HTTPRetryDecision::Success(); });
	REQUIRE(quota->Available() == before_failure - 2 * HTTPRetryQuota::RETRY_COST + HTTPRetryQuota::NO_RETRY_REFUND);

	// throttles charged to another host are refunded to that host
	auto other_quota = make_shared_ptr<HTTPRetryQuota>();
	HTTPRetryBudget redirected(params, HTTPRetryOutcomeOwner::COORDINATOR);
	redirected.BindQuota(other_quota);
	attempts = 0;
	redirected.Run([&]() {
		attempts++;
		if (attempts == 2) {
			redirected.BindQuota(quota);
		}
		return attempts <= 2 ? HTTPRetryDecision::Throttled("0") : HTTPRetryDecision::Finish();
	});
	redirected.ReportSuccess();
	REQUIRE(other_quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);
}

TEST_CASE("HTTP retry budget charges the host of the request being retried", "[http]") {
	HTTPUtil http_util;
	HTTPParams params(http_util);
	params.retries = 10;
	params.retry_wait_ms = 0;
	auto first_host = make_shared_ptr<HTTPRetryQuota>();
	auto second_host = make_shared_ptr<HTTPRetryQuota>();

	// One operation: a request to the first host is retried once, then a redirect sends it to the second host,
	// where it is retried once more and succeeds
	HTTPRetryBudget budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
	budget.BindQuota(first_host);
	idx_t attempts = 0;
	budget.Run([&]() {
		attempts++;
		return attempts == 1 ? HTTPRetryDecision::Retry() : HTTPRetryDecision::Finish();
	});
	REQUIRE(first_host->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
	REQUIRE(second_host->Available() == HTTPRetryQuota::INITIAL_CAPACITY);

	budget.BindQuota(second_host);
	attempts = 0;
	budget.Run([&]() {
		attempts++;
		return attempts == 1 ? HTTPRetryDecision::Retry() : HTTPRetryDecision::Finish();
	});
	REQUIRE(first_host->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
	REQUIRE(second_host->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);

	// The success refunds the host that was charged for the last retry
	budget.ReportSuccess();
	REQUIRE(first_host->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
	REQUIRE(second_host->Available() == HTTPRetryQuota::INITIAL_CAPACITY);
}

TEST_CASE("HTTP retry budget grants extra throttled retries unless retries are off", "[http]") {
	HTTPUtil http_util;
	HTTPParams params(http_util);
	params.retry_wait_ms = 0;

	params.retries = 1;
	HTTPRetryBudget budget(params);
	idx_t attempts = 0;
	const auto stop_reason = budget.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Throttled();
	});
	REQUIRE(stop_reason == HTTPRetryStopReason::RETRY_LIMIT);
	REQUIRE(attempts == 1 + 1 + HTTPRetryBudget::THROTTLE_EXTRA_RETRIES);
	REQUIRE(budget.ThrottledRetries() == 1 + HTTPRetryBudget::THROTTLE_EXTRA_RETRIES);
	// Every attempt stayed within what the budget announces as its maximum
	REQUIRE(attempts == budget.MaxAttempts());

	params.retries = 0;
	HTTPRetryBudget no_retries(params);
	attempts = 0;
	const auto disabled = no_retries.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Throttled();
	});
	REQUIRE(disabled == HTTPRetryStopReason::RETRY_LIMIT);
	REQUIRE(attempts == 1);
	REQUIRE(no_retries.MaxAttempts() == 1);
}

TEST_CASE("HTTP retry budget numbers every send of the operation", "[http]") {
	HTTPUtil http_util;
	HTTPParams params(http_util);
	params.retries = 3;
	params.retry_wait_ms = 0;
	HTTPRetryBudget budget(params);
	REQUIRE(budget.MaxAttempts() == 1 + 3 + HTTPRetryBudget::THROTTLE_EXTRA_RETRIES);
	// Two sends in one inner loop, a corrected re-send without a retry in between, then one more
	REQUIRE(budget.BeginAttempt() == 1);
	REQUIRE(budget.Corrections() == 0);
	REQUIRE(budget.BeginAttempt() == 2);
	REQUIRE(budget.BeginAttempt() == 3);
	REQUIRE(budget.RetriesUsed() == 0);
	// Sends that consumed no retry are corrections and widen the advertised bound, so attempt <= max always holds
	REQUIRE(budget.Corrections() == 2);
	REQUIRE(budget.MaxAttempts() == 1 + 3 + HTTPRetryBudget::THROTTLE_EXTRA_RETRIES + 2);
	budget.Run([&]() { return HTTPRetryDecision::Finish(); });
	REQUIRE(budget.BeginAttempt() == 4);
	REQUIRE(budget.Corrections() == 3);
}

namespace {

//! Error documents inspected by the operation coordinator.
class ErrorDocumentRetryPolicy {
public:
	//! Error code of an S3-style error document, with or without a namespace prefix or CDATA section.
	static string ErrorCode(const string &body) {
		auto code_begin = body.find("Code>");
		if (code_begin == string::npos) {
			return string();
		}
		code_begin += 5;
		auto code_end = body.find("</", code_begin);
		if (code_end == string::npos) {
			return string();
		}
		auto code = body.substr(code_begin, code_end - code_begin);
		if (StringUtil::StartsWith(code, "<![CDATA[") && StringUtil::EndsWith(code, "]]>")) {
			code = code.substr(9, code.size() - 12);
		}
		return code;
	}
};

unique_ptr<HTTPResponse> MakeResponse(HTTPStatusCode status, const string &body = string()) {
	auto response = make_uniq<HTTPResponse>(status);
	response->body = body;
	return response;
}

class HTTPFailureTestUtil : public HTTPUtil {
public:
	unique_ptr<HTTPResponse> SendRequest(BaseRequest &, unique_ptr<HTTPClient> &) override {
		return on_request();
	}

	std::function<unique_ptr<HTTPResponse>()> on_request;
};

//! Records the attempt headers a provider would tag every send with.
class AttemptRecordingHTTPUtil : public HTTPFailureTestUtil {
public:
	void PrepareAttempt(BaseRequest &request, idx_t attempt, idx_t max_attempts) override {
		attempts.emplace_back(attempt, max_attempts);
	}

	vector<std::pair<idx_t, idx_t>> attempts;
};

const char *S3_REQUEST_TIMEOUT_BODY = "<Error><Code>RequestTimeout</Code><Message>Your socket connection to the "
                                      "server was not read from or written to within the timeout period.</Message>"
                                      "</Error>";
const char *S3_NAMESPACED_REQUEST_TIMEOUT_BODY =
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><s3:Error xmlns:s3=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
    "<s3:Code><![CDATA[RequestTimeout]]></s3:Code><s3:Message>timed out</s3:Message></s3:Error>";
const char *S3_INVALID_PART_BODY = "<Error><Code>InvalidPart</Code><Message>One or more of the specified parts could "
                                   "not be found.</Message></Error>";
const char *S3_INTERNAL_ERROR_BODY = "<Error><Code>InternalError</Code><Message>We encountered an internal error. "
                                     "Please try again.</Message></Error>";

} // namespace

TEST_CASE("GET automatic retries are request-local and reusable", "[http][http_single_attempt]") {
	AttemptRecordingHTTPUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params);
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	REQUIRE(request.automatic_retries);
	idx_t sends = 0;
	http_util.on_request = [&]() {
		sends++;
		return MakeResponse(HTTPStatusCode::InternalServerError_500);
	};

	for (bool automatic_retries : {true, false, false, true}) {
		request.automatic_retries = automatic_retries;
		http_util.attempts.clear();
		const auto sends_before = sends;
		CHECK_FALSE(http_util.Request(request)->Success());
		CHECK(sends - sends_before == (automatic_retries ? 2 : 1));
		CHECK(request.automatic_retries == automatic_retries);
		CHECK(params.retries == 1);
		const auto max_attempts = automatic_retries ? HTTPRetryBudget(params).MaxAttempts() : 1;
		REQUIRE(http_util.attempts.size() == sends - sends_before);
		CHECK(http_util.attempts.front() == std::pair<idx_t, idx_t>(1, max_attempts));
		CHECK(http_util.attempts.back() == std::pair<idx_t, idx_t>(sends - sends_before, max_attempts));
	}
}

TEST_CASE("Single-attempt GET leaves retries and settlement to its coordinator", "[http][http_single_attempt]") {
	AttemptRecordingHTTPUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	HTTPRetryBudget budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params);
	request.automatic_retries = false;
	request.retry_budget = budget;
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	auto quota = http_util.GetRetryQuota(request.proto_host_port);
	REQUIRE(quota->TryAcquire(HTTPRetryQuota::RETRY_COST));
	const auto available = quota->Available();
	idx_t sends = 0;
	http_util.on_request = [&]() {
		return MakeResponse(++sends == 1 ? HTTPStatusCode::InternalServerError_500 : HTTPStatusCode::OK_200);
	};
	idx_t calls = 0;
	const auto stop_reason = budget.Run([&]() {
		auto response = http_util.Request(request);
		calls++;
		REQUIRE(sends == calls);
		return response->Success() ? HTTPRetryDecision::Finish() : HTTPRetryDecision::Retry();
	});
	CHECK(stop_reason == HTTPRetryStopReason::NONE);
	CHECK(calls == 2);
	REQUIRE(http_util.attempts.size() == 2);
	CHECK(http_util.attempts[0] == std::pair<idx_t, idx_t>(1, budget.MaxAttempts()));
	CHECK(http_util.attempts[1] == std::pair<idx_t, idx_t>(2, budget.MaxAttempts()));
	CHECK(budget.RetriesUsed() == 1);
	CHECK(quota->Available() == available - HTTPRetryQuota::RETRY_COST);
	SECTION("validated success refunds the explicit retry") {
		budget.ReportSuccess();
		CHECK(quota->Available() == available);
	}
	SECTION("a rejected successful HTTP response does not refund") {
		budget.ReportFailure();
		CHECK(quota->Available() == available - HTTPRetryQuota::RETRY_COST);
	}
}

TEST_CASE("HTTP request failures respect the error policy", "[http][http_single_attempt]") {
	const bool use_patch = GENERATE(false, true);
	CAPTURE(use_patch);
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = GENERATE(0, 1);
	params.retry_wait_ms = 0;
	GetRequestInfo get_request("http://retry.example.com/file", HTTPHeaders(), params, nullptr, nullptr);
	PatchRequestInfo patch_request("http://retry.example.com/file", HTTPHeaders(), params, nullptr, 0, "text/plain");
	BaseRequest &request = use_patch ? static_cast<BaseRequest &>(patch_request) : get_request;
	request.automatic_retries = GENERATE(false, true);
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	HTTPStatusCode status;
	bool request_error;
	bool retryable;
	std::tie(status, request_error, retryable) = GENERATE(table<HTTPStatusCode, bool, bool>({
	    {HTTPStatusCode::Unauthorized_401, false, false},
	    {HTTPStatusCode::NotFound_404, false, false},
	    {HTTPStatusCode::ServiceUnavailable_503, false, true},
	    {HTTPStatusCode::TooManyRequests_429, false, true},
	    {HTTPStatusCode::OK_200, true, true},
	    {HTTPStatusCode::Unauthorized_401, true, true},
	    {HTTPStatusCode::NotFound_404, true, true},
	}));
	idx_t attempts = 0;
	http_util.on_request = [&]() {
		attempts++;
		auto response = MakeResponse(status);
		if (request_error) {
			response->request_error = {HTTPRequestErrorType::TIMEOUT, "incomplete response"};
		}
		return response;
	};
	const bool should_retry = request.automatic_retries && !use_patch && retryable;
	auto expected_attempts = should_retry ? 1 + params.retries : 1;
	if (should_retry && !request_error &&
	    (status == HTTPStatusCode::ServiceUnavailable_503 || status == HTTPStatusCode::TooManyRequests_429)) {
		expected_attempts = HTTPRetryBudget(params).MaxAttempts();
	}
	const bool retried = expected_attempts > 1;
	const string retry_note = retried ? " (retry limit reached)" : "";
	if (request.error_policy == HTTPErrorPolicy::RETURN_ERRORS ||
	    (request.error_policy == HTTPErrorPolicy::THROW_REQUEST_ERRORS && !request_error)) {
		auto response = http_util.Request(request);
		REQUIRE(response->status == status);
		REQUIRE(response->HasRequestError() == request_error);
		REQUIRE_FALSE(response->Success());
		CHECK(response->retry_stop_reason ==
		      (should_retry ? HTTPRetryStopReason::RETRY_LIMIT : HTTPRetryStopReason::NONE));
		CHECK(response->GetDiagnostic() ==
		      (request_error ? "TIMEOUT: incomplete response" : HTTPUtil::GetStatusMessage(status)) + retry_note);
		CHECK(response->retry_note == retry_note);
		CHECK(response->reason.empty());
		CHECK(response->GetRequestError().GetMessage() == (request_error ? "incomplete response" : ""));
	} else {
		const auto type = request_error ? ExceptionType::IO : ExceptionType::HTTP;
		const string method = use_patch ? "PATCH" : "GET";
		const auto message = request_error
		                         ? "TIMEOUT: incomplete response" + retry_note + " error for HTTP " + method + " to '" +
		                               request.url + "'"
		                         : StringUtil::Format("Request returned HTTP %d for HTTP %s to '%s'%s",
		                                              static_cast<int32_t>(status), method, request.url, retry_note);
		REQUIRE_THROWS_MATCHES(http_util.Request(request), std::exception,
		                       ExceptionMatches(type, Catch::Equals(message)));
	}
	CHECK(attempts == expected_attempts);
}

TEST_CASE("HTTP retries leave terminal response diagnostics unchanged", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params);
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	const auto final_status = GENERATE(HTTPStatusCode::NotFound_404, HTTPStatusCode::OK_200);
	idx_t attempts = 0;
	http_util.on_request = [&]() {
		return MakeResponse(++attempts == 1 ? HTTPStatusCode::InternalServerError_500 : final_status);
	};
	auto response = http_util.Request(request);
	CHECK(attempts == 2);
	CHECK(response->retry_stop_reason == HTTPRetryStopReason::NONE);
	CHECK(response->retry_note.empty());
	CHECK(response->GetDiagnostic() == (final_status == HTTPStatusCode::OK_200 ? "OK" : "Not Found"));
}

TEST_CASE("A reused HTTP response drops its retry note when the request succeeds", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params);
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	http_util.on_request = []() {
		return MakeResponse(HTTPStatusCode::InternalServerError_500);
	};
	auto response = http_util.Request(request);
	REQUIRE(response->retry_stop_reason == HTTPRetryStopReason::RETRY_LIMIT);
	REQUIRE(response->retry_note == " (retry limit reached)");
	response->status = HTTPStatusCode::OK_200;
	http_util.on_request = [&]() {
		return std::move(response);
	};
	auto recovered = http_util.Request(request);
	CHECK(recovered->Success());
	CHECK(recovered->retry_stop_reason == HTTPRetryStopReason::NONE);
	CHECK(recovered->retry_note.empty());
	CHECK(recovered->GetDiagnostic() == "OK");
}

TEST_CASE("Outer retry exhaustion does not change HTTP response success", "[http]") {
	const bool empty_quota = GENERATE(false, true);
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = GENERATE(0, 1);
	params.retry_wait_ms = 0;
	HTTPRetryBudget budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params, nullptr, nullptr);
	request.retry_budget = budget;
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	idx_t attempts = 0;
	http_util.on_request = [&]() {
		attempts++;
		return MakeResponse(HTTPStatusCode::OK_200, S3_INTERNAL_ERROR_BODY);
	};
	auto quota = http_util.GetRetryQuota(request.proto_host_port);
	REQUIRE(quota->TryAcquire(empty_quota ? HTTPRetryQuota::INITIAL_CAPACITY : 100));
	const auto available = quota->Available();
	const auto stop_reason =
	    empty_quota && params.retries > 0 ? HTTPRetryStopReason::HOST_QUOTA : HTTPRetryStopReason::RETRY_LIMIT;
	unique_ptr<HTTPResponse> response;
	const auto outer_stop = budget.Run([&]() {
		response = http_util.Request(request);
		return ErrorDocumentRetryPolicy::ErrorCode(response->body) == "InternalError" ? HTTPRetryDecision::Retry()
		                                                                              : HTTPRetryDecision::Finish();
	});
	CHECK(outer_stop == stop_reason);
	CHECK(response->Success());
	CHECK(response->status == HTTPStatusCode::OK_200);
	CHECK(response->body == S3_INTERNAL_ERROR_BODY);
	CHECK(response->retry_stop_reason == HTTPRetryStopReason::NONE);
	CHECK_FALSE(response->HasRequestError());
	budget.ReportFailure();
	const auto retries = empty_quota ? 0 : params.retries;
	CHECK(attempts == 1 + retries);
	CHECK(quota->Available() == available - static_cast<int64_t>(retries) * HTTPRetryQuota::RETRY_COST);
}

TEST_CASE("Nested HTTP retry loops retain their own stop reasons", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	HTTPRetryBudget budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
	// The shared budget controls admission, even when the request's parameters disable retries.
	params.retries = 0;
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params, nullptr, nullptr);
	request.retry_budget = budget;
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	const bool retry_in_request = GENERATE(false, true);
	idx_t attempts = 0;
	http_util.on_request = [&]() {
		attempts++;
		return MakeResponse(retry_in_request ? HTTPStatusCode::InternalServerError_500 : HTTPStatusCode::OK_200,
		                    S3_INTERNAL_ERROR_BODY);
	};
	auto quota = http_util.GetRetryQuota(request.proto_host_port);
	unique_ptr<HTTPResponse> response;
	const auto outer_stop = budget.Run([&]() {
		response = http_util.Request(request);
		return retry_in_request ? HTTPRetryDecision::Finish() : HTTPRetryDecision::Retry();
	});
	CHECK(outer_stop == (retry_in_request ? HTTPRetryStopReason::NONE : HTTPRetryStopReason::RETRY_LIMIT));
	const auto request_stop = retry_in_request ? HTTPRetryStopReason::RETRY_LIMIT : HTTPRetryStopReason::NONE;
	CHECK(response->retry_stop_reason == request_stop);
	const string diagnostic = retry_in_request ? "Internal Server Error (retry limit reached)" : "OK";
	CHECK(response->GetDiagnostic() == diagnostic);
	CHECK(response->Success() == !retry_in_request);
	CHECK(attempts == 2);
	CHECK(budget.RetriesUsed() == 1);
	// A new core loop must not attribute the shared budget's preceding retries to its response.
	http_util.on_request = []() {
		return MakeResponse(HTTPStatusCode::InternalServerError_500);
	};
	CHECK(http_util.Request(request)->GetDiagnostic() == "Internal Server Error");
	budget.ReportFailure();
	CHECK(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);

	// A later run of the shared budget must not change the returned response.
	CHECK(budget.Run([]() { return HTTPRetryDecision::Finish(); }) == HTTPRetryStopReason::NONE);
	CHECK(response->retry_stop_reason == request_stop);
	CHECK(response->GetDiagnostic() == diagnostic);
}

TEST_CASE("Reused POST requests own response bodies and preserve input without retrying", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	const uint8_t input[] = {42};
	PostRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params, input, sizeof(input));
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	request.metrics.start_time = timestamp_t(1);
	request.metrics.duration_us = 1;
	request.metrics.time_to_first_byte_seconds = 1;
	request.metrics.response_body_bytes = 1;
	idx_t attempts = 0;
	http_util.on_request = [&]() {
		CHECK_FALSE(request.metrics.start_time);
		CHECK_FALSE(request.metrics.duration_us);
		CHECK_FALSE(request.metrics.time_to_first_byte_seconds);
		CHECK_FALSE(request.metrics.response_body_bytes);
		CHECK(request.buffer_in == input);
		CHECK(request.buffer_in_len == sizeof(input));
		CHECK(request.request_body_length == sizeof(input));
		attempts++;
		auto response = MakeResponse(attempts == 1 ? HTTPStatusCode::InternalServerError_500 : HTTPStatusCode::OK_200,
		                             attempts == 1 ? "retry" : "complete");
		request.metrics.time_to_first_byte_seconds = 0.25;
		request.metrics.response_body_bytes = response->body.size();
		return response;
	};
	unique_ptr<HTTPResponse> failed_response;
	if (request.error_policy == HTTPErrorPolicy::THROW_ALL_ERRORS) {
		REQUIRE_THROWS_MATCHES(http_util.Request(request), std::exception,
		                       ExceptionMatches(ExceptionType::HTTP, Catch::Contains("HTTP 500")));
	} else {
		failed_response = http_util.Request(request);
		CHECK_FALSE(failed_response->Success());
		CHECK(failed_response->body == "retry");
		CHECK(failed_response->retry_stop_reason == HTTPRetryStopReason::NONE);
	}
	CHECK(attempts == 1);
	CHECK(request.metrics.response_body_bytes == 5);
	CHECK_FALSE(request.metrics.start_time);
	CHECK_FALSE(request.metrics.duration_us);

	auto response = http_util.Request(request);
	CHECK(response->Success());
	CHECK(response->url == request.url);
	CHECK(response->retry_stop_reason == HTTPRetryStopReason::NONE);
	CHECK(attempts == 2);
	CHECK(response->body == "complete");
	CHECK(request.metrics.response_body_bytes == response->body.size());
	CHECK_FALSE(request.metrics.start_time);
	CHECK_FALSE(request.metrics.duration_us);
	if (failed_response) {
		CHECK(failed_response->body == "retry");
	}
}

TEST_CASE("Default PUT retries preserve input and reset attempt measurements", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	const uint8_t input[] = {42, 0, 43};
	const string content_type = "application/octet-stream";
	PutRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params, input, sizeof(input), content_type);
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	idx_t attempts = 0;
	http_util.on_request = [&]() {
		CHECK(request.buffer_in == input);
		CHECK(request.buffer_in_len == sizeof(input));
		CHECK(request.request_body_length == sizeof(input));
		CHECK(request.content_type == content_type);
		CHECK_FALSE(request.metrics.start_time);
		CHECK_FALSE(request.metrics.duration_us);
		CHECK_FALSE(request.metrics.time_to_first_byte_seconds);
		CHECK_FALSE(request.metrics.response_body_bytes);
		attempts++;
		request.metrics.time_to_first_byte_seconds = 0.25;
		request.metrics.response_body_bytes = attempts;
		return MakeResponse(attempts == 1 ? HTTPStatusCode::InternalServerError_500 : HTTPStatusCode::OK_200,
		                    attempts == 1 ? "retry" : "complete");
	};
	auto response = http_util.Request(request);
	CHECK(response->Success());
	CHECK(response->body == "complete");
	CHECK(response->url == request.url);
	CHECK(response->retry_stop_reason == HTTPRetryStopReason::NONE);
	CHECK(attempts == 2);
	CHECK(request.metrics.response_body_bytes == 2);
	CHECK_FALSE(request.metrics.start_time);
	CHECK_FALSE(request.metrics.duration_us);
}

TEST_CASE("HTTP preparation failures clear previous attempt metrics", "[http]") {
	class PreparationFailureUtil : public HTTPFailureTestUtil {
	public:
		void PrepareAttempt(BaseRequest &, idx_t, idx_t) override {
			throw IOException("preparation failed");
		}
	};
	PreparationFailureUtil http_util;
	HTTPParams params(http_util);
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params);
	request.metrics.start_time = timestamp_t(1);
	request.metrics.duration_us = 1;
	request.metrics.time_to_first_byte_seconds = 1;
	request.metrics.response_body_bytes = 1;
	idx_t sends = 0;
	http_util.on_request = [&]() {
		sends++;
		return MakeResponse(HTTPStatusCode::OK_200);
	};
	REQUIRE_THROWS_WITH(http_util.Request(request), Catch::Contains("preparation failed"));
	CHECK(sends == 0);
	CHECK_FALSE(request.metrics.start_time);
	CHECK_FALSE(request.metrics.duration_us);
	CHECK_FALSE(request.metrics.time_to_first_byte_seconds);
	CHECK_FALSE(request.metrics.response_body_bytes);
}

TEST_CASE("HTTP retry refusal retains the dispatched attempt metrics", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 0;
	SECTION("Retry limit") {
	}
	SECTION("Host quota") {
		params.retries = 1;
		REQUIRE(http_util.GetRetryQuota("http://retry.example.com")->TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY));
	}
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params);
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	idx_t attempts = 0;
	http_util.on_request = [&]() {
		attempts++;
		request.metrics.start_time = timestamp_t(123);
		request.metrics.duration_us = 456;
		request.metrics.time_to_first_byte_seconds = 0;
		request.metrics.response_body_bytes = 7;
		return MakeResponse(HTTPStatusCode::InternalServerError_500);
	};
	auto response = http_util.Request(request);
	CHECK(attempts == 1);
	CHECK(response->retry_stop_reason ==
	      (params.retries ? HTTPRetryStopReason::HOST_QUOTA : HTTPRetryStopReason::RETRY_LIMIT));
	CHECK(request.metrics.start_time == timestamp_t(123));
	CHECK(request.metrics.duration_us == 456);
	CHECK(request.metrics.time_to_first_byte_seconds == 0);
	CHECK(request.metrics.response_body_bytes == 7);
}

TEST_CASE("HTTP retry classification controls quota admission", "[http]") {
	HTTPStatusCode status;
	bool request_error, throttled;
	std::tie(status, request_error, throttled) = GENERATE(table<HTTPStatusCode, bool, bool>({
	    {HTTPStatusCode::InternalServerError_500, false, false},
	    {HTTPStatusCode::TooManyRequests_429, false, true},
	    {HTTPStatusCode::ServiceUnavailable_503, false, true},
	    {HTTPStatusCode::ServiceUnavailable_503, true, false},
	    {HTTPStatusCode::TooManyRequests_429, true, false},
	}));
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	params.retry_quota_throttled = false;
	HTTPRetryBudget budget(params);
	HeadRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params);
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	request.retry_budget = budget;
	auto quota = http_util.GetRetryQuota(request.proto_host_port);
	// Enough for one ordinary retry, not a transient retry. Throttling may bypass the empty quota.
	REQUIRE(quota->TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST));
	idx_t attempts = 0;
	http_util.on_request = [&]() {
		attempts++;
		auto response = MakeResponse(status);
		if (request_error) {
			response->request_error = {HTTPRequestErrorType::TIMEOUT, "incomplete response"};
		}
		return response;
	};
	auto response = http_util.Request(request);
	CHECK_FALSE(response->Success());
	CHECK(response->HasRequestError() == request_error);
	CHECK(response->retry_stop_reason ==
	      (request_error ? HTTPRetryStopReason::HOST_QUOTA : HTTPRetryStopReason::RETRY_LIMIT));
	CHECK(attempts == (request_error ? 1 : throttled ? budget.MaxAttempts() : 2));
	CHECK(budget.ThrottledRetries() == (throttled ? attempts - 1 : 0));
	CHECK(quota->Available() == (request_error ? HTTPRetryQuota::RETRY_COST : 0));
}

TEST_CASE("Provider exceptions stop HTTP retries", "[http][http_single_attempt]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params, nullptr, nullptr);
	request.automatic_retries = GENERATE(false, true);
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	idx_t attempts = 0;
	http_util.on_request = [&]() -> unique_ptr<HTTPResponse> {
		attempts++;
		throw IOException("terminal error");
	};
	REQUIRE_THROWS_MATCHES(http_util.Request(request), std::exception,
	                       ExceptionMatches(ExceptionType::IO, Catch::Contains("terminal error")));
	CHECK(attempts == 1);
}

TEST_CASE("HTTP delivery buffering is response-local and preserves callbacks", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params);
	bool buffer_in_headers = false;
	bool default_buffering = false;
	auto buffer_action = HTTPResponseAction::BUFFER;
	SECTION("Header BUFFER bypasses the content callback") {
		buffer_in_headers = true;
	}
	SECTION("Content BUFFER retains the current and later chunks only") {
	}
	SECTION("Header BUFFER_BOUNDED consumes excess bytes without stopping") {
		buffer_in_headers = true;
		buffer_action = HTTPResponseAction::BUFFER_BOUNDED;
	}
	SECTION("Content BUFFER_BOUNDED caps across chunks without recovering the streamed prefix") {
		buffer_action = HTTPResponseAction::BUFFER_BOUNDED;
	}
	SECTION("CONTINUE without a content callback retains the full body") {
		default_buffering = true;
	}
	const string current(32768, 'c');
	const string later(32768, 'l');
	const string excess(17, 'x');
	const string full_body = "prefix" + current + later + excess;
	idx_t attempts = 0;
	idx_t header_calls = 0;
	idx_t body_calls = 0;
	bool select_buffer = false;
	string streamed;
	optional_ptr<const HTTPResponse> delivered_response;
	request.response_headers_handler = [&](const HTTPResponse &response) {
		header_calls++;
		delivered_response = response;
		CHECK(response.body.empty());
		CHECK_FALSE(response.body_truncated);
		return select_buffer && buffer_in_headers ? buffer_action : HTTPResponseAction::CONTINUE;
	};
	request.response_content_handler = [&](const_data_ptr_t data, idx_t size) {
		body_calls++;
		CHECK(header_calls == attempts);
		if (select_buffer && body_calls == 2) {
			return buffer_action;
		}
		streamed.append(const_char_ptr_cast(data), size);
		return HTTPResponseAction::CONTINUE;
	};
	http_util.on_request = [&]() {
		attempts++;
		select_buffer = !default_buffering && (attempts == 1 || attempts == 3);
		body_calls = 0;
		streamed.clear();
		const auto status = attempts == 1 ? HTTPStatusCode::InternalServerError_500 : HTTPStatusCode::OK_200;
		REQUIRE(request.OnResponseHeaders(MakeResponse(status)));
		REQUIRE(request.OnResponseContent(const_data_ptr_cast("prefix"), 6));
		REQUIRE(request.OnResponseContent(const_data_ptr_cast(current.data()), current.size()));
		CHECK_FALSE(delivered_response->body_truncated);
		REQUIRE(request.OnResponseContent(const_data_ptr_cast(later.data()), later.size()));
		CHECK(delivered_response->body_truncated ==
		      (select_buffer && buffer_in_headers && buffer_action == HTTPResponseAction::BUFFER_BOUNDED));
		REQUIRE(request.OnResponseContent(const_data_ptr_cast(excess.data()), excess.size()));
		if (select_buffer && buffer_action == HTTPResponseAction::BUFFER_BOUNDED) {
			// A later empty chunk must not clear the flag.
			REQUIRE(request.OnResponseContent(const_data_ptr_cast(""), 0));
		}
		auto response = request.FinalizeResponse();
		CHECK(delivered_response.get() == response.get());
		CHECK_FALSE(response->stopped_by_callback);
		CHECK(response->body_truncated == (select_buffer && buffer_action == HTTPResponseAction::BUFFER_BOUNDED));
		if (select_buffer) {
			CHECK(body_calls == (buffer_in_headers ? 0 : 2));
			CHECK(streamed == (buffer_in_headers ? "" : "prefix"));
			const string expected = buffer_in_headers ? full_body : current + later + excess;
			CHECK(response->body ==
			      (buffer_action == HTTPResponseAction::BUFFER_BOUNDED ? expected.substr(0, 65536) : expected));
		} else if (default_buffering) {
			CHECK(body_calls == 0);
			CHECK(response->body == full_body);
		} else {
			CHECK(body_calls == 4);
			CHECK(streamed == full_body);
			CHECK(response->body.empty());
		}
		CHECK_FALSE(response->HasRequestError());
		return response;
	};
	if (default_buffering) {
		request.response_content_handler = nullptr;
	}
	// The retry resumes streaming without replacing either callback.
	CHECK(http_util.Request(request)->Success());
	CHECK(attempts == 2);
	// Reuse first selects buffering again, then resumes streaming on the next request.
	CHECK(http_util.Request(request)->Success());
	CHECK(attempts == 3);
	CHECK(http_util.Request(request)->Success());
	CHECK(attempts == 4);
	CHECK(header_calls == 4);
}

TEST_CASE("HTTP delivery stops retain transport failures and defer callback exceptions",
          "[http][http_single_attempt]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	GetRequestInfo request("http://retry.example.com/file", HTTPHeaders(), params);
	request.automatic_retries = GENERATE(false, true);
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	bool throw_in_callback = false;
	SECTION("Intentional stop preserves an unrelated transport failure") {
	}
	SECTION("Callback exception returns control to the provider before rethrowing") {
		throw_in_callback = true;
	}
	request.response_headers_handler = [&](const HTTPResponse &) {
		if (throw_in_callback) {
			throw IOException("consumer callback failed");
		}
		return HTTPResponseAction::STOP;
	};
	idx_t body_calls = 0;
	request.response_content_handler = [&](const_data_ptr_t, idx_t) {
		body_calls++;
		return HTTPResponseAction::CONTINUE;
	};
	idx_t attempts = 0;
	bool provider_completed = false;
	http_util.on_request = [&]() {
		attempts++;
		CHECK_FALSE(request.OnResponseHeaders(MakeResponse(HTTPStatusCode::ServiceUnavailable_503)));
		CHECK_FALSE(request.OnResponseContent(const_data_ptr_cast("ignored"), 7));
		provider_completed = true;
		return request.FinalizeResponse({HTTPRequestErrorType::TIMEOUT, "independent transport failure"});
	};
	if (throw_in_callback) {
		REQUIRE_THROWS_WITH(http_util.Request(request), Catch::Contains("consumer callback failed"));
	} else {
		auto response = http_util.Request(request);
		CHECK(response->status == HTTPStatusCode::ServiceUnavailable_503);
		CHECK(response->GetRequestError().GetType() == HTTPRequestErrorType::TIMEOUT);
		CHECK(response->GetRequestError().GetMessage() == "independent transport failure");
		CHECK(response->stopped_by_callback);
		CHECK_FALSE(response->Success());
		CHECK(response->retry_stop_reason == HTTPRetryStopReason::NONE);
	}
	CHECK(provider_completed);
	CHECK(attempts == 1);
	CHECK(body_calls == 0);
}

TEST_CASE("HTTP request failures retain retry-quota diagnostics", "[http][http_single_attempt]") {
	const string url = "http://retry.example.com/file";
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	const bool request_error = GENERATE(false, true);
	GetRequestInfo request(url, HTTPHeaders(), params, nullptr, nullptr);
	request.automatic_retries = GENERATE(false, true);
	idx_t attempts = 0;
	http_util.on_request = [&]() {
		attempts++;
		auto response = MakeResponse(HTTPStatusCode::InternalServerError_500);
		if (request_error) {
			response->request_error = {HTTPRequestErrorType::TIMEOUT, "incomplete response"};
		}
		return response;
	};
	auto quota = http_util.GetRetryQuota(request.proto_host_port);
	REQUIRE(quota->TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY));
	const string retry_note = request.automatic_retries ? " (retry quota for '" + request.proto_host_port +
	                                                          "' exhausted: requests to this host keep failing)"
	                                                    : "";
	const auto message = request_error
	                         ? "TIMEOUT: incomplete response" + retry_note + " error for HTTP GET to '" + url + "'"
	                         : "Request returned HTTP 500 for HTTP GET to '" + url + "'" + retry_note;
	REQUIRE_THROWS_MATCHES(
	    http_util.Request(request), std::exception,
	    ExceptionMatches(request_error ? ExceptionType::IO : ExceptionType::HTTP, Catch::Equals(message)));
	CHECK(attempts == 1);
	CHECK(quota->Available() == 0);

	// A later successful send still reports its outcome to the host quota.
	http_util.on_request = [&]() {
		attempts++;
		return MakeResponse(HTTPStatusCode::OK_200);
	};
	auto success = http_util.Request(request);
	CHECK(success->Success());
	CHECK(success->retry_stop_reason == HTTPRetryStopReason::NONE);
	CHECK(attempts == 2);
	CHECK(quota->Available() == HTTPRetryQuota::NO_RETRY_REFUND);
}

TEST_CASE("HTTP setup failures are terminal", "[http]") {
	const string url = "http://retry.example.com/file";
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	GetRequestInfo request(url, HTTPHeaders(), params, nullptr, nullptr);
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	idx_t attempts = 0;
	http_util.on_request = [&]() {
		attempts++;
		return unique_ptr<HTTPResponse>();
	};
	SECTION("null response") {
		REQUIRE_THROWS_WITH(http_util.Request(request),
		                    Catch::Contains("HTTP provider returned no response") && Catch::Contains("'" + url + "'"));
		CHECK(attempts == 1);
	}
	SECTION("missing client") {
		HTTPUtil no_client_util;
		HTTPParams no_client_params(no_client_util);
		GetRequestInfo no_client_request(url, HTTPHeaders(), no_client_params);
		no_client_request.error_policy = request.error_policy;
		REQUIRE_THROWS_WITH(no_client_util.Request(no_client_request),
		                    Catch::Contains("has no HTTP client") && Catch::Contains("'" + url + "'"));
	}
}

TEST_CASE("Core does not retry service errors behind a final HTTP status", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPHeaders headers;
	const string url = "http://bucket.s3.amazonaws.com/key";

	// Core alone judges by status: a 400 is final whatever its body says
	HTTPResponse timeout(HTTPStatusCode::BadRequest_400);
	timeout.body = S3_REQUEST_TIMEOUT_BODY;
	REQUIRE_FALSE(timeout.ShouldRetry());
	REQUIRE_FALSE(HTTPUtil::IsRetryableStatus(HTTPStatusCode::BadRequest_400));

	auto run_sends = [&](const string &body) {
		HTTPParams params(http_util);
		params.retries = 2;
		params.retry_wait_ms = 0;
		GetRequestInfo request(
		    url, headers, params, [](const HTTPResponse &) { return HTTPResponseAction::CONTINUE; },
		    [](const_data_ptr_t, idx_t) { return HTTPResponseAction::CONTINUE; });
		request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
		idx_t sends = 0;
		http_util.on_request = [&]() {
			sends++;
			return MakeResponse(HTTPStatusCode::BadRequest_400, body);
		};
		auto response = http_util.Request(request);
		REQUIRE_FALSE(response->Success());
		REQUIRE(response->body == body);
		REQUIRE(response->retry_stop_reason == HTTPRetryStopReason::NONE);
		return sends;
	};

	REQUIRE(run_sends(S3_REQUEST_TIMEOUT_BODY) == 1);
	REQUIRE(run_sends(S3_NAMESPACED_REQUEST_TIMEOUT_BODY) == 1);
	REQUIRE(run_sends(S3_INVALID_PART_BODY) == 1);
}

TEST_CASE("The coordinator's explicit outcome settles the host quota", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 3;
	params.retry_wait_ms = 0;
	HTTPHeaders headers;
	const string url = "http://bucket.s3.amazonaws.com/key?uploadId=1";
	auto quota = http_util.GetRetryQuota("http://bucket.s3.amazonaws.com");
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);

	// The provider's loop is the operation's coordinator, as the S3 multipart completion is: core's request loop
	// shares its budget, judges statuses and returns Finish(); the coordinator inspects the body and decides.
	// `script` lists the responses of one operation: {status, body}; the last entry repeats.
	using Script = vector<std::pair<HTTPStatusCode, const char *>>;
	auto run_operation = [&](const Script &script, bool explicit_protocol) {
		// A coordinator owns the outcome from the start; a loop without the protocol leaves it to the status
		HTTPRetryBudget budget(params,
		                       explicit_protocol ? HTTPRetryOutcomeOwner::COORDINATOR : HTTPRetryOutcomeOwner::STATUS);
		idx_t sends = 0;
		unique_ptr<HTTPResponse> last;
		budget.Run([&]() {
			PostRequestInfo request(url, headers, params, nullptr, 0);
			request.retry_budget = budget;
			request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
			http_util.on_request = [&]() {
				auto &scripted = script[MinValue<idx_t>(sends, script.size() - 1)];
				sends++;
				return MakeResponse(scripted.first, scripted.second);
			};
			last = http_util.Request(request);
			if (!explicit_protocol) {
				// A loop that has not adopted the protocol: stop or retry, never judge
				return last->Success() ? HTTPRetryDecision::Finish() : HTTPRetryDecision::Retry();
			}
			// The coordinator owns the POST's replay safety, which core cannot assume: it retries the server errors
			// core left alone and the retryable error codes it reads from the body
			auto code = ErrorDocumentRetryPolicy::ErrorCode(last->body);
			if ((!last->Success() && HTTPUtil::IsRetryableStatus(last->status)) || code == "InternalError" ||
			    code == "RequestTimeout") {
				return HTTPRetryDecision::Retry();
			}
			if (!last->Success() || !code.empty()) {
				// A final status, or an error document behind HTTP 200: the operation failed for good
				return HTTPRetryDecision::Failure();
			}
			return HTTPRetryDecision::Success();
		});
		return sends;
	};
	const Script server_error_then_invalid_part {{HTTPStatusCode::InternalServerError_500, ""},
	                                             {HTTPStatusCode::OK_200, S3_INVALID_PART_BODY}};
	const Script timeout_then_ok {{HTTPStatusCode::BadRequest_400, S3_NAMESPACED_REQUEST_TIMEOUT_BODY},
	                              {HTTPStatusCode::OK_200, "<CompleteMultipartUploadResult/>"}};
	const Script ok {{HTTPStatusCode::OK_200, "<CompleteMultipartUploadResult/>"}};
	const Script internal_errors {{HTTPStatusCode::OK_200, S3_INTERNAL_ERROR_BODY}};

	// HTTP 500, then HTTP 200 with an InvalidPart error document: the coordinator retried the 500, core's loop saw
	// a 2xx and recorded a success, the coordinator rejects the body. The retry stays charged.
	REQUIRE(run_operation(server_error_then_invalid_part, true) == 2);
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
	// A host that keeps doing this runs out of quota: 1000 such operations make 100 retries, then one send each
	for (idx_t i = 1; i < 1000; i++) {
		run_operation(server_error_then_invalid_part, true);
	}
	REQUIRE(quota->Available() == 0);
	REQUIRE(run_operation(server_error_then_invalid_part, true) == 1);

	// The coordinator retries a 400 RequestTimeout (namespaced, CDATA), the validated success refunds it
	quota->Release(HTTPRetryQuota::INITIAL_CAPACITY);
	REQUIRE(run_operation(timeout_then_ok, true) == 2);
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);
	// A retryable error document behind HTTP 200 (InternalError) is the coordinator's own retry: core's loop saw a
	// 2xx each time, the coordinator keeps retrying until the budget is spent, and nothing is refunded
	quota->Release(HTTPRetryQuota::INITIAL_CAPACITY);
	REQUIRE(run_operation(internal_errors, true) == 1 + 3);
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - 3 * HTTPRetryQuota::RETRY_COST);

	// A first send that succeeds refunds the single token of a request that never retried
	quota->Release(HTTPRetryQuota::INITIAL_CAPACITY);
	REQUIRE(quota->TryAcquire(HTTPRetryQuota::NO_RETRY_REFUND));
	REQUIRE(run_operation(ok, true) == 1);
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);

	// Compatibility: a status-owned budget whose loop only returns Finish() leaves the judgement to the status core
	// recorded, so the 2xx that carried the error document refunds the retry. That is the pre-protocol behaviour a
	// provider keeps until it owns the outcome.
	REQUIRE(quota->TryAcquire(HTTPRetryQuota::RETRY_COST));
	REQUIRE(run_operation(server_error_then_invalid_part, false) == 2);
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
}

TEST_CASE("An explicit outcome is settled once", "[http]") {
	HTTPUtil http_util;
	HTTPParams params(http_util);
	params.retries = 3;
	params.retry_wait_ms = 0;
	auto quota = make_shared_ptr<HTTPRetryQuota>();

	// A coordinator that validates after its Run reports the outcome itself
	HTTPRetryBudget budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
	budget.BindQuota(quota);
	idx_t attempts = 0;
	budget.Run([&]() {
		attempts++;
		return attempts == 1 ? HTTPRetryDecision::Retry() : HTTPRetryDecision::Finish();
	});
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
	budget.ReportSuccess();
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);
	// Reporting again, either way, changes nothing
	budget.ReportSuccess();
	budget.ReportFailure();
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);

	// A failure reported after the loop keeps the retry charged, and a later success does not refund it
	HTTPRetryBudget failed(params, HTTPRetryOutcomeOwner::COORDINATOR);
	failed.BindQuota(quota);
	attempts = 0;
	failed.Run([&]() {
		attempts++;
		return attempts == 1 ? HTTPRetryDecision::Retry() : HTTPRetryDecision::Finish();
	});
	failed.ReportFailure();
	failed.ReportSuccess();
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);

	// A Success decision inside the loop is the same report
	quota->Release(HTTPRetryQuota::INITIAL_CAPACITY);
	HTTPRetryBudget decided(params, HTTPRetryOutcomeOwner::COORDINATOR);
	decided.BindQuota(quota);
	attempts = 0;
	decided.Run([&]() {
		attempts++;
		return attempts == 1 ? HTTPRetryDecision::Retry() : HTTPRetryDecision::Success();
	});
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);
	decided.ReportFailure();
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);

	// Deciding or reporting an outcome is the coordinator's: a status-owned budget refuses it
	HTTPRetryBudget status_owned(params);
	status_owned.BindQuota(quota);
#ifndef DUCKDB_CRASH_ON_ASSERT
	// an InternalException aborts the process when DUCKDB_CRASH_ON_ASSERT is set
	REQUIRE_THROWS_WITH(status_owned.ReportSuccess(), Catch::Contains("is the coordinator's decision"));
	REQUIRE_THROWS_WITH(status_owned.ReportFailure(), Catch::Contains("is the coordinator's decision"));
	REQUIRE_THROWS_WITH(status_owned.Run([&]() { return HTTPRetryDecision::Success(); }),
	                    Catch::Contains("is the coordinator's decision"));
	REQUIRE_THROWS_WITH(status_owned.Run([&]() { return HTTPRetryDecision::Failure(); }),
	                    Catch::Contains("is the coordinator's decision"));
#endif
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);
}

TEST_CASE("A coordinator that validates after its loop owns the settlement", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 3;
	params.retry_wait_ms = 0;
	HTTPHeaders headers;
	const string url = "http://bucket.s3.amazonaws.com/key?uploadId=1";
	auto quota = http_util.GetRetryQuota("http://bucket.s3.amazonaws.com");
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);

	// The coordinator retries server errors inside its loop and returns Finish() for everything else: the operation's
	// handler validates the response after the loop, as the multipart completion parses its document, and reports.
	// Core's nested request loop records what each status says along the way; that record must not settle anything.
	using Script = vector<std::pair<HTTPStatusCode, const char *>>;
	const Script server_error_then_invalid_part {{HTTPStatusCode::InternalServerError_500, ""},
	                                             {HTTPStatusCode::OK_200, S3_INVALID_PART_BODY}};
	unique_ptr<HTTPResponse> last;
	auto stop_reason = HTTPRetryStopReason::NONE;
	auto run_loop = [&](HTTPRetryBudget &budget, const Script &script) {
		idx_t sends = 0;
		stop_reason = budget.Run([&]() {
			PostRequestInfo request(url, headers, params, nullptr, 0);
			request.retry_budget = budget;
			request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
			http_util.on_request = [&]() {
				auto &scripted = script[MinValue<idx_t>(sends, script.size() - 1)];
				sends++;
				return MakeResponse(scripted.first, scripted.second);
			};
			last = http_util.Request(request);
			if (!last->Success() && HTTPUtil::IsRetryableStatus(last->status)) {
				return HTTPRetryDecision::Retry();
			}
			return HTTPRetryDecision::Finish();
		});
		return sends;
	};

	// HTTP 500, then HTTP 200 carrying InvalidPart: core recorded a success for the 2xx and the loop stopped with
	// Finish(); the handler rejects the body and reports the failure, so the retry stays charged
	HTTPRetryBudget rejected(params, HTTPRetryOutcomeOwner::COORDINATOR);
	REQUIRE(run_loop(rejected, server_error_then_invalid_part) == 2);
	REQUIRE(last->Success());
	REQUIRE(ErrorDocumentRetryPolicy::ErrorCode(last->body) == "InvalidPart");
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
	rejected.ReportFailure();
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
	// ... and a success reported after that changes nothing
	rejected.ReportSuccess();
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
	// A host that keeps doing this runs out of quota: 100 such operations make 100 retries, then one send each
	for (idx_t i = 1; i < HTTPRetryQuota::INITIAL_CAPACITY / HTTPRetryQuota::RETRY_COST; i++) {
		HTTPRetryBudget budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
		REQUIRE(run_loop(budget, server_error_then_invalid_part) == 2);
		budget.ReportFailure();
	}
	REQUIRE(quota->Available() == 0);
	HTTPRetryBudget refused(params, HTTPRetryOutcomeOwner::COORDINATOR);
	REQUIRE(run_loop(refused, server_error_then_invalid_part) == 1);
	REQUIRE(stop_reason == HTTPRetryStopReason::HOST_QUOTA);
	refused.ReportFailure();
	REQUIRE(quota->Available() == 0);

	// Only the handler's validated success refunds: the same responses, accepted by the handler
	quota->Release(HTTPRetryQuota::INITIAL_CAPACITY);
	HTTPRetryBudget accepted(params, HTTPRetryOutcomeOwner::COORDINATOR);
	REQUIRE(run_loop(accepted, server_error_then_invalid_part) == 2);
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
	accepted.ReportSuccess();
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);

	// An operation whose handler could not read the response (an unknown outcome) never reports: it stays charged
	{
		HTTPRetryBudget unknown(params, HTTPRetryOutcomeOwner::COORDINATOR);
		REQUIRE(run_loop(unknown, server_error_then_invalid_part) == 2);
	}
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);

	// The status-owned budget of the same loop is settled by the 2xx the moment the loop stops, and nobody can
	// report on it afterwards: that is what a coordinator must not leave to core
	quota->Release(HTTPRetryQuota::INITIAL_CAPACITY);
	HTTPRetryBudget status_owned(params);
	REQUIRE(run_loop(status_owned, server_error_then_invalid_part) == 2);
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);
#ifndef DUCKDB_CRASH_ON_ASSERT
	// an InternalException aborts the process when DUCKDB_CRASH_ON_ASSERT is set
	REQUIRE_THROWS_WITH(status_owned.ReportFailure(), Catch::Contains("is the coordinator's decision"));
#endif
}

TEST_CASE("Corrected re-sends are bounded and stay within the advertised attempt bound", "[http]") {
	AttemptRecordingHTTPUtil http_util;
	HTTPParams params(http_util);
	params.retry_wait_ms = 0;
	HTTPHeaders headers;
	const string url = "http://bucket.s3.amazonaws.com/key";
	auto quota = http_util.GetRetryQuota("http://bucket.s3.amazonaws.com");

	// A credential correction (a re-send that consumes no retry) followed by a throttling server
	auto run_operation = [&](idx_t corrections) {
		http_util.attempts.clear();
		HTTPRetryBudget budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
		idx_t corrected = 0;
		return budget.Run([&]() {
			HeadRequestInfo request(url, headers, params);
			request.retry_budget = budget;
			request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
			http_util.on_request = [&]() {
				return MakeResponse(corrected < corrections ? HTTPStatusCode::Forbidden_403
				                                            : HTTPStatusCode::ServiceUnavailable_503);
			};
			auto response = http_util.Request(request);
			if (response->status == HTTPStatusCode::Forbidden_403) {
				CHECK(response->GetDiagnostic() == "Forbidden");
				corrected++;
				return HTTPRetryDecision::Correction();
			}
			if (params.retries == 0) {
				CHECK(response->GetDiagnostic() == "Service Unavailable");
			}
			return HTTPRetryDecision::Failure();
		});
	};

	params.retries = 3;
	REQUIRE(run_operation(1) == HTTPRetryStopReason::NONE);
	const auto base_max = 1 + 3 + HTTPRetryBudget::THROTTLE_EXTRA_RETRIES;
	// The correction, then the first throttled send and every throttled retry: attempt=10; max=10 at the end
	REQUIRE(http_util.attempts.size() == base_max + 1);
	REQUIRE(http_util.attempts.front() == std::pair<idx_t, idx_t>(1, base_max));
	for (auto &entry : http_util.attempts) {
		REQUIRE(entry.first <= entry.second);
	}
	REQUIRE(http_util.attempts.back() == std::pair<idx_t, idx_t>(base_max + 1, base_max + 1));
	// The throttled retries were charged and the failure refunded nothing
	REQUIRE(quota->Available() ==
	        HTTPRetryQuota::INITIAL_CAPACITY - static_cast<int64_t>(base_max - 1) * HTTPRetryQuota::RETRY_COST);

	// With retries switched off the corrected re-send is the second and last attempt
	params.retries = 0;
	REQUIRE(run_operation(1) == HTTPRetryStopReason::NONE);
	REQUIRE(http_util.attempts.size() == 2);
	REQUIRE(http_util.attempts[0] == std::pair<idx_t, idx_t>(1, 1));
	REQUIRE(http_util.attempts[1] == std::pair<idx_t, idx_t>(2, 2));

	// A coordinator that keeps correcting is stopped after MAX_CORRECTIONS re-sends, with the last response
	quota->Release(HTTPRetryQuota::INITIAL_CAPACITY);
	REQUIRE(run_operation(1000) == HTTPRetryStopReason::CORRECTION_LIMIT);
	REQUIRE(http_util.attempts.size() == 1 + HTTPRetryBudget::MAX_CORRECTIONS);
	for (auto &entry : http_util.attempts) {
		REQUIRE(entry.first <= entry.second);
	}
	REQUIRE(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);
}

TEST_CASE("A returned transport error carries the quota exhaustion note where GetDiagnostic reads it", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 10;
	params.retry_wait_ms = 0;
	HTTPHeaders headers;
	HeadRequestInfo request("http://flaky.example.com/file", headers, params);
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	auto quota = http_util.GetRetryQuota("http://flaky.example.com");
	// Room for exactly one transport-failure retry
	REQUIRE(quota->TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::TRANSIENT_RETRY_COST));
	const string message = GENERATE("Connection reset by peer",
	                                R"({"exception_type":"IO","exception_message":"Connection reset by peer"})");

	idx_t sends = 0;
	http_util.on_request = [&]() {
		sends++;
		auto failed = make_uniq<HTTPResponse>(HTTPStatusCode::INVALID);
		failed->request_error = {HTTPRequestErrorType::TRANSPORT, message};
		return failed;
	};
	auto response = http_util.Request(request);
	REQUIRE(sends == 2);
	REQUIRE_FALSE(response->Success());
	REQUIRE(response->HasRequestError());
	REQUIRE(response->GetRequestError().GetType() == HTTPRequestErrorType::TRANSPORT);
	REQUIRE(response->GetRequestError().GetMessage() == message);
	REQUIRE(response->retry_stop_reason == HTTPRetryStopReason::HOST_QUOTA);
	const string quota_note =
	    " (retry quota for 'http://flaky.example.com' exhausted: requests to this host keep failing)";
	REQUIRE(response->retry_note == quota_note);
	REQUIRE(response->GetDiagnostic() == "TRANSPORT: " + message + quota_note);
	REQUIRE(quota->Available() == 0);
}

TEST_CASE("A received HTTP error retains its details when the retry quota is exhausted", "[http]") {
	HTTPFailureTestUtil http_util;
	HTTPParams params(http_util);
	params.retries = 10;
	params.retry_wait_ms = 0;
	HTTPHeaders headers;
	HeadRequestInfo request("http://throttled.example.com/file", headers, params);
	request.error_policy = GENERATE(HTTPErrorPolicy::RETURN_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS);
	auto quota = http_util.GetRetryQuota("http://throttled.example.com");
	HTTPResponse throttled(HTTPStatusCode::TooManyRequests_429);
	throttled.reason = "Too Many Requests";
	throttled.headers.InsertIfAbsent("ETag", "W/\"bf-0ojpck62M0d8\"");
	throttled.body = "Request rate exceeded";

	// Room for exactly one throttled retry
	REQUIRE(quota->TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST));
	idx_t sends = 0;
	http_util.on_request = [&]() {
		sends++;
		return make_uniq<HTTPResponse>(throttled);
	};
	auto response = http_util.Request(request);
	REQUIRE(sends == 2);
	REQUIRE_FALSE(response->Success());
	REQUIRE_FALSE(response->HasRequestError());
	REQUIRE(response->status == HTTPStatusCode::TooManyRequests_429);
	REQUIRE(response->retry_stop_reason == HTTPRetryStopReason::HOST_QUOTA);
	REQUIRE(response->GetHeaderValue("ETag") == "W/\"bf-0ojpck62M0d8\"");
	REQUIRE(response->body == throttled.body);
	REQUIRE(response->reason == "Too Many Requests");
	REQUIRE(response->GetDiagnostic() ==
	        "Too Many Requests (retry quota for 'http://throttled.example.com' exhausted: requests "
	        "to this host keep failing)");
	REQUIRE(quota->Available() == 0);
}

TEST_CASE("HTTPUtil hands out one retry quota per host and forgets the quietest", "[http]") {
	HTTPUtil http_util;
	auto first = http_util.GetRetryQuota("https://a.example.com");
	auto second = http_util.GetRetryQuota("https://b.example.com");
	REQUIRE(first != second);
	REQUIRE(first == http_util.GetRetryQuota("https://a.example.com"));

	// Make the first host the one that was used least recently
	REQUIRE(first->TryAcquire(HTTPRetryQuota::RETRY_COST, TimePoint::GetTickMs() - 1000));
	for (idx_t i = 0; i < HTTPUtil::MAX_RETRY_QUOTAS - 2; i++) {
		http_util.GetRetryQuota(StringUtil::Format("https://host%llu.example.com", i));
	}
	// The map is full: the next new host replaces the first one, which gets a fresh quota on its return
	auto newcomer = http_util.GetRetryQuota("https://c.example.com");
	REQUIRE(newcomer != first);
	REQUIRE(second == http_util.GetRetryQuota("https://b.example.com"));
	auto returned = http_util.GetRetryQuota("https://a.example.com");
	REQUIRE(returned != first);
	REQUIRE(returned->Available() == HTTPRetryQuota::INITIAL_CAPACITY);
	// The budget that still held the evicted quota keeps a valid object
	REQUIRE(first->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);
}

TEST_CASE("An empty quota does not refuse throttled retries when http_retry_quota_throttled is off", "[http]") {
	HTTPUtil http_util;
	HTTPParams params(http_util);
	params.retries = 3;
	params.retry_wait_ms = 0;
	params.retry_quota_throttled = false;
	auto quota = make_shared_ptr<HTTPRetryQuota>();
	// Leave less than one retry's tokens
	REQUIRE(quota->TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY - 3));
	HTTPRetryBudget budget(params, HTTPRetryOutcomeOwner::COORDINATOR);
	budget.BindQuota(quota);
	idx_t attempts = 0;
	auto stop_reason = budget.Run([&]() {
		attempts++;
		return attempts <= 2 ? HTTPRetryDecision::Throttled() : HTTPRetryDecision::Finish();
	});
	REQUIRE(attempts == 3);
	REQUIRE(budget.ThrottledRetries() == 2);
	REQUIRE(stop_reason == HTTPRetryStopReason::NONE);
	// The first retry took the three tokens that were left, the second none
	REQUIRE(quota->Available() == 0);
	// A success refunds what the retries took, not what they would have cost
	budget.ReportSuccess();
	REQUIRE(quota->Available() == 3);

	// The retries stay bounded by http_retries and the throttle extras
	HTTPRetryBudget storm(params);
	storm.BindQuota(quota);
	attempts = 0;
	stop_reason = storm.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Throttled();
	});
	REQUIRE(attempts == 1 + params.retries + HTTPRetryBudget::THROTTLE_EXTRA_RETRIES);
	REQUIRE(stop_reason == HTTPRetryStopReason::RETRY_LIMIT);
	REQUIRE(quota->Available() == 0);

	// Server errors and transport failures are still refused by the empty quota
	HTTPRetryBudget server_error(params, HTTPRetryOutcomeOwner::COORDINATOR);
	server_error.BindQuota(quota);
	attempts = 0;
	stop_reason = server_error.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Retry();
	});
	REQUIRE(attempts == 1);
	REQUIRE(stop_reason == HTTPRetryStopReason::HOST_QUOTA);
	HTTPRetryBudget transport_error(params, HTTPRetryOutcomeOwner::COORDINATOR);
	transport_error.BindQuota(quota);
	attempts = 0;
	stop_reason = transport_error.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Transient();
	});
	REQUIRE(attempts == 1);
	REQUIRE(stop_reason == HTTPRetryStopReason::HOST_QUOTA);

	// By default the empty quota refuses a throttled retry as well
	params.retry_quota_throttled = true;
	HTTPRetryBudget fail_fast(params, HTTPRetryOutcomeOwner::COORDINATOR);
	fail_fast.BindQuota(quota);
	attempts = 0;
	stop_reason = fail_fast.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Throttled();
	});
	REQUIRE(attempts == 1);
	REQUIRE(stop_reason == HTTPRetryStopReason::HOST_QUOTA);
}

TEST_CASE("Throttled HTTP retries back off from http_retry_throttled_wait_ms", "[http]") {
	HTTPUtil http_util;
	HTTPParams params(http_util);
	params.retries = 1;
	params.retry_wait_ms = 0;
	params.retry_throttled_wait_ms = 200;
	HTTPRetryBudget budget(params);
	idx_t attempts = 0;
	const auto start = std::chrono::steady_clock::now();
	budget.Run([&]() {
		attempts++;
		return attempts == 1 ? HTTPRetryDecision::Throttled() : HTTPRetryDecision::Finish();
	});
	const auto elapsed = std::chrono::steady_clock::now() - start;
	REQUIRE(attempts == 2);
#ifndef DUCKDB_NO_THREADS
	// The first throttled retry waits in the upper half of its 200 ms base, although http_retry_wait_ms asks for none
	REQUIRE(elapsed >= std::chrono::milliseconds(100));
#else
	(void)elapsed;
#endif
}

TEST_CASE("HTTP params take the throttled retry settings of the session", "[http]") {
	DuckDB db(nullptr);
	auto params = [](Connection &con) {
		// A provider that replaces the built-in one (httpfs) reads secrets while it initializes the parameters, which
		// takes a transaction
		con.BeginTransaction();
		auto result = HTTPUtil::Get(*con.context->db).InitializeParameters(*con.context, "http://localhost/");
		con.Commit();
		return result;
	};
	Connection con(db);
	auto defaults = params(con);
	REQUIRE(defaults->retry_quota_throttled);
	REQUIRE(defaults->retry_throttled_wait_ms == 0);
	REQUIRE_NO_FAIL(con.Query("SET http_retry_quota_throttled = false"));
	REQUIRE_NO_FAIL(con.Query("SET http_retry_throttled_wait_ms = 1000"));
	auto session = params(con);
	REQUIRE_FALSE(session->retry_quota_throttled);
	REQUIRE(session->retry_throttled_wait_ms == 1000);
	// A plain SET is the session's own: another connection keeps the defaults
	Connection other(db);
	auto other_params = params(other);
	REQUIRE(other_params->retry_quota_throttled);
	REQUIRE(other_params->retry_throttled_wait_ms == 0);
	// A global value reaches every session that has none of its own
	REQUIRE_NO_FAIL(other.Query("SET GLOBAL http_retry_quota_throttled = false"));
	Connection third(db);
	REQUIRE_FALSE(params(third)->retry_quota_throttled);
}
