//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/core_functions/aggregate/algebraic/covar.hpp
//
//
//===----------------------------------------------------------------------===//
// COVAR_POP(y,x)

#pragma once

#include "duckdb/common/operator/add.hpp"
#include "duckdb/function/aggregate_function.hpp"
#include <cmath>

namespace duckdb {

struct CovarState {
	static constexpr const char *STATE_NAMES[] = {"count", "meanx", "meany", "co_moment"};
	using STATE_TYPE = StructStateType<uint64_t, double, double, double>;

	uint64_t count;
	double meanx;
	double meany;
	double co_moment;
};

struct CovarOperation {
	template <class A_TYPE, class B_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const A_TYPE &y, const B_TYPE &x, AggregateBinaryInput &idata) {
		// update running mean and d^2
		const double n = static_cast<double>(++(state.count));

		const double dx = (x - state.meanx);
		const double meanx = std::isfinite(dx) ? (state.meanx + dx / n) : (state.meanx + (x / n - state.meanx / n));

		const double dy = (y - state.meany);
		const double meany = std::isfinite(dy) ? (state.meany + dy / n) : (state.meany + (y / n - state.meany / n));

		//  Schubert and Gertz SSDBM 2018 (4.3)
		const double dy_new = y - meany;
		double co_moment_increment;
		if (std::isfinite(dx) && std::isfinite(dy_new)) {
			co_moment_increment = dx * dy_new;
		} else if (std::isfinite(x) && std::isfinite(state.meanx) && std::isfinite(y) && std::isfinite(meany)) {
			const double half_dx = 0.5 * x - 0.5 * state.meanx;
			const double half_dy = 0.5 * y - 0.5 * meany;
			co_moment_increment = (4.0 * half_dx) * half_dy;
		} else {
			co_moment_increment = dx * dy_new;
		}
		const double C = state.co_moment + co_moment_increment;

		state.meanx = meanx;
		state.meany = meany;
		state.co_moment = C;
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (target.count == 0) {
			target = source;
		} else if (source.count > 0) {
			uint64_t count;
			if (!TryAddOperator::Operation(target.count, source.count, count)) {
				throw OutOfRangeException("Overflow in aggregate state combine");
			}
			const auto target_count = static_cast<double>(target.count);
			const auto source_count = static_cast<double>(source.count);
			const auto total_count = static_cast<double>(count);

			//  Schubert and Gertz SSDBM 2018, equation 21
			const auto deltax = source.meanx - target.meanx;
			const auto deltay = source.meany - target.meany;
			const auto meanx =
			    std::isfinite(deltax)
			        ? std::fma(source_count / total_count, deltax, target.meanx)
			        : ((target_count / total_count) * target.meanx + (source_count / total_count) * source.meanx);
			const auto meany =
			    std::isfinite(deltay)
			        ? std::fma(source_count / total_count, deltay, target.meany)
			        : ((target_count / total_count) * target.meany + (source_count / total_count) * source.meany);
			double combine_increment;
			if (std::isfinite(deltax) && std::isfinite(deltay)) {
				combine_increment = deltax * deltay * source_count * target_count / total_count;
			} else if (std::isfinite(source.meanx) && std::isfinite(target.meanx) && std::isfinite(source.meany) &&
			           std::isfinite(target.meany)) {
				const double half_dx = 0.5 * source.meanx - 0.5 * target.meanx;
				const double half_dy = 0.5 * source.meany - 0.5 * target.meany;
				combine_increment = (4.0 * half_dx * half_dy) * (source_count * target_count / total_count);
			} else {
				combine_increment = deltax * deltay * source_count * target_count / total_count;
			}
			target.co_moment = source.co_moment + target.co_moment + combine_increment;
			target.meanx = meanx;
			target.meany = meany;
			target.count = count;
		}
	}

	static bool IgnoreNull() {
		return true;
	}
};

struct CovarPopOperation : public CovarOperation {
	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (state.count == 0) {
			finalize_data.ReturnNull();
		} else {
			target = state.co_moment / state.count;
		}
	}
};

struct CovarSampOperation : public CovarOperation {
	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (state.count < 2) {
			finalize_data.ReturnNull();
		} else {
			target = state.co_moment / (state.count - 1);
		}
	}
};
} // namespace duckdb
