//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/ref_counted.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/assert.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/unique_ptr.hpp"

#include <limits>
#include <type_traits>

namespace duckdb {

//! Base class of objects that carry their own reference count and are shared through an rc_ptr
class RefCounted {
public:
	RefCounted() noexcept {
	}
	//! A copy starts out unshared
	RefCounted(const RefCounted &) noexcept {
	}
	RefCounted &operator=(const RefCounted &) = delete;
	virtual ~RefCounted() = default;

public:
	inline void Increment() const noexcept {
		if (immortal) {
			return;
		}
		auto previous = ref_count.fetch_add(1, std::memory_order_relaxed);
		D_ASSERT(previous < (std::numeric_limits<uint32_t>::max)());
		(void)previous;
	}
	inline void Decrement() const noexcept {
		if (immortal) {
			return;
		}
		auto previous = ref_count.fetch_sub(1, std::memory_order_release);
		D_ASSERT(previous > 0);
		if (previous == 1) {
			// Synchronize with prior releases before destroying the object.
			(void)ref_count.load(std::memory_order_acquire);
			delete this;
		}
	}
	//! Immortal objects are shared without ref-counting and never freed
	inline bool IsImmortal() const noexcept {
		return immortal;
	}

protected:
	//! Only before the object is shared
	void SetImmortal() noexcept {
		immortal = true;
	}

private:
	mutable atomic<uint32_t> ref_count {0};
	bool immortal = false;
};

//! Shares ownership of a RefCounted object through the reference count the object carries
template <class T>
class rc_ptr { // NOLINT: mimic std casing
public:
	rc_ptr() noexcept : ptr(nullptr) {
	}
	rc_ptr(std::nullptr_t) noexcept : ptr(nullptr) { // NOLINT: allow implicit conversion from nullptr
	}
	//! Shares ownership of "ptr"
	explicit rc_ptr(T *ptr_p) noexcept : ptr(ptr_p) {
		Increment();
	}
	//! Takes ownership of a new object
	template <class U, typename std::enable_if<std::is_convertible<U *, T *>::value, int>::type = 0>
	rc_ptr(unique_ptr<U> other) noexcept : ptr(other.release()) { // NOLINT: allow implicit conversion
		Increment();
	}
	rc_ptr(const rc_ptr &other) noexcept : ptr(other.ptr) {
		Increment();
	}
	rc_ptr(rc_ptr &&other) noexcept : ptr(other.ptr) {
		other.ptr = nullptr;
	}
	template <class U, typename std::enable_if<std::is_convertible<U *, T *>::value, int>::type = 0>
	rc_ptr(const rc_ptr<U> &other) noexcept : ptr(other.get()) { // NOLINT: allow implicit conversion
		Increment();
	}
	template <class U, typename std::enable_if<std::is_convertible<U *, T *>::value, int>::type = 0>
	rc_ptr(rc_ptr<U> &&other) noexcept : ptr(other.release()) { // NOLINT: allow implicit conversion
	}
	~rc_ptr() {
		Decrement();
	}

	rc_ptr &operator=(const rc_ptr &other) noexcept {
		if (this == &other) {
			return *this;
		}
		rc_ptr(other).swap(*this);
		return *this;
	}
	rc_ptr &operator=(rc_ptr &&other) noexcept {
		rc_ptr(std::move(other)).swap(*this);
		return *this;
	}

public:
	//! Takes over a reference given up by release()
	static rc_ptr adopt(T *ptr_p) noexcept { // NOLINT: mimic std casing
		rc_ptr result;
		result.ptr = ptr_p;
		return result;
	}
	//! Gives up the reference without releasing it - take it back with adopt
	T *release() noexcept { // NOLINT: mimic std casing
		auto result = ptr;
		ptr = nullptr;
		return result;
	}
	void reset() noexcept { // NOLINT: mimic std casing
		Decrement();
		ptr = nullptr;
	}
	void swap(rc_ptr &other) noexcept { // NOLINT: mimic std casing
		std::swap(ptr, other.ptr);
	}

	T *get() const noexcept { // NOLINT: mimic std casing
		return ptr;
	}
	T &operator*() const {
		D_ASSERT(ptr);
		return *ptr;
	}
	T *operator->() const {
		D_ASSERT(ptr);
		return ptr;
	}
	explicit operator bool() const noexcept {
		return ptr != nullptr;
	}
	bool operator==(const rc_ptr &other) const noexcept {
		return ptr == other.ptr;
	}
	bool operator!=(const rc_ptr &other) const noexcept {
		return ptr != other.ptr;
	}

private:
	inline void Increment() const noexcept {
		static_assert(std::is_base_of<RefCounted, T>::value, "rc_ptr requires a type that derives from RefCounted");
		if (ptr) {
			ptr->Increment();
		}
	}
	inline void Decrement() const noexcept {
		static_assert(std::is_base_of<RefCounted, T>::value, "rc_ptr requires a type that derives from RefCounted");
		if (ptr) {
			ptr->Decrement();
		}
	}

private:
	T *ptr;
};

template <class T, class... ARGS>
rc_ptr<T> make_rc(ARGS &&...args) { // NOLINT: mimic std casing
	return rc_ptr<T>(make_uniq<T>(std::forward<ARGS>(args)...));
}

} // namespace duckdb
