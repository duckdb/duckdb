//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/extension_signature.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

//! The algorithms that an extension can be signed with. The values are stored in extension files, so a value is never
//! reused or changed.
enum class ExtensionSignatureAlgorithm : uint16_t {
	INVALID = 0,
	//! RSASSA-PKCS1-v1_5 with SHA-256 and a 2048 bit key. This is the signature in the last 256 bytes of an extension
	//! file, it is never stored in the signature block
	RSA_2048_SHA256 = 1,
	//! SLH-DSA (FIPS 205), the stateless hash-based signature standard, with the SHA2 "small" parameter sets
	SLH_DSA_SHA2_128S = 16,
	SLH_DSA_SHA2_192S = 17,
	SLH_DSA_SHA2_256S = 18
};

//! A public key that extensions are signed with
struct ExtensionSigningKey {
	//! The size of the id that a signature in the signature block names its key by
	static constexpr const idx_t KEY_ID_SIZE = 8;

	ExtensionSignatureAlgorithm algorithm = ExtensionSignatureAlgorithm::INVALID;
	//! The key in PEM form
	string pem_key;
	//! The first KEY_ID_SIZE bytes of the SHA-256 hash of the DER encoding of the key, which is the start of its
	//! fingerprint. Only set for the keys of the algorithms that are stored in the signature block
	string key_id;
	//! The key itself, without the encoding around it. Only set for SLH-DSA keys
	string raw_key;

	//! Whether signatures made with this key are stored in the signature block rather than in the last 256 bytes
	bool UsesSignatureBlock() const {
		return algorithm != ExtensionSignatureAlgorithm::RSA_2048_SHA256;
	}
	//! The fingerprint of the key, in the format that CREATE EXTENSION REPOSITORY reports
	string GetFingerprint() const;
	//! Whether `signature` is a valid signature of `hash` made with this key
	bool Verify(const string &hash, const string &signature) const;

	//! Reads a key in PEM form. Every key that is not an SLH-DSA key is taken to be an RSA key: whether it is a
	//! valid one is found out when a signature is verified with it.
	static ExtensionSigningKey FromPEM(const string &pem_key);
	//! Whether the key (in the compact form: the base64 of its DER encoding) is an SLH-DSA key of a supported
	//! parameter set
	static bool IsSlhDsaKey(const string &compact_key);
};

//! One signature in the signature block of an extension
struct ExtensionSignatureEntry {
	//! The algorithm of the signature. Kept as it is stored: a file can hold signatures of algorithms that this
	//! version does not know, which are skipped
	uint16_t algorithm = 0;
	//! The id of the key that made the signature, see ExtensionSigningKey::key_id
	string key_id;
	string signature;
};

//! The signature block of an extension. An extension file ends in
//!
//!     <extension binary> [signature block] <metadata: 256 bytes> <RSA signature: 256 bytes>
//!
//! The last 512 bytes are the footer that every extension has. The signature block is optional and holds the
//! signatures that do not fit that footer: any number of them, of any size, each naming its algorithm and its key.
//! That makes it possible to add algorithms and to rotate keys without changing the format again.
//!
//! The block is a sequence of entries followed by a trailer, with all integers little endian:
//!
//!     entry:   <algorithm: uint16> <key id: 8 bytes> <signature size: uint32> <signature>
//!     trailer: <block size: uint32> <entry count: uint16> <version: uint16> <magic: 8 bytes>
//!
//! The trailer is last, so that the block is found by looking at the bytes right before the footer. The block size
//! includes the trailer.
//!
//! The RSA signature signs everything before it, the signature block included, exactly as it does for an extension
//! without a signature block: versions of DuckDB that do not know the block verify such an extension as before. The
//! signatures in the block sign the file without the block and without the RSA signature, so the extension binary
//! followed by the metadata. Either way the message that is signed is the two level SHA-256 hash of those bytes.
//!
//! An extension is trusted when one of its signatures is a valid signature of a key that is trusted for the
//! repository it comes from, whichever algorithm that key is of.
struct ExtensionSignatureBlock {
	static constexpr const idx_t TRAILER_SIZE = 16;
	static constexpr const idx_t ENTRY_HEADER_SIZE = 14;
	static constexpr const uint16_t VERSION = 1;
	static constexpr const char *MAGIC = "DUCKSIGN";
	static constexpr const idx_t MAGIC_SIZE = 8;
	//! Limits that keep a crafted extension file from making the check expensive
	static constexpr const idx_t MAX_BLOCK_SIZE = 1024ULL * 1024ULL;
	static constexpr const idx_t MAX_ENTRY_COUNT = 8;
	//! The context string of the SLH-DSA signatures, which separates them from signatures made for another purpose
	static constexpr const char *SLH_DSA_CONTEXT = "duckdb_extension";

	vector<ExtensionSignatureEntry> entries;

	//! Reads the trailer of a signature block. Returns false if these bytes are not the trailer of a block that this
	//! version can read, in which case the extension has no (usable) signature block
	static bool TryParseTrailer(const_data_ptr_t trailer, idx_t &block_size, idx_t &entry_count);
	//! Reads the entries of a signature block, which is `block_size` bytes including its trailer
	static bool TryParse(const_data_ptr_t block, idx_t block_size, idx_t entry_count, ExtensionSignatureBlock &result);
};

} // namespace duckdb
