#include "duckdb/main/extension_signature.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/main/extension_repository_manager.hpp"
#include "mbedtls_wrapper.hpp"

#include <cstring>

namespace duckdb {

using duckdb_mbedtls::MbedTlsWrapper;
using duckdb_mbedtls::SlhDsaParameterSet;

//===--------------------------------------------------------------------===//
// Signing keys
//===--------------------------------------------------------------------===//
struct SlhDsaKeyType {
	ExtensionSignatureAlgorithm algorithm;
	SlhDsaParameterSet parameter_set;
	//! The last byte of the object identifier of the parameter set, 2.16.840.1.101.3.4.3.<id>
	uint8_t object_identifier;
};

static const SlhDsaKeyType SLH_DSA_KEY_TYPES[] = {
    {ExtensionSignatureAlgorithm::SLH_DSA_SHA2_128S, SlhDsaParameterSet::SHA2_128S, 20},
    {ExtensionSignatureAlgorithm::SLH_DSA_SHA2_192S, SlhDsaParameterSet::SHA2_192S, 22},
    {ExtensionSignatureAlgorithm::SLH_DSA_SHA2_256S, SlhDsaParameterSet::SHA2_256S, 24}};

static optional_ptr<const SlhDsaKeyType> GetSlhDsaKeyType(ExtensionSignatureAlgorithm algorithm) {
	for (auto &key_type : SLH_DSA_KEY_TYPES) {
		if (key_type.algorithm == algorithm) {
			return key_type;
		}
	}
	return nullptr;
}

//! The size of everything that comes before the key in the DER encoding of an SLH-DSA key
static constexpr const idx_t SLH_DSA_DER_PREFIX_SIZE = 18;

//! Reads an SLH-DSA key from its DER encoding (a SubjectPublicKeyInfo, RFC 9909). The encoding of such a key has no
//! optional parts and the key has a fixed size, so the bytes around the key are the same for every key of a parameter
//! set, and the key is read by comparing them
static bool TryParseSlhDsaKey(const string &der_key, ExtensionSignatureAlgorithm &algorithm, string &raw_key) {
	for (auto &key_type : SLH_DSA_KEY_TYPES) {
		const idx_t key_size = MbedTlsWrapper::SlhDsaPublicKeySize(key_type.parameter_set);
		if (der_key.size() != SLH_DSA_DER_PREFIX_SIZE + key_size) {
			continue;
		}
		const uint8_t prefix[SLH_DSA_DER_PREFIX_SIZE] = {// SEQUENCE: the algorithm and the key
		                                                 0x30, static_cast<uint8_t>(der_key.size() - 2),
		                                                 // SEQUENCE: the algorithm, which is only an OBJECT IDENTIFIER
		                                                 0x30, 0x0b, 0x06, 0x09, 0x60, 0x86, 0x48, 0x01, 0x65, 0x03,
		                                                 0x04, 0x03, key_type.object_identifier,
		                                                 // BIT STRING without unused bits: the key
		                                                 0x03, static_cast<uint8_t>(key_size + 1), 0x00};
		if (memcmp(der_key.data(), prefix, SLH_DSA_DER_PREFIX_SIZE) != 0) {
			continue;
		}
		algorithm = key_type.algorithm;
		raw_key = der_key.substr(SLH_DSA_DER_PREFIX_SIZE);
		return true;
	}
	return false;
}

//! The base64 of the DER encoding of the largest SLH-DSA key is this long: longer keys are not decoded to find out
//! whether they are SLH-DSA keys
static constexpr const idx_t MAX_SLH_DSA_COMPACT_KEY_SIZE = 112;

static bool TryDecodeSlhDsaKey(const string &compact_key, string &der_key, ExtensionSignatureAlgorithm &algorithm,
                               string &raw_key) {
	if (compact_key.empty() || compact_key.size() > MAX_SLH_DSA_COMPACT_KEY_SIZE || compact_key.size() % 4 != 0) {
		return false;
	}
	try {
		der_key = Blob::FromBase64(string_t(compact_key));
	} catch (std::exception &) {
		return false;
	}
	return TryParseSlhDsaKey(der_key, algorithm, raw_key);
}

bool ExtensionSigningKey::IsSlhDsaKey(const string &compact_key) {
	string der_key;
	string raw_key;
	ExtensionSignatureAlgorithm algorithm;
	return TryDecodeSlhDsaKey(compact_key, der_key, algorithm, raw_key);
}

ExtensionSigningKey ExtensionSigningKey::FromPEM(const string &pem_key_p) {
	ExtensionSigningKey result;
	result.pem_key = pem_key_p;
	result.algorithm = ExtensionSignatureAlgorithm::RSA_2048_SHA256;

	// the base64 body of the key: everything that is not on a line of the PEM armor
	string compact_key;
	idx_t pos = 0;
	while (pos < pem_key_p.size()) {
		auto line_end = pem_key_p.find('\n', pos);
		if (line_end == string::npos) {
			line_end = pem_key_p.size();
		}
		if (pem_key_p.compare(pos, 5, "-----") != 0) {
			for (idx_t i = pos; i < line_end; i++) {
				auto c = pem_key_p[i];
				if (c != ' ' && c != '\t' && c != '\r') {
					compact_key += c;
				}
			}
		}
		pos = line_end + 1;
		if (compact_key.size() > MAX_SLH_DSA_COMPACT_KEY_SIZE) {
			// too large for an SLH-DSA key
			return result;
		}
	}

	string der_key;
	if (TryDecodeSlhDsaKey(compact_key, der_key, result.algorithm, result.raw_key)) {
		char hash[MbedTlsWrapper::SHA256_HASH_LENGTH_BYTES];
		MbedTlsWrapper::ComputeSha256Hash(der_key.data(), der_key.size(), hash);
		result.key_id = string(hash, KEY_ID_SIZE);
	} else {
		result.algorithm = ExtensionSignatureAlgorithm::RSA_2048_SHA256;
	}
	return result;
}

string ExtensionSigningKey::GetFingerprint() const {
	auto compact_key = ExtensionRepositoryManager::ToCompactPublicKey(pem_key);
	return ExtensionRepositoryManager::GetPublicKeyFingerprint(compact_key);
}

bool ExtensionSigningKey::Verify(const string &hash, const string &signature) const {
	if (algorithm == ExtensionSignatureAlgorithm::RSA_2048_SHA256) {
		return MbedTlsWrapper::IsValidSha256Signature(pem_key, signature, hash);
	}
	auto key_type = GetSlhDsaKeyType(algorithm);
	if (!key_type) {
		throw InternalException("Unsupported extension signature algorithm");
	}
	return MbedTlsWrapper::IsValidSlhDsaSignature(key_type->parameter_set, raw_key, hash,
	                                              ExtensionSignatureBlock::SLH_DSA_CONTEXT, signature);
}

//===--------------------------------------------------------------------===//
// Signature block
//===--------------------------------------------------------------------===//
static uint16_t ReadUInt16(const_data_ptr_t ptr) {
	return static_cast<uint16_t>(ptr[0] | (ptr[1] << 8));
}

static uint32_t ReadUInt32(const_data_ptr_t ptr) {
	return static_cast<uint32_t>(ptr[0]) | (static_cast<uint32_t>(ptr[1]) << 8) |
	       (static_cast<uint32_t>(ptr[2]) << 16) | (static_cast<uint32_t>(ptr[3]) << 24);
}

bool ExtensionSignatureBlock::TryParseTrailer(const_data_ptr_t trailer, idx_t &block_size, idx_t &entry_count) {
	if (memcmp(trailer + TRAILER_SIZE - MAGIC_SIZE, MAGIC, MAGIC_SIZE) != 0) {
		return false;
	}
	block_size = ReadUInt32(trailer);
	entry_count = ReadUInt16(trailer + 4);
	const auto version = ReadUInt16(trailer + 6);
	if (version != VERSION) {
		return false;
	}
	if (entry_count > MAX_ENTRY_COUNT) {
		return false;
	}
	return block_size >= TRAILER_SIZE + entry_count * ENTRY_HEADER_SIZE && block_size <= MAX_BLOCK_SIZE;
}

bool ExtensionSignatureBlock::TryParse(const_data_ptr_t block, idx_t block_size, idx_t entry_count,
                                       ExtensionSignatureBlock &result) {
	D_ASSERT(block_size >= TRAILER_SIZE);
	const idx_t entries_size = block_size - TRAILER_SIZE;
	idx_t offset = 0;
	for (idx_t i = 0; i < entry_count; i++) {
		if (entries_size - offset < ENTRY_HEADER_SIZE) {
			return false;
		}
		ExtensionSignatureEntry entry;
		entry.algorithm = ReadUInt16(block + offset);
		entry.key_id = string(const_char_ptr_cast(block + offset + 2), ExtensionSigningKey::KEY_ID_SIZE);
		const idx_t signature_size = ReadUInt32(block + offset + 2 + ExtensionSigningKey::KEY_ID_SIZE);
		offset += ENTRY_HEADER_SIZE;
		if (entries_size - offset < signature_size) {
			return false;
		}
		entry.signature = string(const_char_ptr_cast(block + offset), signature_size);
		offset += signature_size;
		result.entries.push_back(std::move(entry));
	}
	// the entries fill the block exactly: nothing in it is left unaccounted for
	return offset == entries_size;
}

} // namespace duckdb
