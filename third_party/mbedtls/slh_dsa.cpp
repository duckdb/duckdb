// Verification of SLH-DSA signatures (FIPS 205, the stateless hash-based digital signature standard).
//
// This is not part of mbedtls: mbedtls 3.6 has no SLH-DSA. It lives here because it is built from the SHA-256 and
// SHA-512 implementations of mbedtls, and is reached through MbedTlsWrapper like the other signature check.
//
// Only verification is implemented, and only for the SHA2 "small" parameter sets, which have the smallest signatures
// and the fastest verification. Verification handles public data only, so nothing here needs to be constant time.
// The names of the functions and variables follow the algorithms in FIPS 205.

#include "mbedtls_wrapper.hpp"

#include "mbedtls/sha256.h"
#include "mbedtls/sha512.h"

#include <cstring>
#include <stdexcept>

namespace duckdb_mbedtls {

namespace {

//! The largest security parameter n, in bytes
constexpr size_t MAX_N = 32;
//! The largest number of Winternitz chains: len = 2n + 3 for lg_w = 4
constexpr size_t MAX_WOTS_LEN = 2 * MAX_N + 3;
//! The largest number of FORS trees
constexpr size_t MAX_FORS_TREES = 22;
//! The largest message digest length m
constexpr size_t MAX_DIGEST_LENGTH = 47;
//! The size of a compressed address (ADRSc), which is what the SHA2 parameter sets hash
constexpr size_t ADDRESS_SIZE = 22;
//! lg_w is 4 for every parameter set: a chain is w - 1 = 15 steps long
constexpr uint32_t WOTS_W = 16;

struct SlhDsaParameters {
	//! Security parameter: the size in bytes of every hash value in the signature
	size_t n;
	//! Total height of the hypertree
	size_t h;
	//! Number of layers of XMSS trees in the hypertree
	size_t d;
	//! Height of one XMSS tree: h / d
	size_t hp;
	//! Height of one FORS tree
	size_t a;
	//! Number of FORS trees
	size_t k;
	//! Length in bytes of the message digest
	size_t m;

	size_t WotsLength() const {
		return 2 * n + 3;
	}
	size_t ForsSignatureSize() const {
		return k * (a + 1) * n;
	}
	size_t XmssSignatureSize() const {
		return (WotsLength() + hp) * n;
	}
	size_t SignatureSize() const {
		return n + ForsSignatureSize() + d * XmssSignatureSize();
	}
	size_t PublicKeySize() const {
		return 2 * n;
	}
	//! Security categories 3 and 5 use SHA-512 for everything except F
	bool UsesSha512() const {
		return n > 16;
	}
};

const SlhDsaParameters &GetParameters(SlhDsaParameterSet parameter_set) {
	// FIPS 205, table 2
	static const SlhDsaParameters SHA2_128S = {16, 63, 7, 9, 12, 14, 30};
	static const SlhDsaParameters SHA2_192S = {24, 63, 7, 9, 14, 17, 39};
	static const SlhDsaParameters SHA2_256S = {32, 64, 8, 8, 14, 22, 47};
	switch (parameter_set) {
	case SlhDsaParameterSet::SHA2_128S:
		return SHA2_128S;
	case SlhDsaParameterSet::SHA2_192S:
		return SHA2_192S;
	case SlhDsaParameterSet::SHA2_256S:
		return SHA2_256S;
	default:
		throw std::runtime_error("Unknown SLH-DSA parameter set");
	}
}

enum AddressType : uint8_t { WOTS_HASH = 0, WOTS_PK = 1, TREE = 2, FORS_TREE = 3, FORS_ROOTS = 4 };

//! A compressed address (FIPS 205, section 11.2): the layer in 1 byte, the tree in 8, the type in 1, and three words
//! whose meaning depends on the type
struct Address {
	unsigned char bytes[ADDRESS_SIZE] = {};

	void SetLayerAddress(uint32_t layer) {
		bytes[0] = static_cast<unsigned char>(layer);
	}
	void SetTreeAddress(uint64_t tree) {
		for (size_t i = 0; i < 8; i++) {
			bytes[1 + i] = static_cast<unsigned char>(tree >> (8 * (7 - i)));
		}
	}
	void SetTypeAndClear(AddressType type) {
		bytes[9] = type;
		memset(bytes + 10, 0, 12);
	}
	void SetKeyPairAddress(uint32_t key_pair) {
		SetWord(10, key_pair);
	}
	void SetChainAddress(uint32_t chain) {
		SetWord(14, chain);
	}
	void SetTreeHeight(uint32_t height) {
		SetWord(14, height);
	}
	void SetHashAddress(uint32_t hash) {
		SetWord(18, hash);
	}
	void SetTreeIndex(uint32_t index) {
		SetWord(18, index);
	}

private:
	void SetWord(size_t offset, uint32_t value) {
		bytes[offset] = static_cast<unsigned char>(value >> 24);
		bytes[offset + 1] = static_cast<unsigned char>(value >> 16);
		bytes[offset + 2] = static_cast<unsigned char>(value >> 8);
		bytes[offset + 3] = static_cast<unsigned char>(value);
	}
};

//! The hash functions of the SHA2 parameter sets (FIPS 205, section 11.2). Each of F, H and T hashes PK.seed padded
//! to a whole block first, so the state after that block is computed once and copied for every call.
class SlhDsaHasher {
public:
	SlhDsaHasher(const SlhDsaParameters &params_p, const unsigned char *pk_seed) : params(params_p) {
		static const unsigned char ZEROES[128] = {};

		mbedtls_sha256_init(&seeded_sha256);
		Check(mbedtls_sha256_starts(&seeded_sha256, 0));
		Check(mbedtls_sha256_update(&seeded_sha256, pk_seed, params.n));
		Check(mbedtls_sha256_update(&seeded_sha256, ZEROES, 64 - params.n));

		mbedtls_sha512_init(&seeded_sha512);
		if (params.UsesSha512()) {
			Check(mbedtls_sha512_starts(&seeded_sha512, 0));
			Check(mbedtls_sha512_update(&seeded_sha512, pk_seed, params.n));
			Check(mbedtls_sha512_update(&seeded_sha512, ZEROES, 128 - params.n));
		}
	}

	//! F: hashes one n byte value
	void F(const Address &address, const unsigned char *input, unsigned char *out) const {
		Sha256(address, input, params.n, out);
	}

	//! H: hashes two n byte values, the children of a tree node
	void H(const Address &address, const unsigned char *left, const unsigned char *right, unsigned char *out) const {
		unsigned char input[2 * MAX_N];
		memcpy(input, left, params.n);
		memcpy(input + params.n, right, params.n);
		T(address, input, 2 * params.n, out);
	}

	//! T_l: hashes l n byte values
	void T(const Address &address, const unsigned char *input, size_t input_size, unsigned char *out) const {
		if (params.UsesSha512()) {
			Sha512(address, input, input_size, out);
		} else {
			Sha256(address, input, input_size, out);
		}
	}

	//! H_msg: the m byte digest of the message that is signed, MGF1 over a hash of the randomizer, the public key and
	//! the message. The message is hashed in parts so that the caller does not have to concatenate them.
	void MessageDigest(const unsigned char *randomizer, const unsigned char *public_key,
	                   const unsigned char *const *message_parts, const size_t *message_part_sizes,
	                   size_t message_part_count, unsigned char *out) const {
		// the seed of MGF1 is R || PK.seed || Hash(R || PK.seed || PK.root || M)
		unsigned char seed[2 * MAX_N + 64];
		const size_t hash_size = params.UsesSha512() ? 64 : 32;
		const size_t seed_size = 2 * params.n + hash_size;
		memcpy(seed, randomizer, params.n);
		memcpy(seed + params.n, public_key, params.n);

		unsigned char block[64];
		if (params.UsesSha512()) {
			mbedtls_sha512_context context;
			mbedtls_sha512_init(&context);
			Check(mbedtls_sha512_starts(&context, 0));
			Check(mbedtls_sha512_update(&context, randomizer, params.n));
			Check(mbedtls_sha512_update(&context, public_key, 2 * params.n));
			for (size_t i = 0; i < message_part_count; i++) {
				Check(mbedtls_sha512_update(&context, message_parts[i], message_part_sizes[i]));
			}
			Check(mbedtls_sha512_finish(&context, seed + 2 * params.n));
			mbedtls_sha512_free(&context);
		} else {
			mbedtls_sha256_context context;
			mbedtls_sha256_init(&context);
			Check(mbedtls_sha256_starts(&context, 0));
			Check(mbedtls_sha256_update(&context, randomizer, params.n));
			Check(mbedtls_sha256_update(&context, public_key, 2 * params.n));
			for (size_t i = 0; i < message_part_count; i++) {
				Check(mbedtls_sha256_update(&context, message_parts[i], message_part_sizes[i]));
			}
			Check(mbedtls_sha256_finish(&context, seed + 2 * params.n));
			mbedtls_sha256_free(&context);
		}

		// MGF1 (RFC 8017, appendix B.2.1): the concatenation of Hash(seed || counter) for counter = 0, 1, ..
		// m is smaller than the output of one hash for every parameter set, the loop is there for clarity
		size_t written = 0;
		for (uint32_t counter = 0; written < params.m; counter++) {
			const unsigned char counter_bytes[4] = {
			    static_cast<unsigned char>(counter >> 24), static_cast<unsigned char>(counter >> 16),
			    static_cast<unsigned char>(counter >> 8), static_cast<unsigned char>(counter)};
			if (params.UsesSha512()) {
				mbedtls_sha512_context context;
				mbedtls_sha512_init(&context);
				Check(mbedtls_sha512_starts(&context, 0));
				Check(mbedtls_sha512_update(&context, seed, seed_size));
				Check(mbedtls_sha512_update(&context, counter_bytes, 4));
				Check(mbedtls_sha512_finish(&context, block));
				mbedtls_sha512_free(&context);
			} else {
				mbedtls_sha256_context context;
				mbedtls_sha256_init(&context);
				Check(mbedtls_sha256_starts(&context, 0));
				Check(mbedtls_sha256_update(&context, seed, seed_size));
				Check(mbedtls_sha256_update(&context, counter_bytes, 4));
				Check(mbedtls_sha256_finish(&context, block));
				mbedtls_sha256_free(&context);
			}
			const size_t to_copy = params.m - written < hash_size ? params.m - written : hash_size;
			memcpy(out + written, block, to_copy);
			written += to_copy;
		}
	}

private:
	static void Check(int mbedtls_result) {
		if (mbedtls_result != 0) {
			throw std::runtime_error("SLH-DSA hash error");
		}
	}

	void Sha256(const Address &address, const unsigned char *input, size_t input_size, unsigned char *out) const {
		// the context holds no pointers, so copying it copies the state of the hash
		mbedtls_sha256_context context = seeded_sha256;
		unsigned char hash[32];
		Check(mbedtls_sha256_update(&context, address.bytes, ADDRESS_SIZE));
		Check(mbedtls_sha256_update(&context, input, input_size));
		Check(mbedtls_sha256_finish(&context, hash));
		memcpy(out, hash, params.n);
	}

	void Sha512(const Address &address, const unsigned char *input, size_t input_size, unsigned char *out) const {
		mbedtls_sha512_context context = seeded_sha512;
		unsigned char hash[64];
		Check(mbedtls_sha512_update(&context, address.bytes, ADDRESS_SIZE));
		Check(mbedtls_sha512_update(&context, input, input_size));
		Check(mbedtls_sha512_finish(&context, hash));
		memcpy(out, hash, params.n);
	}

private:
	const SlhDsaParameters &params;
	//! The state of SHA-256 after hashing PK.seed padded to one block
	mbedtls_sha256_context seeded_sha256;
	//! The state of SHA-512 after hashing PK.seed padded to one block (only for the sets that use SHA-512)
	mbedtls_sha512_context seeded_sha512;
};

//! base_2b (FIPS 205, algorithm 4): reads out_count integers of bits_per_value bits each from a byte string
void Base2b(const unsigned char *input, size_t bits_per_value, size_t out_count, uint32_t *out) {
	size_t in = 0;
	size_t bits = 0;
	uint64_t total = 0;
	for (size_t i = 0; i < out_count; i++) {
		while (bits < bits_per_value) {
			total = (total << 8) | input[in++];
			bits += 8;
		}
		bits -= bits_per_value;
		out[i] = static_cast<uint32_t>((total >> bits) & ((uint64_t(1) << bits_per_value) - 1));
	}
}

//! toInt (FIPS 205, algorithm 2): a big endian integer of at most 8 bytes
uint64_t ToInt(const unsigned char *input, size_t size) {
	uint64_t result = 0;
	for (size_t i = 0; i < size; i++) {
		result = (result << 8) | input[i];
	}
	return result;
}

//! Walks from a leaf up to the root of a Merkle tree along an authentication path (the loops of algorithms 11 and
//! 17). `node` holds the leaf on entry and the root on exit, `leaf_index` is the index of the leaf in the tree, and
//! `tree_index` is the index to hash it under: these differ for FORS, whose trees are numbered consecutively.
void ComputeRoot(const SlhDsaParameters &params, const SlhDsaHasher &hasher, Address &address, unsigned char *node,
                 const unsigned char *auth_path, size_t height, uint32_t leaf_index, uint32_t tree_index) {
	for (size_t level = 0; level < height; level++) {
		const unsigned char *sibling = auth_path + level * params.n;
		address.SetTreeHeight(static_cast<uint32_t>(level + 1));
		tree_index >>= 1;
		address.SetTreeIndex(tree_index);
		if (((leaf_index >> level) & 1) == 0) {
			hasher.H(address, node, sibling, node);
		} else {
			hasher.H(address, sibling, node, node);
		}
	}
}

//! wots_pkFromSig (FIPS 205, algorithm 8): the WOTS+ public key that a signature of an n byte message belongs to
void WotsPublicKeyFromSignature(const SlhDsaParameters &params, const SlhDsaHasher &hasher,
                                const unsigned char *signature, const unsigned char *message, Address &address,
                                unsigned char *public_key) {
	const size_t len = params.WotsLength();
	const size_t len1 = 2 * params.n;

	// the message in base w, followed by its checksum in base w
	uint32_t digits[MAX_WOTS_LEN];
	Base2b(message, 4, len1, digits);
	uint32_t checksum = 0;
	for (size_t i = 0; i < len1; i++) {
		checksum += WOTS_W - 1 - digits[i];
	}
	// the checksum is 12 bits, left aligned in two bytes
	checksum <<= 4;
	const unsigned char checksum_bytes[2] = {static_cast<unsigned char>(checksum >> 8),
	                                         static_cast<unsigned char>(checksum)};
	Base2b(checksum_bytes, 4, 3, digits + len1);

	// complete every chain: the signature holds the value at step digits[i], the public key the value at step w - 1
	unsigned char chain_ends[MAX_WOTS_LEN * MAX_N];
	for (size_t i = 0; i < len; i++) {
		address.SetChainAddress(static_cast<uint32_t>(i));
		unsigned char *value = chain_ends + i * params.n;
		memcpy(value, signature + i * params.n, params.n);
		for (uint32_t step = digits[i]; step < WOTS_W - 1; step++) {
			address.SetHashAddress(step);
			hasher.F(address, value, value);
		}
	}

	// the public key is the hash of the ends of the chains
	Address public_key_address = address;
	const uint32_t key_pair = static_cast<uint32_t>(ToInt(address.bytes + 10, 4));
	public_key_address.SetTypeAndClear(WOTS_PK);
	public_key_address.SetKeyPairAddress(key_pair);
	hasher.T(public_key_address, chain_ends, len * params.n, public_key);
}

//! fors_pkFromSig (FIPS 205, algorithm 17): the FORS public key that a signature of the message digest belongs to
void ForsPublicKeyFromSignature(const SlhDsaParameters &params, const SlhDsaHasher &hasher,
                                const unsigned char *signature, const unsigned char *message_digest, Address &address,
                                uint32_t key_pair, unsigned char *public_key) {
	uint32_t indices[MAX_FORS_TREES];
	Base2b(message_digest, params.a, params.k, indices);

	unsigned char roots[MAX_FORS_TREES * MAX_N];
	for (size_t i = 0; i < params.k; i++) {
		const unsigned char *secret_value = signature + i * (params.a + 1) * params.n;
		const unsigned char *auth_path = secret_value + params.n;
		unsigned char *node = roots + i * params.n;

		// the leaf is the hash of the revealed secret value
		const uint32_t tree_index = static_cast<uint32_t>((i << params.a) + indices[i]);
		address.SetTreeHeight(0);
		address.SetTreeIndex(tree_index);
		hasher.F(address, secret_value, node);

		ComputeRoot(params, hasher, address, node, auth_path, params.a, indices[i], tree_index);
	}

	// the public key is the hash of the roots of the trees
	Address roots_address = address;
	roots_address.SetTypeAndClear(FORS_ROOTS);
	roots_address.SetKeyPairAddress(key_pair);
	hasher.T(roots_address, roots, params.k * params.n, public_key);
}

} // namespace

size_t MbedTlsWrapper::SlhDsaPublicKeySize(SlhDsaParameterSet parameter_set) {
	return GetParameters(parameter_set).PublicKeySize();
}

size_t MbedTlsWrapper::SlhDsaSignatureSize(SlhDsaParameterSet parameter_set) {
	return GetParameters(parameter_set).SignatureSize();
}

// slh_verify (FIPS 205, algorithm 24), the "pure" variant: the message is signed as is, not pre-hashed
bool MbedTlsWrapper::IsValidSlhDsaSignature(SlhDsaParameterSet parameter_set, const std::string &public_key,
                                            const std::string &message, const std::string &context,
                                            const std::string &signature) {
	const auto &params = GetParameters(parameter_set);
	if (public_key.size() != params.PublicKeySize()) {
		throw std::runtime_error("Invalid SLH-DSA public key length, expected " +
		                         std::to_string(params.PublicKeySize()) + ", got " +
		                         std::to_string(public_key.size()));
	}
	if (context.size() > 255) {
		throw std::runtime_error("Invalid SLH-DSA context length, expected at most 255, got " +
		                         std::to_string(context.size()));
	}
	if (signature.size() != params.SignatureSize()) {
		return false;
	}

	const size_t n = params.n;
	auto pk_seed = reinterpret_cast<const unsigned char *>(public_key.data());
	auto pk_root = pk_seed + n;
	auto randomizer = reinterpret_cast<const unsigned char *>(signature.data());
	auto fors_signature = randomizer + n;
	auto hypertree_signature = fors_signature + params.ForsSignatureSize();

	SlhDsaHasher hasher(params, pk_seed);

	// the message that is signed is M' = 0 || |ctx| || ctx || M
	const unsigned char message_header[2] = {0, static_cast<unsigned char>(context.size())};
	const unsigned char *message_parts[3] = {message_header, reinterpret_cast<const unsigned char *>(context.data()),
	                                         reinterpret_cast<const unsigned char *>(message.data())};
	const size_t message_part_sizes[3] = {2, context.size(), message.size()};

	// slh_verify_internal (algorithm 20): the digest of the message selects the FORS key that signed it, which is a
	// leaf (idx_leaf) of one of the XMSS trees (idx_tree) at the bottom layer of the hypertree
	unsigned char digest[MAX_DIGEST_LENGTH];
	hasher.MessageDigest(randomizer, pk_seed, message_parts, message_part_sizes, 3, digest);

	const size_t fors_digest_size = (params.k * params.a + 7) / 8;
	const size_t tree_index_size = (params.h - params.hp + 7) / 8;
	const size_t leaf_index_size = (params.hp + 7) / 8;
	uint64_t tree_index = ToInt(digest + fors_digest_size, tree_index_size);
	uint64_t leaf_index = ToInt(digest + fors_digest_size + tree_index_size, leaf_index_size);
	// h - h' is at most 56 and h' at most 9, so the masks do not overflow
	tree_index &= (uint64_t(1) << (params.h - params.hp)) - 1;
	leaf_index &= (uint64_t(1) << params.hp) - 1;

	Address address;
	address.SetTreeAddress(tree_index);
	address.SetTypeAndClear(FORS_TREE);
	address.SetKeyPairAddress(static_cast<uint32_t>(leaf_index));

	unsigned char node[MAX_N];
	ForsPublicKeyFromSignature(params, hasher, fors_signature, digest, address, static_cast<uint32_t>(leaf_index),
	                           node);

	// ht_verify (algorithm 13): every layer signs the root of the tree below it, the first one signs the FORS key
	for (size_t layer = 0; layer < params.d; layer++) {
		if (layer > 0) {
			leaf_index = tree_index & ((uint64_t(1) << params.hp) - 1);
			tree_index >>= params.hp;
		}
		const unsigned char *wots_signature = hypertree_signature + layer * params.XmssSignatureSize();
		const unsigned char *auth_path = wots_signature + params.WotsLength() * n;

		// xmss_pkFromSig (algorithm 11)
		Address layer_address;
		layer_address.SetLayerAddress(static_cast<uint32_t>(layer));
		layer_address.SetTreeAddress(tree_index);
		layer_address.SetTypeAndClear(WOTS_HASH);
		layer_address.SetKeyPairAddress(static_cast<uint32_t>(leaf_index));
		WotsPublicKeyFromSignature(params, hasher, wots_signature, node, layer_address, node);

		layer_address.SetTypeAndClear(TREE);
		ComputeRoot(params, hasher, layer_address, node, auth_path, params.hp, static_cast<uint32_t>(leaf_index),
		            static_cast<uint32_t>(leaf_index));
	}

	return memcmp(node, pk_root, n) == 0;
}

} // namespace duckdb_mbedtls
