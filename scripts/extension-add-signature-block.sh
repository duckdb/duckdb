#!/bin/bash

# Signs an extension with an SLH-DSA key and stores the signature in a signature block, which is inserted between the
# extension binary and the metadata. See ExtensionSignatureBlock in src/include/duckdb/main/extension_signature.hpp
# for the format.
#
# Usage: ./extension-add-signature-block.sh <extension> <private_key_file>
# <extension>        : The extension without its last 256 bytes (the RSA signature), so ending in the 256 bytes of
#                      metadata. Modified in place. The RSA signature is made after this, as it signs the block too
# <private_key_file> : An SLH-DSA private key in PEM format, of the parameter set SLH-DSA-SHA2-128s, SLH-DSA-SHA2-192s
#                      or SLH-DSA-SHA2-256s. Make one with: openssl genpkey -algorithm SLH-DSA-SHA2-128s
#
# Requires OpenSSL 3.5 or later, the first version with SLH-DSA.

set -euo pipefail

if [ "$#" -ne 2 ]; then
	echo "Usage: $0 <extension> <private_key_file>"
	exit 1
fi

ext="$1"
private_key_file="$2"
script_dir="$(dirname "$(readlink -f "$0")")"
metadata_size=256

work_dir=$(mktemp -d "${TMPDIR:-/tmp}/duckdb-extension-signature-block.XXXXXX")

cleanup() {
	rm -rf "$work_dir"
}

trap cleanup EXIT

get_file_size() {
	if stat -c%s "$1" >/dev/null 2>&1; then
		stat -c%s "$1"
	else
		stat -f%z "$1"
	fi
}

# writes an integer as <byte count> little endian bytes
write_little_endian() {
	local value="$1"
	local byte_count="$2"
	local i
	for ((i = 0; i < byte_count; i++)); do
		printf "\\x$(printf '%02x' $(((value >> (8 * i)) & 255)))"
	done
}

if ! openssl pkey -in "$private_key_file" -pubout -outform DER -out "$work_dir/public_key.der" 2>"$work_dir/error"; then
	echo "Failed to read the SLH-DSA private key, note that SLH-DSA requires OpenSSL 3.5 or later (found: $(openssl version))"
	cat "$work_dir/error"
	exit 1
fi

# the parameter set of the key is the last byte of the object identifier in its DER encoding
case "$(od -An -tu1 -j14 -N1 "$work_dir/public_key.der" | tr -d '[:space:]')" in
	20) algorithm=16 ;; # SLH-DSA-SHA2-128s
	22) algorithm=17 ;; # SLH-DSA-SHA2-192s
	24) algorithm=18 ;; # SLH-DSA-SHA2-256s
	*)
		echo "Unsupported key: expected an SLH-DSA-SHA2-128s, SLH-DSA-SHA2-192s or SLH-DSA-SHA2-256s key"
		exit 1
		;;
esac

file_size=$(get_file_size "$ext")
if [ "$file_size" -lt "$metadata_size" ]; then
	echo "Extension '$ext' is smaller than its metadata"
	exit 1
fi

# the signature signs the hash of the extension binary followed by the metadata, which is the extension as it is now
"$script_dir/compute-extension-hash.sh" "$ext" > "$work_dir/hash"
openssl pkeyutl -sign -in "$work_dir/hash" -inkey "$private_key_file" -pkeyopt context-string:duckdb_extension \
	-out "$work_dir/signature"
signature_size=$(get_file_size "$work_dir/signature")

# the signature block: one entry, followed by the trailer
{
	write_little_endian "$algorithm" 2
	# the id of the key: the first 8 bytes of the SHA256 of its DER encoding
	openssl dgst -binary -sha256 "$work_dir/public_key.der" | head -c 8
	write_little_endian "$signature_size" 4
	cat "$work_dir/signature"

	# the size of the block, including the 14 bytes of the entry header and the 16 bytes of the trailer
	write_little_endian $((14 + signature_size + 16)) 4
	# the number of entries
	write_little_endian 1 2
	# the version of the format
	write_little_endian 1 2
	printf 'DUCKSIGN'
} > "$work_dir/signature_block"

{
	head -c $((file_size - metadata_size)) "$ext"
	cat "$work_dir/signature_block"
	tail -c "$metadata_size" "$ext"
} > "$work_dir/extension"

cat "$work_dir/extension" > "$ext"
