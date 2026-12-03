#!/bin/bash

# Verifies the SLH-DSA signature in the signature block of a signed extension, the counterpart of
# extension-add-signature-block.sh. See ExtensionSignatureBlock in src/include/duckdb/main/extension_signature.hpp
# for the format.
#
# Usage: ./verify-extension-signature-block.sh <signed_extension> <public_key_file>
# <signed_extension> : The extension, including the RSA signature in its last 256 bytes (which is not verified here)
# <public_key_file>  : The SLH-DSA public key in PEM format
#
# Requires OpenSSL 3.5 or later, the first version with SLH-DSA.

set -euo pipefail

if [ "$#" -ne 2 ]; then
	echo "Usage: $0 <signed_extension> <public_key_file>"
	exit 1
fi

signed_extension="$1"
public_key_file="$2"
script_dir="$(dirname "$(readlink -f "$0")")"
signature_size=256
metadata_size=256
trailer_size=16
entry_header_size=14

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

# reads <byte count> bytes at <offset> of the extension as a little endian integer
read_little_endian() {
	local offset="$1"
	local byte_count="$2"
	local value=0
	local shift=0
	local byte
	for byte in $(od -An -v -tu1 -j "$offset" -N "$byte_count" "$signed_extension"); do
		value=$((value | (byte << shift)))
		shift=$((shift + 8))
	done
	echo "$value"
}

# prints <byte count> bytes at <offset> of the extension. This goes through a file: in a pipe, head would close the
# pipe before tail is done writing, which fails under pipefail
read_bytes() {
	tail -c +$(($1 + 1)) "$signed_extension" > "$work_dir/tail"
	head -c "$2" "$work_dir/tail"
}

fail() {
	echo "Signature block verification failed for $signed_extension: $1"
	exit 1
}

if ! openssl pkey -pubin -in "$public_key_file" -outform DER -out "$work_dir/public_key.der" 2>"$work_dir/error"; then
	echo "Failed to read the SLH-DSA public key, note that SLH-DSA requires OpenSSL 3.5 or later (found: $(openssl version))"
	cat "$work_dir/error"
	exit 1
fi
key_id=$(openssl dgst -binary -sha256 "$work_dir/public_key.der" | head -c 8 | od -An -v -tx1 | tr -d '[:space:]')

file_size=$(get_file_size "$signed_extension")
if [ "$file_size" -lt $((signature_size + metadata_size + trailer_size)) ]; then
	fail "the extension is too small to have a signature block"
fi

# the signature block ends where the metadata starts, and its trailer is at its end
block_end=$((file_size - signature_size - metadata_size))
if [ "$(read_bytes $((block_end - 8)) 8)" != "DUCKSIGN" ]; then
	fail "the extension has no signature block"
fi
block_size=$(read_little_endian $((block_end - trailer_size)) 4)
entry_count=$(read_little_endian $((block_end - trailer_size + 4)) 2)
version=$(read_little_endian $((block_end - trailer_size + 6)) 2)
if [ "$version" -ne 1 ]; then
	fail "unknown signature block version $version"
fi
if [ "$block_size" -lt "$trailer_size" ] || [ "$block_size" -gt "$block_end" ]; then
	fail "invalid signature block size $block_size"
fi
block_start=$((block_end - block_size))

# the signatures in the block sign the extension without the block and the RSA signature
{
	head -c "$block_start" "$signed_extension"
	read_bytes "$block_end" "$metadata_size"
} > "$work_dir/unsigned"
"$script_dir/compute-extension-hash.sh" "$work_dir/unsigned" > "$work_dir/hash"

# find the entry that was signed with the key
offset="$block_start"
entries_end=$((block_end - trailer_size))
for ((i = 0; i < entry_count; i++)); do
	if [ $((offset + entry_header_size)) -gt "$entries_end" ]; then
		fail "the entries do not fit the signature block"
	fi
	entry_key_id=$(read_bytes $((offset + 2)) 8 | od -An -v -tx1 | tr -d '[:space:]')
	entry_signature_size=$(read_little_endian $((offset + 10)) 4)
	offset=$((offset + entry_header_size))
	if [ $((offset + entry_signature_size)) -gt "$entries_end" ]; then
		fail "the entries do not fit the signature block"
	fi
	if [ "$entry_key_id" = "$key_id" ]; then
		read_bytes "$offset" "$entry_signature_size" > "$work_dir/signature"
		# the verdict is read from the output rather than from the exit code, as verify-extension-signing.sh does
		verify_output=$(openssl pkeyutl -verify -pubin -inkey "$public_key_file" -sigfile "$work_dir/signature" \
			-in "$work_dir/hash" -pkeyopt context-string:duckdb_extension 2>&1) || true
		if [ "$verify_output" = "Signature Verified Successfully" ]; then
			exit 0
		fi
		fail "$verify_output"
	fi
	offset=$((offset + entry_signature_size))
done

fail "the signature block has no signature of the key"
