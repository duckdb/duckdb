#!/bin/bash

# Creates the files in this directory, which the tests of SLH-DSA signatures and of the signature block of extensions
# read. Requires OpenSSL 3.5 or later (the first version with SLH-DSA) and python3. The private keys are not kept.
#
#   sha2_<set>.public.pem     : an SLH-DSA public key of each supported parameter set
#   sha2_<set>.signature      : the signature of `message` with that key and the context string "duckdb_extension"
#   sha2_128f.public.pem      : a key of a parameter set that is not supported
#   extension.rsa.public.pem  : the RSA key that signed the extension of the signature check test
#   extension.rsa.signature   : its signature
#   extension.signature_block : the signature block of that extension, signed with the sha2_128s key
#
# The extension of the signature check test is not kept: the test builds the same bytes.

set -euo pipefail

cd "$(dirname "$(readlink -f "$0")")"
scripts_dir="../../../scripts"
work_dir=$(mktemp -d "${TMPDIR:-/tmp}/duckdb-slh-dsa-test-files.XXXXXX")

cleanup() {
	rm -rf "$work_dir"
}

trap cleanup EXIT

rm -f message ./*.pem ./*.signature ./*.signature_block

printf 'DuckDB extensions are signed' > message

for parameter_set in 128s 192s 256s 128f; do
	openssl genpkey -algorithm "SLH-DSA-SHA2-$parameter_set" -out "$work_dir/sha2_$parameter_set.pem"
	openssl pkey -in "$work_dir/sha2_$parameter_set.pem" -pubout -out "sha2_$parameter_set.public.pem"
	if [ "$parameter_set" != "128f" ]; then
		openssl pkeyutl -sign -in message -inkey "$work_dir/sha2_$parameter_set.pem" \
			-pkeyopt context-string:duckdb_extension -out "sha2_$parameter_set.signature"
	fi
done

# the extension of the signature check test, without its RSA signature: a binary of 100 bytes short of 3 MiB, so that
# the hashed chunks of the signatures differ at the end, followed by 256 bytes of metadata
python3 -c "
import sys
sys.stdout.buffer.write(bytes(i % 251 for i in range(3 * 1024 * 1024 - 100)))
sys.stdout.buffer.write(bytes(255 - i for i in range(256)))
" > "$work_dir/extension"
binary_size=$((3 * 1024 * 1024 - 100))

"$scripts_dir/extension-add-signature-block.sh" "$work_dir/extension" "$work_dir/sha2_128s.pem"
tail -c +$((binary_size + 1)) "$work_dir/extension" | head -c 7886 > extension.signature_block

openssl genrsa -out "$work_dir/rsa.pem" 2048
openssl rsa -in "$work_dir/rsa.pem" -pubout -out extension.rsa.public.pem
"$scripts_dir/compute-extension-hash.sh" "$work_dir/extension" > "$work_dir/hash"
openssl pkeyutl -sign -in "$work_dir/hash" -inkey "$work_dir/rsa.pem" -pkeyopt digest:sha256 \
	-out extension.rsa.signature
