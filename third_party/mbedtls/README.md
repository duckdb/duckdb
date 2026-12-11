In order to bump mbedtls, we can run the helper script to download a new version and copy over existing files:

```
python inline_mbedtls.py
```

We then need to make it work in C++. We have a diff available that fixes these issues for the current version. It is possible / likely this does not map 1-1 to the new version, so rejects might need to be handled.

```
git apply inline_mbedtls.diff --reject
git apply inline_mbedtls_cpp17.diff --reject
```

It is recommended to test regular compilation.

`slh_dsa.cpp` is not part of mbedtls: it verifies SLH-DSA (FIPS 205) signatures, which mbedtls 3.6 does not have, using the SHA-256 and SHA-512 of mbedtls. Bumping mbedtls does not touch it.
