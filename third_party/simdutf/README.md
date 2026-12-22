# simdutf

Vendored copy of [simdutf](https://github.com/simdutf/simdutf), used for Unicode
normalization (`nfc_normalize` and friends).

| | |
|---|---|
| version | 9.5.1 |
| commit | `9aebad57fcd6d46681982490a2b7aec54db567e3` |
| source | https://github.com/dzfrias/simdutf, branch `normalization-testing` |

Normalization is not in upstream simdutf yet; it is proposed in
[simdutf#999](https://github.com/simdutf/simdutf/pull/999).

## Regenerating

The two files here are simdutf's single-header amalgamation, trimmed to the
features DuckDB uses: UTF-8, ASCII and all four normalization forms. UTF-16,
UTF-32, Latin-1, base64 and encoding detection are left out, which leaves the
normalization tables as the bulk of the object file.

`singleheader/amalgamate.py` selects features through `parse_args`, and has no
flag for normalization, so the feature set is passed in directly:

```python
import amalgamate  # simdutf/singleheader/amalgamate.py
original = amalgamate.parse_args
amalgamate.parse_args = lambda: (original()[0], {
    "SIMDUTF_FEATURE_UTF8",
    "SIMDUTF_FEATURE_ASCII",
    "SIMDUTF_FEATURE_NORMALIZATION",
    "SIMDUTF_FEATURE_NFD",
    "SIMDUTF_FEATURE_NFKD",
    "SIMDUTF_FEATURE_NFC",
    "SIMDUTF_FEATURE_NFKC",
})
amalgamate.main()
```

Then copy `simdutf.h` to `include/` and `simdutf.cpp` here.
