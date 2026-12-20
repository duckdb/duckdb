CREATE TABLE strings AS
SELECT
    i AS id,
    -- already in all four forms, and ASCII, which is the common case
    repeat('the quick brown fox ', 2) || i::VARCHAR || repeat(' jumps over the lazy dog', 2) AS ascii,
    -- not ASCII but already in all four forms
    repeat('Привет мир ', 2) || i::VARCHAR || repeat(' как дела сегодня', 2) AS russian,
    -- composed: NFD and NFKD decompose it
    repeat('café résumé ', 2) || i::VARCHAR || repeat(' naïve Ångström', 2) AS latin_nfc,
    -- decomposed: NFC and NFKC compose it, which is the path that does not vectorize
    repeat('cafe' || chr(769) || ' re' || chr(769) || 'sume' || chr(769) || ' ', 2) || i::VARCHAR ||
        repeat(' nai' || chr(776) || 've A' || chr(778) || 'ngstro' || chr(776) || 'm', 2) AS latin_nfd,
    -- Hangul syllables, decomposed algorithmically and 2.4 times larger in NFD
    repeat('한국어 텍스트 ', 2) || i::VARCHAR || repeat(' 정규화 처리', 2) AS hangul,
    -- only the compatibility forms change these
    repeat('①②③ ﬁﬂ ', 2) || i::VARCHAR || repeat(' ㌀㌁ ²', 2) AS compat
FROM range(500000) t(i);
