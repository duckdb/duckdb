// Generated registry entries are maintained by scripts/generate_settings.py.
#include "duckdb/main/config.hpp"
#include "duckdb/main/settings.hpp"

namespace duckdb {

#define DUCKDB_SETTING(_PARAM)                                                                                         \
	{_PARAM::Name,                                                                                                     \
	 _PARAM::Description,                                                                                              \
	 _PARAM::InputType,                                                                                                \
	 nullptr,                                                                                                          \
	 nullptr,                                                                                                          \
	 nullptr,                                                                                                          \
	 nullptr,                                                                                                          \
	 nullptr,                                                                                                          \
	 _PARAM::Scope,                                                                                                    \
	 _PARAM::DefaultValue,                                                                                             \
	 nullptr,                                                                                                          \
	 _PARAM::SettingIndex,                                                                                             \
	 _PARAM::IsDebug,                                                                                                  \
	 _PARAM::IsDeprecated,                                                                                             \
	 Settings::GetDefaultValue<_PARAM>}
#define DUCKDB_SETTING_CALLBACK(_PARAM)                                                                                \
	{_PARAM::Name,                                                                                                     \
	 _PARAM::Description,                                                                                              \
	 _PARAM::InputType,                                                                                                \
	 nullptr,                                                                                                          \
	 nullptr,                                                                                                          \
	 nullptr,                                                                                                          \
	 nullptr,                                                                                                          \
	 nullptr,                                                                                                          \
	 _PARAM::Scope,                                                                                                    \
	 _PARAM::DefaultValue,                                                                                             \
	 _PARAM::OnSet,                                                                                                    \
	 _PARAM::SettingIndex,                                                                                             \
	 _PARAM::IsDebug,                                                                                                  \
	 _PARAM::IsDeprecated,                                                                                             \
	 Settings::GetDefaultValue<_PARAM>}
#define DUCKDB_SETTING_DEFAULT_FUNCTION(_PARAM)                                                                        \
	{_PARAM::Name,      _PARAM::Description,                                                                           \
	 _PARAM::InputType, nullptr,                                                                                       \
	 nullptr,           nullptr,                                                                                       \
	 nullptr,           nullptr,                                                                                       \
	 _PARAM::Scope,     nullptr,                                                                                       \
	 _PARAM::OnSet,     _PARAM::SettingIndex,                                                                          \
	 _PARAM::IsDebug,   _PARAM::IsDeprecated,                                                                          \
	 nullptr,           _PARAM::GetDefaultValue}
#define DUCKDB_GLOBAL(_PARAM)                                                                                          \
	{                                                                                                                  \
	    _PARAM::Name,                                                                                                  \
	    _PARAM::Description,                                                                                           \
	    _PARAM::InputType,                                                                                             \
	    _PARAM::SetGlobal,                                                                                             \
	    nullptr,                                                                                                       \
	    _PARAM::ResetGlobal,                                                                                           \
	    nullptr,                                                                                                       \
	    _PARAM::GetSetting,                                                                                            \
	    SettingScopeTarget::INVALID,                                                                                   \
	    nullptr,                                                                                                       \
	    nullptr,                                                                                                       \
	    optional_idx(),                                                                                                \
	    _PARAM::IsDebug,                                                                                               \
	    _PARAM::IsDeprecated}
#define DUCKDB_LOCAL(_PARAM)                                                                                           \
	{_PARAM::Name,       _PARAM::Description, _PARAM::InputType,           nullptr, _PARAM::SetLocal, nullptr,         \
	 _PARAM::ResetLocal, _PARAM::GetSetting,  SettingScopeTarget::INVALID, nullptr, nullptr,          optional_idx(),  \
	 _PARAM::IsDebug,    _PARAM::IsDeprecated}
#define DUCKDB_GLOBAL_LOCAL(_PARAM)                                                                                    \
	{_PARAM::Name,                                                                                                     \
	 _PARAM::Description,                                                                                              \
	 _PARAM::InputType,                                                                                                \
	 _PARAM::SetGlobal,                                                                                                \
	 _PARAM::SetLocal,                                                                                                 \
	 _PARAM::ResetGlobal,                                                                                              \
	 _PARAM::ResetLocal,                                                                                               \
	 _PARAM::GetSetting,                                                                                               \
	 SettingScopeTarget::INVALID,                                                                                      \
	 nullptr,                                                                                                          \
	 nullptr,                                                                                                          \
	 optional_idx(),                                                                                                   \
	 _PARAM::IsDebug,                                                                                                  \
	 _PARAM::IsDeprecated}
#define FINAL_SETTING                                                                                                  \
	{nullptr, nullptr, nullptr,        nullptr, nullptr, nullptr, nullptr, nullptr, SettingScopeTarget::INVALID,       \
	 nullptr, nullptr, optional_idx(), false,   false}

#define DUCKDB_SETTING_ALIAS(_ALIAS, _PARAM) {_ALIAS, _PARAM::Name}
#define FINAL_ALIAS                          {nullptr, nullptr}

static const ConfigurationOption internal_options[] = {

    DUCKDB_GLOBAL(AccessModeSetting),
    DUCKDB_LOCAL(ActiveGrammarExtensionsSetting),
    DUCKDB_SETTING_CALLBACK(AllocatorBackgroundThreadsSetting),
    DUCKDB_SETTING_CALLBACK(AllocatorBulkDeallocationFlushThresholdSetting),
    DUCKDB_SETTING_CALLBACK(AllocatorFlushThresholdSetting),
    DUCKDB_SETTING_CALLBACK(AllowCommunityExtensionsSetting),
    DUCKDB_SETTING_CALLBACK(AllowExtensionRepositoriesSetting),
    DUCKDB_SETTING(AllowExtensionsMetadataMismatchSetting),
    DUCKDB_SETTING_CALLBACK(AllowParserOverrideExtensionSetting),
    DUCKDB_GLOBAL(AllowPersistentSecretsSetting),
    DUCKDB_SETTING_CALLBACK(AllowUnredactedSecretsSetting),
    DUCKDB_SETTING_CALLBACK(AllowUnsignedExtensionsSetting),
    DUCKDB_GLOBAL(AllowedConfigsSetting),
    DUCKDB_GLOBAL(AllowedDirectoriesSetting),
    DUCKDB_GLOBAL(AllowedPathsSetting),
    DUCKDB_SETTING(ApproximateJoinOrderThresholdSetting),
    DUCKDB_SETTING(ArrowLargeBufferSizeSetting),
    DUCKDB_SETTING(ArrowLosslessConversionSetting),
    DUCKDB_SETTING(ArrowOutputListViewSetting),
    DUCKDB_SETTING_CALLBACK(ArrowOutputVersionSetting),
    DUCKDB_SETTING(AsofLoopJoinThresholdSetting),
    DUCKDB_SETTING_DEFAULT_FUNCTION(AsyncThreadsSetting),
    DUCKDB_SETTING(AutoCheckpointSkipWalThresholdSetting),
    DUCKDB_SETTING(AutoinstallExtensionRepositorySetting),
    DUCKDB_SETTING(AutoinstallKnownExtensionsSetting),
    DUCKDB_SETTING(AutoloadKnownExtensionsSetting),
    DUCKDB_SETTING_CALLBACK(BufferManagerTrackEvictionTimestampsSetting),
    DUCKDB_SETTING(CacheLocalFilesSetting),
    DUCKDB_SETTING(CatalogErrorMaxSchemasSetting),
    DUCKDB_SETTING_CALLBACK(CheckpointOnDetachSetting),
    DUCKDB_SETTING(CheckpointOnShutdownSetting),
    DUCKDB_SETTING_CALLBACK(CheckpointThresholdSetting),
    DUCKDB_LOCAL(CurrentDialectSetting),
    DUCKDB_SETTING_CALLBACK(CurrentTransactionInvalidationPolicySetting),
    DUCKDB_SETTING(CustomExtensionRepositorySetting),
    DUCKDB_SETTING_CALLBACK(CustomUserAgentSetting),
    DUCKDB_SETTING(DebugAbortOnWalFailureSetting),
    DUCKDB_SETTING(DebugAsofIejoinSetting),
    DUCKDB_SETTING_CALLBACK(DebugCheckpointAbortSetting),
    DUCKDB_SETTING(DebugCheckpointScanSleepMsSetting),
    DUCKDB_SETTING(DebugCheckpointSleepMsSetting),
    DUCKDB_SETTING_CALLBACK(DebugDeltaOnlyVariantEncodingEnabledSetting),
    DUCKDB_SETTING(DebugDisableOptimizerSetting),
    DUCKDB_SETTING(EnableCachingOperatorsSetting),
    DUCKDB_SETTING(DebugEvictionQueueSleepMicroSecondsSetting),
    DUCKDB_SETTING(DebugFileDescriptorLimitSetting),
    DUCKDB_SETTING_CALLBACK(ForceBitpackingModeSetting),
    DUCKDB_SETTING(DebugForceBloomFilterReplicationSetting),
    DUCKDB_SETTING(DebugForceCheckpointSetting),
    DUCKDB_SETTING(DebugForceCommitFailureSetting),
    DUCKDB_SETTING(DebugForceCommitRevertFailureSetting),
    DUCKDB_SETTING(DebugForceExternalSetting),
    DUCKDB_SETTING(DebugForceFetchRowSetting),
    DUCKDB_SETTING(DebugForceFlushAppendFailureSetting),
    DUCKDB_SETTING_CALLBACK(ForceMbedtlsUnsafeSetting),
    DUCKDB_SETTING(DebugForceNoCrossProductSetting),
    DUCKDB_SETTING(ForceUpdateToDelAndInsertSetting),
    DUCKDB_SETTING_CALLBACK(ForceVariantShredding),
    DUCKDB_SETTING(DebugForceWalFsyncFailureSetting),
    DUCKDB_SETTING_CALLBACK(DebugInitializeSetting),
    DUCKDB_SETTING(DebugLocalFileSystemDelayMsSetting),
    DUCKDB_SETTING_CALLBACK(DebugOrderVerificationSetting),
    DUCKDB_SETTING_CALLBACK(DebugPhysicalTableScanExecutionStrategySetting),
    DUCKDB_SETTING(DebugSkipCheckpointOnCommitSetting),
    DUCKDB_SETTING(DebugVariantKeyEncodingVersionSetting),
    DUCKDB_SETTING_CALLBACK(DebugVerificationModeSetting),
    DUCKDB_SETTING(DebugVerificationProjectionSetting),
    DUCKDB_SETTING(DebugVerifyAggregateStateExportSetting),
    DUCKDB_SETTING(DebugVerifyBlocksSetting),
    DUCKDB_SETTING(DebugVerifyColumnBindingsSetting),
    DUCKDB_SETTING_CALLBACK(DebugVerifyProgressSetting),
    DUCKDB_SETTING(DebugVerifyProgressIgnoreSetting),
    DUCKDB_SETTING(DebugVerifySerializerSetting),
    DUCKDB_SETTING_CALLBACK(DebugVerifyStatementSetting),
    DUCKDB_SETTING(DebugVerifyStatsSetting),
    DUCKDB_SETTING_CALLBACK(DebugVerifyVectorSetting),
    DUCKDB_SETTING(DebugWalFsyncSleepMsSetting),
    DUCKDB_SETTING_CALLBACK(DebugWindowModeSetting),
    DUCKDB_SETTING_CALLBACK(DefaultBlockSizeSetting),
    DUCKDB_SETTING_CALLBACK(DefaultCollationSetting),
    DUCKDB_GLOBAL(DefaultGrammarExtensionsSetting),
    DUCKDB_SETTING_CALLBACK(DefaultNullOrderSetting),
    DUCKDB_SETTING_CALLBACK(DefaultOrderSetting),
    DUCKDB_GLOBAL(DefaultSecretStorageSetting),
    DUCKDB_SETTING_CALLBACK(DefaultTransactionInvalidationPolicySetting),
    DUCKDB_SETTING(DelimJoinAsCteSetting),
    DUCKDB_SETTING_CALLBACK(DialectCompatibilityModeSetting),
    DUCKDB_SETTING_CALLBACK(DisableDatabaseInvalidationSetting),
    DUCKDB_SETTING(DisableTimestamptzCastsSetting),
    DUCKDB_SETTING_CALLBACK(DisabledCompressionMethodsSetting),
    DUCKDB_GLOBAL(DisabledFilesystemsSetting),
    DUCKDB_GLOBAL(DisabledLogTypes),
    DUCKDB_SETTING_CALLBACK(DisabledOptimizersSetting),
    DUCKDB_SETTING_CALLBACK(DuckDBAPISetting),
    DUCKDB_SETTING(DynamicOrFilterThresholdSetting),
    DUCKDB_GLOBAL(EnableBlockAllocatorSetting),
    DUCKDB_SETTING_CALLBACK(EnableExternalAccessSetting),
    DUCKDB_SETTING_CALLBACK(EnableExternalFileCacheSetting),
    DUCKDB_SETTING(EnableFSSTVectorsSetting),
    DUCKDB_SETTING(EnableHTTPMetadataCacheSetting),
    DUCKDB_GLOBAL(EnableLogging),
    DUCKDB_SETTING(EnableMacroDependenciesSetting),
    DUCKDB_SETTING(EnableObjectCacheSetting),
    DUCKDB_SETTING(EnableOptimisticWriteSetting),
    DUCKDB_SETTING(EnableOptimizerSetting),
    DUCKDB_LOCAL(EnableProfilingSetting),
    DUCKDB_SETTING_CALLBACK(EnableProgressBarSetting),
    DUCKDB_SETTING_CALLBACK(EnableProgressBarPrintSetting),
    DUCKDB_SETTING(EnableViewDependenciesSetting),
    DUCKDB_GLOBAL(EnabledLogTypes),
    DUCKDB_SETTING(ErrorOnDivisionByZeroSetting),
    DUCKDB_SETTING(ErrorsAsJSONSetting),
    DUCKDB_SETTING(ExperimentalMetadataReuseSetting),
    DUCKDB_SETTING_CALLBACK(ExplainOutputSetting),
    DUCKDB_SETTING_CALLBACK(ExtensionDirectoriesSetting),
    DUCKDB_SETTING(ExtensionDirectorySetting),
    DUCKDB_SETTING_CALLBACK(ExtensionRepositoryDirectorySetting),
    DUCKDB_SETTING_CALLBACK(ExternalFileCacheLocalMaxBlockSizeSetting),
    DUCKDB_SETTING_CALLBACK(ExternalFileCacheRemoteMaxBlockSizeSetting),
    DUCKDB_SETTING_CALLBACK(ExternalFileCacheRemoteMinBlockSizeSetting),
    DUCKDB_SETTING_CALLBACK(ExternalFileCacheRequestSizingSetting),
    DUCKDB_SETTING(ExternalFileCacheSpillSetting),
    DUCKDB_SETTING_CALLBACK(ExternalThreadsSetting),
    DUCKDB_SETTING(FileSearchPathSetting),
    DUCKDB_SETTING(ForceColumnMetadataReuseSetting),
    DUCKDB_SETTING_CALLBACK(ForceCompressionSetting),
    DUCKDB_SETTING_CALLBACK(FsyncModeSetting),
    DUCKDB_SETTING(GeometryMinimumShreddingSize),
    DUCKDB_SETTING_CALLBACK(HomeDirectorySetting),
    DUCKDB_GLOBAL(HTTPClientPoolCapacitySetting),
    DUCKDB_SETTING_DEFAULT_FUNCTION(HTTPProxySetting),
    DUCKDB_SETTING(HTTPProxyPasswordSetting),
    DUCKDB_SETTING(HTTPProxyUsernameSetting),
    DUCKDB_SETTING(HTTPRetryQuotaThrottledSetting),
    DUCKDB_SETTING(HTTPRetryThrottledWaitMsSetting),
    DUCKDB_SETTING(IeeeFloatingPointOpsSetting),
    DUCKDB_SETTING(IgnoreUnknownCrsSetting),
    DUCKDB_SETTING(ImmediateTransactionModeSetting),
    DUCKDB_SETTING_CALLBACK(ImplicitLateralSubqueriesSetting),
    DUCKDB_SETTING(IndexScanMaxCountSetting),
    DUCKDB_SETTING_CALLBACK(IndexScanPercentageSetting),
    DUCKDB_SETTING_CALLBACK(InitialColumnSegmentSizeSetting),
    DUCKDB_SETTING(IntegerDivisionSetting),
    DUCKDB_SETTING_CALLBACK(LambdaSyntaxSetting),
    DUCKDB_SETTING(LateMaterializationMaxRowsSetting),
    DUCKDB_SETTING(LegacyDisableNullTypeSetting),
    DUCKDB_SETTING(LegacyMetricsFormatSetting),
    DUCKDB_SETTING(LockConfigurationSetting),
    DUCKDB_SETTING_CALLBACK(LogQueryPathSetting),
    DUCKDB_GLOBAL(LoggingLevel),
    DUCKDB_GLOBAL(LoggingMode),
    DUCKDB_GLOBAL(LoggingSink),
    DUCKDB_GLOBAL(LoggingStorage),
    DUCKDB_SETTING(MatchRecognizeMaxStatesSetting),
    DUCKDB_SETTING(MaxDecimalWidthSetting),
    DUCKDB_SETTING(MaxExecutionTimeSetting),
    DUCKDB_SETTING(MaxExpressionDepthSetting),
    DUCKDB_SETTING_DEFAULT_FUNCTION(MaxMemorySetting),
    DUCKDB_SETTING_CALLBACK(MaxStreamingBufferSizeSetting),
    DUCKDB_GLOBAL(MaxTempDirectorySizeSetting),
    DUCKDB_SETTING(MaxVacuumTasksSetting),
    DUCKDB_SETTING(MergeJoinThresholdSetting),
    DUCKDB_SETTING(MetadataCompactionSetting),
    DUCKDB_SETTING(NestedLoopJoinThresholdSetting),
    DUCKDB_SETTING(OldImplicitCastingSetting),
    DUCKDB_LOCAL(OperatorMemoryLimitSetting),
    DUCKDB_SETTING(OrderByNonIntegerLiteralSetting),
    DUCKDB_SETTING_CALLBACK(OrderedAggregateThresholdSetting),
    DUCKDB_SETTING(PartitionedWriteFlushThresholdSetting),
    DUCKDB_SETTING(PartitionedWriteMaxOpenFilesSetting),
    DUCKDB_SETTING(PasswordSetting),
    DUCKDB_SETTING_CALLBACK(PerfectHtThresholdSetting),
    DUCKDB_SETTING_CALLBACK(PinThreadsSetting),
    DUCKDB_SETTING(PivotFilterThresholdSetting),
    DUCKDB_SETTING(PivotLimitSetting),
    DUCKDB_SETTING(PreferRangeJoinsSetting),
    DUCKDB_SETTING_CALLBACK(PreserveIdentifierCaseSetting),
    DUCKDB_SETTING(PreserveInsertionOrderSetting),
    DUCKDB_SETTING(ProduceArrowStringViewSetting),
    DUCKDB_SETTING_CALLBACK(ProfilingCoverageSetting),
    DUCKDB_LOCAL(ProfilingModeSetting),
    DUCKDB_SETTING_CALLBACK(ProfilingOutputSetting),
    DUCKDB_SETTING_CALLBACK(ProfilingRendererSettingsSetting),
    DUCKDB_SETTING_CALLBACK(ProgressBarTimeSetting),
    DUCKDB_SETTING_CALLBACK(ReadAheadDepthSetting),
    DUCKDB_SETTING(RedactHttpLogsSetting),
    DUCKDB_SETTING_CALLBACK(RegexMatchOperatorSemanticsSetting),
    DUCKDB_SETTING(ScalarAggregateMergeThresholdSetting),
    DUCKDB_SETTING(ScalarSubqueryErrorOnMultipleRowsSetting),
    DUCKDB_SETTING(SchedulerProcessPartialSetting),
    DUCKDB_LOCAL(SchemaSetting),
    DUCKDB_LOCAL(SearchPathSetting),
    DUCKDB_GLOBAL(SecretDirectorySetting),
    DUCKDB_SETTING_CALLBACK(ShowBehaviorSetting),
    DUCKDB_GLOBAL(StandardVectorSizeSetting),
    DUCKDB_SETTING_CALLBACK(StorageBlockPrefetchSetting),
    DUCKDB_SETTING_CALLBACK(StorageCompatibilityVersionSetting),
    DUCKDB_SETTING_CALLBACK(TableFunctionIdentifierConversionSetting),
    DUCKDB_GLOBAL(TempDirectorySetting),
    DUCKDB_SETTING_CALLBACK(TempFileEncryptionSetting),
    DUCKDB_SETTING_DEFAULT_FUNCTION(ThreadsSetting),
    DUCKDB_SETTING_CALLBACK(TrackedMetricsSetting),
    DUCKDB_SETTING(TrimFreeBlocksSetting),
    DUCKDB_SETTING(UsernameSetting),
    DUCKDB_SETTING_CALLBACK(VacuumRebuildIndexesSetting),
    DUCKDB_SETTING_CALLBACK(ValidateExternalFileCacheSetting),
    DUCKDB_SETTING(VariantMinimumShreddingSizeSetting),
    DUCKDB_SETTING(WalAutocheckpointEntriesSetting),
    DUCKDB_SETTING_CALLBACK(WarningsAsErrorsSetting),
    DUCKDB_SETTING(WriteBufferRowGroupCountSetting),
    DUCKDB_GLOBAL(WriteBufferRowGroupMemoryLimitSetting),
    DUCKDB_SETTING(ZstdMinStringLengthSetting),
    FINAL_SETTING};

static const ConfigurationAlias setting_aliases[] = {
    DUCKDB_SETTING_ALIAS("__delta_only_variant_encoding_enabled", DebugDeltaOnlyVariantEncodingEnabledSetting),
    DUCKDB_SETTING_ALIAS("enable_caching_operators", EnableCachingOperatorsSetting),
    DUCKDB_SETTING_ALIAS("force_bitpacking_mode", ForceBitpackingModeSetting),
    DUCKDB_SETTING_ALIAS("force_mbedtls_unsafe", ForceMbedtlsUnsafeSetting),
    DUCKDB_SETTING_ALIAS("force_update_to_del_and_insert", ForceUpdateToDelAndInsertSetting),
    DUCKDB_SETTING_ALIAS("force_variant_shredding", ForceVariantShredding),
    DUCKDB_SETTING_ALIAS("memory_limit", MaxMemorySetting),
    DUCKDB_SETTING_ALIAS("null_order", DefaultNullOrderSetting),
    DUCKDB_SETTING_ALIAS("profile_output", ProfilingOutputSetting),
    DUCKDB_SETTING_ALIAS("streaming_buffer_size", MaxStreamingBufferSizeSetting),
    DUCKDB_SETTING_ALIAS("user", UsernameSetting),
    DUCKDB_SETTING_ALIAS("wal_autocheckpoint", CheckpointThresholdSetting),
    DUCKDB_SETTING_ALIAS("worker_threads", ThreadsSetting),
    FINAL_ALIAS};

vector<ConfigurationOption> DBConfig::GetOptions() {
	vector<ConfigurationOption> options;
	for (idx_t index = 0; internal_options[index].name; index++) {
		options.push_back(internal_options[index]);
	}
	return options;
}

vector<ConfigurationAlias> DBConfig::GetAliases() {
	vector<ConfigurationAlias> aliases;
	for (idx_t index = 0; index < GetAliasCount(); index++) {
		aliases.push_back(setting_aliases[index]);
	}
	return aliases;
}

idx_t DBConfig::GetOptionCount() {
	return sizeof(internal_options) / sizeof(ConfigurationOption) - 1;
}

idx_t DBConfig::GetAliasCount() {
	return sizeof(setting_aliases) / sizeof(ConfigurationAlias) - 1;
}

vector<Identifier> DBConfig::GetOptionNames() {
	vector<Identifier> names;
	for (idx_t index = 0; internal_options[index].name; index++) {
		names.emplace_back(internal_options[index].name);
	}
	for (idx_t index = 0; setting_aliases[index].alias; index++) {
		names.emplace_back(setting_aliases[index].alias);
	}
	return names;
}

optional_ptr<const ConfigurationOption> DBConfig::GetOptionByIndex(idx_t target_index) {
	if (target_index >= GetOptionCount()) {
		return nullptr;
	}
	return internal_options + target_index;
}

optional_ptr<const ConfigurationAlias> DBConfig::GetAliasByIndex(idx_t target_index) {
	if (target_index >= GetAliasCount()) {
		return nullptr;
	}
	return setting_aliases + target_index;
}

static optional_ptr<const ConfigurationOption> FindOptionByName(const Identifier &name) {
	for (idx_t index = 0; internal_options[index].name; index++) {
		if (internal_options[index].name == name) {
			return internal_options + index;
		}
	}
	return nullptr;
}

optional_ptr<const ConfigurationOption> DBConfig::GetOptionByName(const Identifier &name) {
	auto option = FindOptionByName(name);
	if (option) {
		return option;
	}
	for (idx_t index = 0; setting_aliases[index].alias; index++) {
		if (setting_aliases[index].alias == name) {
			return FindOptionByName(setting_aliases[index].setting_name);
		}
	}
	return nullptr;
}

} // namespace duckdb
