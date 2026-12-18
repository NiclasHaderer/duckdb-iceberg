#include "catalog/rest/iceberg_load_table_cache.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "common/iceberg_utils.hpp"

#include <type_traits>

namespace duckdb {

template <class RESPONSE>
shared_ptr<const RESPONSE> IcebergLoadCache<RESPONSE>::Lookup(ClientContext &context, const Key &key) {
	// Only check cache if MAX_TABLE_STALENESS option is set
	if (!max_staleness.IsValid() || !max_staleness.GetIndex()) {
		return nullptr;
	}
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto it = entries.find(key);
	if (it == entries.end() || IcebergUtils::GetTransactionStartTimeMS(context) > it->second.expires_at) {
		return nullptr;
	}
	return it->second.result;
}

template <class RESPONSE>
void IcebergLoadCache<RESPONSE>::Store(const Key &key, Response result, string etag) {
	pending.erase(key);
	entries.erase(key);
	if (!result) {
		return;
	}
	// Only tables need expired responses for ETag revalidation and identity-based invalidation.
	auto expires_at = system_clock::time_point::min();
	if (max_staleness.IsValid() && max_staleness.GetIndex() > 0) {
		expires_at = system_clock::now() + std::chrono::microseconds(max_staleness.GetIndex());
	} else if (std::is_same<RESPONSE, IcebergLoadedView>::value) {
		return;
	}
	auto epoch_micros = timestamp_t(duration_cast<microseconds>(expires_at.time_since_epoch()).count());
	entries.emplace(key,
	                Entry {timestamp_ms_t(Timestamp::GetEpochMs(epoch_micros)), std::move(result), std::move(etag)});
}

template class IcebergLoadCache<IcebergLoadTableResponse>;
template class IcebergLoadCache<IcebergLoadedView>;

void LoadTableResultCache::EvictIfCurrent(const IcebergTable &table) {
	EvictIfCurrent(table.GetEntryId(), table.initialization_source.get());
}

void LoadTableResultCache::EvictIfCurrent(const IcebergEntryId &table_id,
                                          optional_ptr<const IcebergLoadedTable> initialization_source) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	// Even without a matching cached payload, a pre-write fetch must not repopulate the cache.
	pending.erase(table_id);
	auto it = entries.find(table_id);
	if (it != entries.end() && it->second.result.get() == initialization_source.get()) {
		entries.erase(it);
	}
}

} // namespace duckdb
