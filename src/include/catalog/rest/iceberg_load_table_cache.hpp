//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/rest/iceberg_load_table_cache.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "catalog/iceberg_load_cache.hpp"

#include "catalog/rest/iceberg_table_metadata_cache.hpp"
#include "catalog/rest/iceberg_rest_options.hpp"

namespace duckdb {

struct IcebergTable;

//! The LoadTable responses of a REST catalog: the MAX_TABLE_STALENESS cache, and the ETags that revalidate them.
//! It belongs to the REST backend.
class LoadTableResultCache : public IcebergLoadCache<IcebergLoadTableResponse> {
public:
	explicit LoadTableResultCache(IcebergRestOptions &options) : IcebergLoadCache(options.max_table_staleness_micros) {
	}

	//! Evict only if the table was initialized from the result that is still cached for its key.
	void EvictIfCurrent(const IcebergTable &table);
	void EvictIfCurrent(const IcebergEntryId &table_id, optional_ptr<const IcebergLoadedTable> initialization_source);
};

} // namespace duckdb
