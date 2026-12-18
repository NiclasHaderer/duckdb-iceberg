
#pragma once

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/thread_annotation.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "catalog/iceberg_catalog_backend.hpp"

namespace duckdb {
struct CreateTableInfo;
struct DropInfo;
class IcebergSchemaEntry;
class IcebergTransaction;
class TableFunctionBinder;

class IcebergTableSet {
public:
	explicit IcebergTableSet(IcebergSchemaEntry &schema);

public:
	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, const EntryLookupInfo &lookup);
	void Scan(ClientContext &context, CatalogType type, const std::function<void(CatalogEntry &)> &callback);
	void ScanTables(ClientContext &context, const std::function<void(IcebergTable &)> &callback);
	bool Refresh(ClientContext &context, bool &retry);
	void Invalidate();
	void PublishCommitted(const IcebergTable &table);
	void SetView(const string &name, shared_ptr<ViewCatalogEntry> view);
	void DropEntry(ClientContext &context, DropInfo &info, bool delete_entry);
	void RenameEntry(const string &name, const string &new_name, IcebergTable &&new_table);
	static IcebergTable &CreateNewEntry(ClientContext &context, IcebergCatalog &catalog, IcebergSchemaEntry &schema,
	                                    CreateTableInfo &info);
	static void ReplaceDefinition(ClientContext &context, IcebergTable &table_info, const CreateTableInfo &info);
	static Value ParseTableProperty(TableFunctionBinder &binder, ClientContext &context, const ParsedExpression &expr,
	                                const string &property_name, const LogicalType &type);

private:
	bool ApplyLoadResult(ClientContext &context, const shared_ptr<IcebergTable> &table,
	                     IcebergLoadTableOp::Result result, IcebergTableLoad &load);
	CatalogEntry &GetScanEntry(IcebergTable &table_info) const DUCKDB_REQUIRES(entry_lock);
	IcebergTableSchemaVersion &GetOrCreateDummy(IcebergTable &table_info) const DUCKDB_REQUIRES(entry_lock);
	void LoadEntriesInternal(ClientContext &context) DUCKDB_REQUIRES(entry_lock);
	void ApplyListResult(const vector<IcebergListedEntry> &tables) DUCKDB_REQUIRES(entry_lock);
	shared_ptr<IcebergTable> CreateEntryInternal(const string &name, IcebergTable &&table,
	                                             shared_ptr<IcebergTable> &old_entry) DUCKDB_REQUIRES(entry_lock);

public:
	//! Returns true if the table was filled from the cache or a successful LoadTable request.
	bool FillEntry(ClientContext &context, const shared_ptr<IcebergTable> &table);

	//! View operations
	optional_ptr<CatalogEntry> GetViewEntry(ClientContext &context, const string &view_name);

public:
	IcebergSchemaEntry &schema;
	Catalog &catalog;

private:
	void ScanViews(ClientContext &context, const std::function<void(CatalogEntry &)> &callback);
	const unordered_set<string> &LoadViewEntries(ClientContext &context);
	unique_ptr<ViewCatalogEntry> LoadViewEntry(ClientContext &context, const string &name,
	                                           IcebergLoadViewOp::Result result, bool listing);
	//! True when transaction-local state decides the lookup, including a deleted view with a null entry.
	bool TryGetLocalViewEntry(ClientContext &context, const string &view_name, optional_ptr<CatalogEntry> &entry);
	const unordered_set<string> &ApplyViewListResult(ClientContext &context, vector<IcebergListedEntry> views);
	optional_ptr<CatalogEntry> ApplyViewLoadResult(ClientContext &context, const string &view_name,
	                                               IcebergLoadViewOp::Result result);

	annotated_mutex entry_lock;
	unordered_map<string, shared_ptr<IcebergTable>> entries DUCKDB_GUARDED_BY(entry_lock);
	unordered_map<string, shared_ptr<ViewCatalogEntry>> listed_views DUCKDB_GUARDED_BY(entry_lock);
	idx_t table_changes DUCKDB_GUARDED_BY(entry_lock) = 0;
	idx_t view_changes DUCKDB_GUARDED_BY(entry_lock) = 0;
	bool listed_tables DUCKDB_GUARDED_BY(entry_lock) = false;
};

} // namespace duckdb
