#include "catalog/rest/iceberg_table_set.hpp"
#include "catalog/rest/iceberg_view_entry.hpp"

#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/common/enums/http_status_code.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/planner/expression_binder/table_function_binder.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/common/deque.hpp"

#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/api/catalog_utils.hpp"
#include "common/iceberg_constants.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_request_executor.hpp"
#include "catalog/rest/iceberg_table_prefetch.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/storage/authorization/sigv4.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/storage/authorization/oauth2.hpp"
#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "core/metadata/partition/iceberg_partition_spec.hpp"
#include "catalog/rest/transaction/iceberg_transaction_update.hpp"
#include "iceberg_options.hpp"

namespace duckdb {

IcebergTableSet::IcebergTableSet(IcebergSchemaEntry &schema) : schema(schema), catalog(schema.ParentCatalog()) {
}

bool IcebergTableSet::FillEntry(ClientContext &context, const shared_ptr<IcebergTable> &table) {
	auto &backend = catalog.Cast<IcebergCatalog>().GetBackend();
	if (auto cache = backend.GetTableCache()) {
		auto cached = cache->GetCachedTable(context, table->GetEntryId());
		if (cached) {
			// Use the cached result instead of making a new request
			table->InitializeFromCatalogResponse(context, std::move(cached));
			return true;
		}
	}
	auto &transaction = IcebergTransaction::Get(context, catalog);
	if (auto prefetch = transaction.TryGetTablePrefetch()) {
		IcebergLoadTableOp::Result prefetched;
		shared_ptr<IcebergTableLoad> prefetched_load;
		if (prefetch->TryTakeResult(table->GetEntryId(), prefetched, prefetched_load)) {
			return ApplyLoadResult(context, table, std::move(prefetched), *prefetched_load);
		}
	}
	auto load = backend.CreateTableLoad(table->GetEntryId());
	return ApplyLoadResult(context, table, load->Execute(context), *load);
}

bool IcebergTableSet::ApplyLoadResult(ClientContext &context, const shared_ptr<IcebergTable> &table,
                                      IcebergLoadTableOp::Result result, IcebergTableLoad &load) {
	if (result.error) {
		// A missing table is reported as "does not exist". Surface every other error, including a table that
		// exists but isn't an Iceberg table, and refused or failed requests
		if (result.error->status == IcebergCatalogStatus::NOT_FOUND) {
			annotated_lock_guard<annotated_mutex> guard(entry_lock);
			if (load.PublishMissing()) {
				UpdateEntry(table->name, CatalogType::TABLE_ENTRY, nullptr);
			}
			return false;
		}
		result.error->Throw();
	}
	table->InitializeFromCatalogResponse(context, std::move(result.value));
	annotated_lock_guard<annotated_mutex> guard(entry_lock);
	table->initialization_source = load.Publish(std::move(table->initialization_source));
	if (table->initialization_source || !catalog.Cast<IcebergCatalog>().GetBackend().GetTableCache()) {
		UpdateEntry(table->name, CatalogType::TABLE_ENTRY, TableEntry(table));
	}
	return true;
}

namespace {

class ListedIcebergView : public ViewCatalogEntry {
public:
	using ViewCatalogEntry::ViewCatalogEntry;
};

// COPY and EXPORT request GetInfo() on the entry returned by a scan. Only transaction-local
// placeholders can keep the context needed to resolve the definition at that point.
class LazyIcebergViewEntry : public ViewCatalogEntry {
public:
	LazyIcebergViewEntry(ClientContext &context, IcebergSchemaEntry &schema, CreateViewInfo &info)
	    : ViewCatalogEntry(schema.ParentCatalog(), schema, info), context(context) {
	}

	unique_ptr<CreateInfo> GetInfo() const override {
		return Resolve().GetInfo();
	}

	const SelectStatement &GetQuery() override {
		return Resolve().GetQuery();
	}

	string ToSQL() const override {
		return {};
	}

private:
	ViewCatalogEntry &Resolve() const {
		auto entry = schema.Cast<IcebergSchemaEntry>().tables.GetViewEntry(context, name.GetIdentifierName());
		if (!entry) {
			throw CatalogException("Iceberg view '%s' does not exist", name);
		}
		return entry->Cast<ViewCatalogEntry>();
	}

	ClientContext &context;
};

shared_ptr<ViewCatalogEntry> MakeLazyView(ClientContext &context, IcebergSchemaEntry &schema, const string &name) {
	CreateViewInfo info(schema, Identifier(name));
	info.names.emplace_back("__");
	info.types.push_back(LogicalType::UNKNOWN);
	return make_shared_ptr<LazyIcebergViewEntry>(context, schema, info);
}

//! Listings that catalog discovery skips are refused quietly, with a warning in the log
void WarnRefusedListing(ClientContext &context, const IcebergCatalogError &error) {
	DUCKDB_LOG_WARNING(context, "Iceberg catalog refused a listing: %s", error.error.RawMessage());
}

IcebergListEntriesOp::Result ListEntries(ClientContext &context, IcebergRequestExecutor &executor,
                                         IcebergSchemaEntry &schema, CatalogType type, bool explicit_lookup) {
	auto kind = type == CatalogType::TABLE_ENTRY ? IcebergEntryKind::TABLE : IcebergEntryKind::VIEW;
	// The request owns its namespace; workers never access or mutate this table set.
	auto result = executor.Schedule(IcebergListEntriesOp {IcebergNamespace(schema.namespace_items), kind});
	IcebergListEntriesOp::Result listing;
	try {
		listing = executor.WaitAndTakeResult(*result);
	} catch (std::exception &ex) {
		context.InterruptCheck();
		ErrorData error(ex);
		if (kind != IcebergEntryKind::VIEW || explicit_lookup ||
		    (error.Type() != ExceptionType::HTTP && error.Type() != ExceptionType::IO)) {
			throw;
		}
		DUCKDB_LOG_WARNING(context, "Could not list Iceberg views in '%s': %s", schema.GetNamespaceKey(),
		                   error.RawMessage());
		return IcebergCatalogError(IcebergCatalogStatus::FAILED, std::move(error));
	}
	context.InterruptCheck();
	if (listing.error) {
		// Catalog discovery can skip inaccessible schemas; explicit schema lookups must surface the error.
		if ((explicit_lookup && kind == IcebergEntryKind::TABLE) ||
		    listing.error->status != IcebergCatalogStatus::FORBIDDEN) {
			listing.error->Throw();
		}
		WarnRefusedListing(context, *listing.error);
	}
	return listing;
}

template <class SCHEDULE>
bool LoadEntries(ClientContext &context, IcebergRequestExecutor &executor, const vector<IcebergListedEntry> &listing,
                 SCHEDULE schedule) {
	auto &scheduler = TaskScheduler::GetScheduler(context);
	// Regular workers can also execute async tasks. NumberOfThreads includes the calling thread.
	const auto window = MinValue<idx_t>(8, scheduler.NumberOfThreads() + scheduler.NumberOfAsyncThreads());
	auto it = listing.begin();
	deque<decltype(schedule(executor, it->name))> pending;
	bool complete = true;
	for (auto &item : listing) {
		while (it != listing.end() && pending.size() < window) {
			context.InterruptCheck();
			pending.push_back(schedule(executor, it++->name));
		}
		// The task owns its result holder even if this window slot is released before task cleanup finishes.
		auto load = std::move(pending.front());
		pending.pop_front();
		try {
			load(item.name);
		} catch (std::exception &ex) {
			context.InterruptCheck();
			if (executor.HasError() || ErrorData(ex).Type() == ExceptionType::INTERRUPT) {
				throw;
			}
			complete = false;
			DUCKDB_LOG_WARNING(context, "Could not resolve Iceberg object '%s': %s", item.name, ex.what());
		}
	}
	// Wait for all requests so the refresh reports any worker errors. On failure the destructor cancels the rest.
	executor.Drain();
	return complete;
}

} // namespace

bool IcebergTableSet::Refresh(ClientContext &context, bool explicit_lookup) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	auto &backend = ic.GetBackend();
	idx_t generation;
	{
		annotated_lock_guard<annotated_mutex> guard(entry_lock);
		generation = entry_changes;
	}
	auto refresh = [&](CatalogType type, auto schedule) {
		// The local executor drains on scope exit. Each task retains its result storage until it finishes.
		IcebergRequestExecutor executor(context, backend);
		auto listing =
		    ListEntries(context, executor, schema, type, explicit_lookup && type == CatalogType::TABLE_ENTRY);
		if (!listing.Ok()) {
			return false;
		}
		{
			annotated_lock_guard<annotated_mutex> guard(entry_lock);
			if (generation != entry_changes) {
				return false;
			}
			ApplyListResult(type, listing.value);
			if (type == CatalogType::TABLE_ENTRY) {
				listing_state = ListingState::LISTED;
			}
		}
		return LoadEntries(context, executor, listing.value, schedule);
	};
	auto schedule_table = [&](IcebergRequestExecutor &executor, const string &name) {
		shared_ptr<IcebergTableLoad> load = backend.CreateTableLoad(schema.GetEntryId(name));
		auto result = executor.Schedule(IcebergLoadTableOp {load});
		return [&, load, result](const string &name) {
			auto table = IcebergTable::CreatePlaceholder(ic, schema, name);
			ApplyLoadResult(context, table, executor.WaitAndTakeResult(*result), *load);
		};
	};
	bool success = refresh(CatalogType::TABLE_ENTRY, schedule_table);
	if (!backend.Capabilities().list_views || !backend.Capabilities().load_views) {
		return success;
	}
	auto schedule_view = [&](IcebergRequestExecutor &executor, const string &name) {
		auto id = schema.GetEntryId(name);
		auto cache = backend.GetViewCache();
		auto publication = cache ? cache->BeginLoad(id) : nullptr;
		auto result = executor.Schedule(IcebergLoadViewOp {std::move(id)});
		return [&, result, publication = std::move(publication)](const string &name) {
			auto response = executor.WaitAndTakeResult(*result);
			auto view = LoadViewEntry(context, name, response);
			annotated_lock_guard<annotated_mutex> guard(entry_lock);
			if (generation != entry_changes) {
				success = false;
			} else if (!publication || publication->TryPublish(response.value)) {
				UpdateEntry(name, CatalogType::VIEW_ENTRY, std::move(view));
			}
		};
	};
	bool views_loaded = refresh(CatalogType::VIEW_ENTRY, schedule_view);
	return success && views_loaded;
}

void IcebergTableSet::InvalidateEntry(CatalogEntry &entry, bool dropped) {
	if (entry.type == CatalogType::TABLE_ENTRY) {
		entry.Cast<IcebergTableSchemaVersion>().table_info.InvalidateCachedTable(dropped);
	} else if (auto cache = catalog.Cast<IcebergCatalog>().GetBackend().GetViewCache()) {
		cache->Invalidate(schema.GetEntryId(entry.name.GetIdentifierName()));
	}
}

void IcebergTableSet::Invalidate() {
	annotated_lock_guard<annotated_mutex> guard(entry_lock);
	for (auto &entry : entries) {
		InvalidateEntry(*entry.second, true);
	}
	++entry_changes;
}

void IcebergTableSet::PublishCommitted(const IcebergTable &table) {
	auto copy = make_shared_ptr<IcebergTable>(table.Copy());
	copy->CreateSchemaVersion(copy->GetMetadata().GetLatestSchema());
	annotated_lock_guard<annotated_mutex> guard(entry_lock);
	table.InvalidateCachedTable(false);
	if (!entries.count(table.name)) {
		++entry_changes;
	}
	UpdateEntry(table.name, CatalogType::TABLE_ENTRY, TableEntry(copy));
}

void IcebergTableSet::SetView(const string &name, shared_ptr<ViewCatalogEntry> view) {
	annotated_lock_guard<annotated_mutex> guard(entry_lock);
	if (auto cache = catalog.Cast<IcebergCatalog>().GetBackend().GetViewCache()) {
		cache->Invalidate(schema.GetEntryId(name));
	}
	UpdateEntry(name, CatalogType::VIEW_ENTRY, std::move(view));
	++entry_changes;
}

void IcebergTableSet::UpdateEntry(const string &name, CatalogType type, shared_ptr<CatalogEntry> entry) {
	auto it = entries.find(name);
	if (!entry) {
		// A table lookup can return 404 for a name that belongs to a view.
		if (it == entries.end() || it->second->type != type) {
			return;
		}
		entries.erase(it);
		return;
	}
	D_ASSERT(entry->type == type);
	if (it != entries.end() && it->second->type != type) {
		InvalidateEntry(*it->second, true);
	}
	entries[name] = std::move(entry);
}

shared_ptr<CatalogEntry> IcebergTableSet::TableEntry(const shared_ptr<IcebergTable> &table) const {
	// The schema version belongs to the table. Keep its owner alive for as long as a scan references it.
	return shared_ptr<CatalogEntry>(table, &GetScanEntry(*table));
}

CatalogEntry &IcebergTableSet::GetScanEntry(IcebergTable &table_info) const {
	if (!table_info.schema_versions.empty()) {
		// Surface resolved columns, including comments, instead of a listing placeholder.
		auto resolved = table_info.GetLatestSchema();
		if (resolved) {
			D_ASSERT(&resolved->Cast<IcebergTableSchemaVersion>().table_info == &table_info);
			return *resolved;
		}
	}
	return GetOrCreateDummy(table_info);
}

IcebergTableSchemaVersion &IcebergTableSet::GetOrCreateDummy(IcebergTable &table_info) const {
	if (table_info.dummy_entry) {
		return *table_info.dummy_entry;
	}
	// create a table entry with fake schema data to avoid calling the LoadTableInformation endpoint for every
	// table while listing schemas
	CreateTableInfo info(schema, Identifier(table_info.name));
	vector<ColumnDefinition> columns;
	auto col = ColumnDefinition(Identifier("__"), LogicalType::UNKNOWN);
	columns.push_back(std::move(col));
	info.columns = ColumnList(std::move(columns));
	auto table_entry = make_uniq<IcebergTableSchemaVersion>(table_info, catalog, schema, info, optional_idx());
	if (!table_entry->internal) {
		table_entry->internal = schema.internal;
	}
	auto result = table_entry.get();
	if (result->name.empty()) {
		throw InternalException("IcebergTableSet::CreateEntry called with empty name");
	}
	table_info.dummy_entry = std::move(table_entry);
	return *table_info.dummy_entry;
}

void IcebergTableSet::Scan(ClientContext &context, CatalogType type,
                           const std::function<void(CatalogEntry &)> &callback) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	auto &transaction = IcebergTransaction::Get(context, catalog);
	const bool eager = ic.attach_options.table_resolution == IcebergTableResolution::EAGER;
	// duckdb_columns() requests TABLE_ENTRY for both tables and views.
	const bool views_only = type == CatalogType::VIEW_ENTRY;
	if (eager) {
		bool explicit_lookup = transaction.looked_up_entries.count(schema.GetNamespaceKey()) != 0;
		bool needs_listing;
		{
			annotated_lock_guard<annotated_mutex> guard(entry_lock);
			needs_listing = listing_state == ListingState::INTERRUPTED ||
			                (explicit_lookup && listing_state == ListingState::UNLISTED);
		}
		if (needs_listing) {
			try {
				Refresh(context, explicit_lookup);
			} catch (...) {
				annotated_lock_guard<annotated_mutex> guard(entry_lock);
				listing_state = context.IsInterrupted() ? ListingState::INTERRUPTED : ListingState::UNLISTED;
				throw;
			}
		}
	}
	vector<reference<CatalogEntry>> visible;
	{
		annotated_lock_guard<annotated_mutex> guard(entry_lock);
		if (!eager && !views_only) {
			LoadEntriesInternal(context, CatalogType::TABLE_ENTRY);
		}
		const bool include_views = eager || LoadEntriesInternal(context, CatalogType::VIEW_ENTRY, views_only);
		for (auto &item : entries) {
			auto &entry = *item.second;
			auto id = schema.GetEntryId(item.first);
			auto table = transaction.GetLatestTableState(id);
			if (transaction.views.count(id)) {
				continue;
			}
			if (entry.type == CatalogType::VIEW_ENTRY) {
				if (!include_views || transaction.deleted_views.count(id) || (table && table->IsAlive())) {
					continue;
				}
			} else if (views_only || table) {
				continue;
			}
			auto &pinned = transaction.scanned_entries[id];
			if (!pinned) {
				pinned = item.second;
				if (entry.type == CatalogType::VIEW_ENTRY) {
					auto cache = ic.GetBackend().GetViewCache();
					if (dynamic_cast<ListedIcebergView *>(&entry) ||
					    (!eager && (!cache || !cache->Lookup(context, id)))) {
						pinned = MakeLazyView(context, schema, item.first);
					}
				}
			}
			if (!views_only || pinned->type == CatalogType::VIEW_ENTRY) {
				visible.emplace_back(*pinned);
			}
		}
		// Local ALTERs and transaction-pinned schemas take precedence over the listing.
		if (!views_only) {
			for (auto &item : transaction.current_table_data) {
				if (item.second.IsAlive() && item.first.ns.levels == schema.namespace_items) {
					visible.emplace_back(GetScanEntry(item.second.GetInfo()));
				}
			}
		}
	}
	for (auto &view : transaction.views) {
		if (view.first.ns.levels == schema.namespace_items && !transaction.deleted_views.count(view.first)) {
			visible.emplace_back(*view.second);
		}
	}
	// Binding a view can look up other catalog entries. Invoke callbacks without holding entry_lock.
	for (auto &entry : visible) {
		callback(entry.get());
	}
}

void IcebergTableSet::ScanTables(ClientContext &context, const std::function<void(IcebergTable &)> &callback) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	vector<string> names;
	{
		annotated_lock_guard<annotated_mutex> lock(entry_lock);
		LoadEntriesInternal(context, CatalogType::TABLE_ENTRY);
		for (auto &entry : entries) {
			if (entry.second->type == CatalogType::TABLE_ENTRY) {
				names.push_back(entry.first);
			}
		}
	}
	for (auto &name : names) {
		auto table = IcebergTable::CreatePlaceholder(ic, schema, name);
		if (FillEntry(context, table)) {
			callback(*table);
		}
	}
}

void IcebergTableSet::DropEntry(ClientContext &context, DropInfo &info, bool delete_entry) {
	auto table_name = info.GetQualifiedName().Name();
	if (delete_entry) {
		annotated_lock_guard<annotated_mutex> lock(entry_lock);
		++entry_changes;
		UpdateEntry(table_name.GetIdentifierName(), CatalogType::TABLE_ENTRY, nullptr);
		return;
	}

	// A transaction can see a table even if a newer request prevented it from updating the catalog metadata cache.
	auto &transaction = IcebergTransaction::Get(context, catalog);
	auto state = transaction.GetLatestTableState(schema.GetEntryId(table_name.GetIdentifierName()));
	if (!state || !state->IsAlive()) {
		if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
			return;
		}
		throw CatalogException("Table %s does not exist", table_name);
	}
	if (info.cascade) {
		throw NotImplementedException("DROP TABLE <table_name> CASCADE is not supported for Iceberg tables currently");
	}

	// Add the table to the transaction's deleted tables.
	auto &table = transaction.DeleteTable(context, state->GetInfo());
	//! FIXME: Schema versions point back to their IcebergTable and must be reinitialized after the copy.
	table.InitSchemaVersions();
}

void IcebergTableSet::RenameEntry(const string &name, const string &new_name, IcebergTable &&new_table) {
	annotated_lock_guard<annotated_mutex> lock(entry_lock);
	++entry_changes;
	UpdateEntry(name, CatalogType::TABLE_ENTRY, nullptr);
	auto table = make_shared_ptr<IcebergTable>(std::move(new_table));
	// The moved schema versions still point at the moved-from table, which the committing transaction frees.
	table->InitSchemaVersions();
	UpdateEntry(new_name, CatalogType::TABLE_ENTRY, TableEntry(table));
}

bool IcebergTableSet::LoadEntriesInternal(ClientContext &context, CatalogType type, bool views_only) {
	auto &transaction = IcebergTransaction::Get(context, catalog);
	const bool views = type == CatalogType::VIEW_ENTRY;
	auto &listed = views ? transaction.listed_view_schemas : transaction.listed_table_schemas;
	const auto &key = schema.GetNamespaceKey();
	auto previous = listed.find(key);
	if (previous != listed.end()) {
		return previous->second;
	}
	auto &backend = catalog.Cast<IcebergCatalog>().GetBackend();
	if (views && !backend.Capabilities().list_views) {
		return false;
	}
	IcebergRequestExecutor executor(context, backend);
	auto listing = ListEntries(context, executor, schema, type,
	                           views ? views_only : transaction.looked_up_entries.count(key) != 0);
	if (!listing.Ok()) {
		// Explicit table scans must retry and report permission errors. A refused view listing
		// hides the shared entries only in this transaction.
		if (views && listing.Status() == IcebergCatalogStatus::FORBIDDEN) {
			listed.emplace(key, false);
		}
		return false;
	}
	ApplyListResult(type, listing.value);
	listed.emplace(key, true);
	return true;
}

void IcebergTableSet::ApplyListResult(CatalogType type, const vector<IcebergListedEntry> &listing) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	// A refused listing says nothing about which tables exist, so it never reaches this point.
	unordered_set<string> listed;
	for (auto &item : listing) {
		if (item.name.empty()) {
			throw InvalidConfigurationException("Iceberg catalog returned an empty %s name",
			                                    type == CatalogType::TABLE_ENTRY ? "table" : "view");
		}
		listed.insert(item.name);
		auto existing = entries.find(item.name);
		if (existing != entries.end() && existing->second->type == type) {
			continue;
		}
		if (type == CatalogType::TABLE_ENTRY) {
			UpdateEntry(item.name, type, TableEntry(IcebergTable::CreatePlaceholder(ic, schema, item.name)));
		} else {
			CreateViewInfo info(schema, Identifier(item.name));
			UpdateEntry(item.name, type, make_shared_ptr<ListedIcebergView>(catalog, schema, info));
		}
	}
	// 'entries' outlives the transaction, so drop the names the listing no longer reports.
	// Tables created in this transaction live on the transaction, not here, so they are safe.
	for (auto it = entries.begin(); it != entries.end();) {
		if (it->second->type == type && !listed.count(it->first)) {
			InvalidateEntry(*it->second, false);
			it = entries.erase(it);
		} else {
			++it;
		}
	}
}

Value IcebergTableSet::ParseTableProperty(TableFunctionBinder &binder, ClientContext &context,
                                          const ParsedExpression &expr_ref, const string &property_name,
                                          const LogicalType &type) {
	auto expr = expr_ref.Copy();
	auto bound_expr = binder.Bind(expr);
	if (bound_expr->HasParameter()) {
		throw ParameterNotResolvedException();
	}

	auto val = ExpressionExecutor::EvaluateScalar(context, *bound_expr, true);
	if (val.IsNull()) {
		throw BinderException("NULL is not supported as a valid option for '%s'", property_name);
	}
	auto casted_val = val.DefaultTryCastAs(type, nullptr, true);
	if (!casted_val) {
		throw InvalidInputException("Can't cast '%s' property (%s) to %s", property_name, val.ToString(),
		                            type.ToString());
	}
	return std::move(*casted_val);
}

IcebergTable &IcebergTableSet::CreateNewEntry(ClientContext &context, IcebergCatalog &catalog,
                                              IcebergSchemaEntry &schema, CreateTableInfo &info) {
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	auto &backend = catalog.GetBackend();
	auto &alter_update = iceberg_transaction.GetOrCreateAlter();

	auto binder = Binder::CreateBinder(context);
	TableFunctionBinder property_binder(*binder, context, "format-version");

	optional_idx iceberg_version;
	case_insensitive_map_t<Value> table_properties;
	// format version must be verified
	auto format_version_it = info.options.find("format-version");
	if (format_version_it != info.options.end()) {
		iceberg_version = ParseTableProperty(property_binder, context, *format_version_it->second, "format-version",
		                                     LogicalType::INTEGER)
		                      .GetValue<int32_t>();
		if (iceberg_version.GetIndex() < 1) {
			throw InvalidInputException("The lowest supported iceberg version is 1!");
		}
		if (iceberg_version.GetIndex() > MAX_ICEBERG_APPEND_VERSION) {
			throw InvalidInputException("The highest supported iceberg version is %d!", MAX_ICEBERG_APPEND_VERSION);
		}
	} else {
		Value default_version_value;
		if (context.TryGetCurrentSetting(DEFAULT_FORMAT_VERSION_CONFIG_VARIABLE, default_version_value)) {
			iceberg_version = default_version_value.GetValue<uint64_t>();
		} else {
			iceberg_version = DEFAULT_ICEBERG_FORMAT_VERSION;
		}
	}

	string location;
	auto location_it = info.options.find("location");
	if (location_it != info.options.end()) {
		location = ParseTableProperty(property_binder, context, *location_it->second, "location", LogicalType::VARCHAR)
		               .GetValue<string>();
	}
	IcebergTableMetadata bootstrap_metadata(IcebergTableMetadataSchemas {});
	bootstrap_metadata.iceberg_version = iceberg_version.GetIndex();
	int32_t last_column_id;

	auto new_schema = IcebergCreateTableRequest::CreateIcebergSchema(context, bootstrap_metadata, info.columns,
	                                                                 &info.constraints, last_column_id);
	new_schema->schema_id = 0;
	bootstrap_metadata.last_column_id = last_column_id;
	bootstrap_metadata.SetCurrentSchemaId(0);

	// Get Location
	if (!location.empty()) {
		bootstrap_metadata.location = location;
	}
	for (auto &option : info.options) {
		if (StringUtil::CIEquals(option.first, "format-version") || StringUtil::CIEquals(option.first, "location")) {
			continue;
		}
		IcebergTableMetadata::VerifyNotReservedProperty(option.first, "CREATE TABLE ... WITH");
		auto option_val =
		    ParseTableProperty(property_binder, context, *option.second, option.first, LogicalType::VARCHAR)
		        .GetValue<string>();
		bootstrap_metadata.table_properties.emplace(option.first, option_val);
	}
	// Explicitly enable shredding for new DuckDB tables, while preserving an explicit override.
	bootstrap_metadata.table_properties.emplace("write.parquet.shred-variants", "true");

	auto initial_partition_spec = IcebergTable::BuildPartitionSpec(info.partition_keys, *new_schema, 0, 1000);
	//! Sort order id 0 is reserved for the unsorted order, so a table created with SORTED BY starts at 1
	auto initial_sort_order_id = info.sort_keys.empty() ? UNSORTED_SORT_ORDER_ID : INITIAL_SORT_ORDER_ID;
	auto initial_sort_order = IcebergTable::BuildSortOrder(context, info.sort_keys, *new_schema, initial_sort_order_id);
	auto &table_name = info.GetTableName().GetIdentifierName();
	IcebergNewTable new_table(table_name, new_schema, std::move(initial_partition_spec), std::move(initial_sort_order),
	                          iceberg_version.GetIndex());
	new_table.properties = bootstrap_metadata.table_properties;
	new_table.location = bootstrap_metadata.location;
	new_table.namespace_properties = [&]() -> const case_insensitive_map_t<string> & {
		return IcebergTransaction::Get(context, catalog).GetSchemaProperties(context, schema);
	};

	auto id = schema.GetEntryId(table_name);
	// An eager create can publish immediately. Check the additional table before calling the backend.
	iceberg_transaction.ValidateCommit(IcebergCatalogChange::UPDATE_TABLE);
	auto created = backend.CreateTable(context, id, new_table);

	if (created.exists_in_catalog) {
		iceberg_transaction.TableCreatedInCatalog(id, created.initial);
	}
	auto &table_info = alter_update.CreateTable(id, IcebergTable(catalog, schema, table_name, created.initial));
	// Only tables already published in the catalog (eager creates) are visible to other transactions before commit.
	auto cache = backend.GetTableCache();
	if (cache && created.exists_in_catalog) {
		cache->OnTableCreated(id, created.initial);
	}

	auto &transaction_data = table_info.GetOrCreateTransactionData(iceberg_transaction);
	if (created.needs_assert_create) {
		transaction_data.TableAddAssertCreate();
	}
	if (!created.add_create_updates) {
		return table_info;
	}

	// other required updates to the table
	transaction_data.TableAssignUUID();
	transaction_data.TableAddUpradeFormatVersion();
	transaction_data.TableAddSchema(0);
	transaction_data.TableAddPartitionSpec();
	transaction_data.TableSetDefaultSpec();
	transaction_data.TableAddSortOrder();
	transaction_data.TableSetDefaultSortOrder();
	transaction_data.TableSetLocation();
	transaction_data.TableSetProperties(table_info.GetMetadata().table_properties);

	iceberg_transaction.SetLatestTableState(id, IcebergTableStatus::ALIVE);
	return table_info;
}

static void ReplaceSortOrder(ClientContext &context, IcebergTransaction &transaction, IcebergTable &table_info,
                             const vector<unique_ptr<ParsedExpression>> &sort_keys, const IcebergTableSchema &schema) {
	vector<OrderByNode> orders;
	orders.reserve(sort_keys.size());
	for (auto &key : sort_keys) {
		orders.emplace_back(OrderType::ORDER_DEFAULT, OrderByNullType::ORDER_DEFAULT, key->Copy());
	}
	table_info.SetSortedBy(context, transaction, orders, schema);
}

void IcebergTableSet::ReplaceDefinition(ClientContext &context, IcebergTable &table_info, const CreateTableInfo &info) {
	auto &iceberg_transaction = IcebergTransaction::Get(context, table_info.catalog);
	auto &transaction_data = table_info.GetOrCreateTransactionData(iceberg_transaction);
	auto &metadata = table_info.GetMetadataMutable();
	auto &table_name = table_info.name;

	auto binder = Binder::CreateBinder(context);
	TableFunctionBinder property_binder(*binder, context, "format-version");

	// Preserve the existing format version unless an upgrade is explicitly requested.
	auto format_version_it = info.options.find("format-version");
	if (format_version_it != info.options.end()) {
		auto format_version = ParseTableProperty(property_binder, context, *format_version_it->second, "format-version",
		                                         LogicalType::INTEGER)
		                          .GetValue<int32_t>();
		if (format_version < 1) {
			throw InvalidInputException("The lowest supported iceberg version is 1!");
		}
		if (format_version > MAX_ICEBERG_WRITE_VERSION) {
			throw InvalidInputException("The highest supported iceberg version is %d!", MAX_ICEBERG_WRITE_VERSION);
		}
		auto current_version = NumericCast<int32_t>(metadata.iceberg_version);
		if (format_version < current_version) {
			throw InvalidInputException(
			    "Cannot replace table '%s' with format-version %d: the table uses format-version %d, which cannot "
			    "be downgraded",
			    table_name, format_version, current_version);
		}
		if (format_version > current_version) {
			metadata.iceberg_version = format_version;
			transaction_data.TableAddUpradeFormatVersion();
		}
	}
	auto location_it = info.options.find("location");
	if (location_it != info.options.end()) {
		auto location =
		    ParseTableProperty(property_binder, context, *location_it->second, "location", LogicalType::VARCHAR)
		        .GetValue<string>();
		auto existing_location = metadata.location;
		StringUtil::RTrim(location, "/");
		StringUtil::RTrim(existing_location, "/");
		if (location != existing_location) {
			throw NotImplementedException("CREATE OR REPLACE TABLE cannot change the location of table '%s'",
			                              table_name);
		}
	}
	case_insensitive_map_t<string> properties;
	for (auto &option : info.options) {
		if (StringUtil::CIEquals(option.first, "format-version") || StringUtil::CIEquals(option.first, "location")) {
			continue;
		}
		IcebergTableMetadata::VerifyNotReservedProperty(option.first, "CREATE OR REPLACE TABLE ... WITH");
		properties[option.first] =
		    ParseTableProperty(property_binder, context, *option.second, option.first, LogicalType::VARCHAR)
		        .GetValue<string>();
	}

	int32_t last_column_id;
	auto new_schema = IcebergCreateTableRequest::CreateIcebergSchema(context, metadata, info.columns, &info.constraints,
	                                                                 last_column_id);
	last_column_id = IcebergCreateTableRequest::AssignReplacementFieldIds(*new_schema, metadata);
	transaction_data.assert_last_assigned_field_id = true;
	metadata.last_column_id = NumericCast<idx_t>(last_column_id);
	IntroduceNewSchema(context, table_info, transaction_data, std::move(new_schema), false);
	auto &current_schema = metadata.GetLatestSchema();

	// Partitioning and sort order do not carry over from the replaced definition.
	table_info.SetPartitionedBy(iceberg_transaction, info.partition_keys, current_schema);
	ReplaceSortOrder(context, iceberg_transaction, table_info, info.sort_keys, current_schema);

	if (!properties.empty()) {
		for (auto &property : properties) {
			metadata.table_properties[property.first] = property.second;
		}
		transaction_data.TableSetProperties(properties);
		auto comment = properties.find("comment");
		if (comment != properties.end()) {
			for (auto &version : table_info.schema_versions) {
				version.second->comment = Value(comment->second);
			}
		}
	}
}

static bool EntryMissingFromListing(ClientContext &context,
                                    const IcebergCatalogResult<vector<IcebergListedEntry>> &listing,
                                    const string &name) {
	// A refused listing is not evidence that an entry is absent: retain the direct lookup.
	if (listing.error) {
		if (listing.error->status != IcebergCatalogStatus::FORBIDDEN) {
			listing.error->Throw();
		}
		WarnRefusedListing(context, *listing.error);
		return false;
	}
	for (auto &entry : listing.value) {
		if (entry.name == name) {
			return false;
		}
	}
	return true;
}

optional_ptr<CatalogEntry> IcebergTableSet::GetEntry(ClientContext &context, const EntryLookupInfo &lookup) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	const auto &table_name = lookup.GetEntryName();
	// first check transaction entries
	const auto table_id = schema.GetEntryId(table_name);
	auto latest_state = iceberg_transaction.GetLatestTableState(table_id);

	auto at = lookup.GetAtClause();
	if (latest_state) {
		if (!latest_state->IsAlive()) {
			// If table has been deleted or is missing within the transaction, return null
			return nullptr;
		}
		auto &table_info = latest_state->GetInfo();
		if (table_info.schema_versions.empty()) {
			table_info.InitSchemaVersions();
		}
		return table_info.GetSchemaVersion(at);
	}

	// File replacement scans first probe the catalog. Some REST servers reject encoded
	// path separators before routing, so use the listing to rule out absent path names.
	// Listed entries and transaction-local tables still take precedence over files.
	if (table_name.find_first_of("/\\") != string::npos &&
	    EntryMissingFromListing(context,
	                            ic_catalog.GetBackend().ListEntries(context, IcebergNamespace(schema.namespace_items),
	                                                                IcebergEntryKind::TABLE),
	                            table_name)) {
		return nullptr;
	}
	auto new_version = IcebergTable::CreatePlaceholder(ic_catalog, schema, table_name);
	auto &table_info = *new_version;
	if (!FillEntry(context, new_version)) {
		//! The table doesn't exist in the catalog
		iceberg_transaction.SetLatestTableState(table_id, IcebergTableStatus::MISSING);
		return nullptr;
	}

	auto &state = iceberg_transaction.SetCatalogTableState(new_version);
	if (iceberg_transaction.StartedBefore(context, table_info.GetMetadata().last_updated_ms)) {
		state.GetOrCreateTransactionInfo(context);
	}
	return state.GetInfo().GetSchemaVersion(at);
}

// ─── View operations ─────────────────────────────────────────────────────────

optional_ptr<CatalogEntry> IcebergTableSet::GetViewEntry(ClientContext &context, const string &view_name) {
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	auto view_id = schema.GetEntryId(view_name);
	if (iceberg_transaction.deleted_views.count(view_id)) {
		return nullptr;
	}

	auto cached_it = iceberg_transaction.views.find(view_id);
	if (cached_it != iceberg_transaction.views.end()) {
		return cached_it->second.get();
	}

	auto created_it = iceberg_transaction.created_views.find(view_id);
	if (created_it != iceberg_transaction.created_views.end()) {
		auto view_entry = make_uniq<ViewCatalogEntry>(catalog, schema, *created_it->second);
		return iceberg_transaction.views.emplace(view_id, std::move(view_entry)).first->second.get();
	}
	auto &backend = catalog.Cast<IcebergCatalog>().GetBackend();
	// Check if the view endpoint is supported
	if (!backend.Capabilities().load_views) {
		return nullptr;
	}

	// Apply the same file-path probe handling as table lookup, after local view resolution.
	if (view_name.find_first_of("/\\") != string::npos && backend.Capabilities().list_views &&
	    EntryMissingFromListing(context, backend.ListEntries(context, view_id.ns, IcebergEntryKind::VIEW), view_name)) {
		return nullptr;
	}

	auto cache = backend.GetViewCache();
	IcebergLoadViewOp::Result result;
	if (cache) {
		result.value = cache->Lookup(context, view_id);
	}
	unique_ptr<LoadViewCachePublication> publication;
	if (!result.value) {
		publication = cache ? cache->BeginLoad(view_id) : nullptr;
		result = backend.LoadView(context, view_id);
	}
	auto view = LoadViewEntry(context, view_name, result);
	if (publication) {
		// Binding updates a view's column types. Keep that state local to the transaction.
		auto copy = view ? unique_ptr_cast<CatalogEntry, ViewCatalogEntry>(view->Copy(context)) : nullptr;
		annotated_lock_guard<annotated_mutex> guard(entry_lock);
		if (publication->TryPublish(std::move(result.value))) {
			UpdateEntry(view_name, CatalogType::VIEW_ENTRY, std::move(view));
			view = std::move(copy);
		}
	}
	if (!view) {
		return nullptr;
	}
	return iceberg_transaction.views.emplace(view_id, std::move(view)).first->second.get();
}

unique_ptr<ViewCatalogEntry> IcebergTableSet::LoadViewEntry(ClientContext &context, const string &view_name,
                                                            const IcebergLoadViewOp::Result &get_view_result) {
	if (get_view_result.error) {
		if (get_view_result.error->status == IcebergCatalogStatus::NOT_FOUND) {
			// View legitimately does not exist in the catalog — let DuckDB report "View ... does not exist".
			return nullptr;
		}
		// 401 / 403 / 500 / etc. — surface the real error rather than silently masking it as "not found".
		get_view_result.error->Throw();
	}
	auto &load_result = *get_view_result.value;

	// Only DuckDB SQL representations are executable.
	string view_sql;
	optional_ptr<const rest_api_objects::ViewVersion> current_version;
	auto &metadata = load_result.metadata;
	// Find the current version
	for (auto &version : metadata.versions) {
		if (version.version_id != metadata.current_version_id) {
			continue;
		}
		current_version = &version;
		// Select the DuckDB representation from the current version.
		for (auto &repr : version.representations) {
			if (!repr.sqlview_representation) {
				continue;
			}
			if (repr.sqlview_representation->dialect == IcebergConstants::ViewDuckDBDialect) {
				view_sql = repr.sqlview_representation->sql;
				break;
			}
		}
		break;
	}

	unique_ptr<SelectStatement> view_query;
	string unsupported_reason;
	if (view_sql.empty()) {
		unsupported_reason = "no SQL representation with dialect 'duckdb'";
	} else if (current_version->default_catalog && Identifier(*current_version->default_catalog) != catalog.GetName()) {
		unsupported_reason = "a different default catalog is not supported";
	} else if (current_version->default_namespace.value != schema.namespace_items) {
		unsupported_reason = "a different default namespace is not supported";
	} else {
		Parser parser(context);
		try {
			parser.ParseQuery(view_sql);
		} catch (const ParserException &ex) {
			unsupported_reason = "its SQL dialect cannot be parsed by DuckDB";
			DUCKDB_LOG_WARNING(context, "View '%s' SQL could not be parsed by DuckDB: %s", view_name, ex.what());
		}
		if (unsupported_reason.empty()) {
			if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
				unsupported_reason = "its SQL representation must contain a single SELECT statement";
			} else {
				view_query = unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
			}
		}
	}

	auto view_info = make_uniq<CreateViewInfo>(schema, Identifier(view_name));
	view_info->query = std::move(view_query);
	view_info->sql = view_sql;
	// The persisted schema owns the output names, including explicit CREATE VIEW aliases.
	if (current_version && unsupported_reason.empty()) {
		for (auto &view_schema : metadata.schemas) {
			if (!view_schema.object_1.schema_id || *view_schema.object_1.schema_id != current_version->schema_id) {
				continue;
			}
			try {
				for (auto &field : view_schema.struct_type.fields) {
					view_info->aliases.emplace_back(field->name);
					view_info->types.push_back(IcebergColumnDefinition::ParseStructField(*field)->type);
				}
			} catch (std::exception &ex) {
				ErrorData error(ex);
				if (error.Type() != ExceptionType::NOT_IMPLEMENTED &&
				    error.Type() != ExceptionType::INVALID_CONFIGURATION) {
					throw;
				}
				unsupported_reason = error.RawMessage();
				view_info->types.clear();
			}
			break;
		}
	}

	if (!unsupported_reason.empty()) {
		return make_uniq<UnsupportedIcebergViewEntry>(catalog, schema, *view_info, unsupported_reason);
	}
	return make_uniq<IcebergViewEntry>(catalog, schema, *view_info);
}

} // namespace duckdb
