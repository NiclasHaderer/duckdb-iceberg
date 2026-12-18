#include "iceberg_attach.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value.hpp"

#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_rest_backend.hpp"

namespace duckdb {

IcebergAttachInput::IcebergAttachInput(ClientContext &context, AttachedDatabase &db, const string &name,
                                       AttachInfo &info, AttachOptions &options)
    : context(context), db(db), name(name), info(info), options(options) {
}

namespace {

template <class T>
struct AttachOptionValue {
	const char *spelling;
	T value;
};

static constexpr AttachOptionValue<IcebergTableResolution> TABLE_RESOLUTIONS[] = {
    {"lazy", IcebergTableResolution::LAZY}, {"eager", IcebergTableResolution::EAGER}};
static constexpr AttachOptionValue<IcebergDefaultSchemaPolicy> DEFAULT_SCHEMA_POLICIES[] = {
    {"error", IcebergDefaultSchemaPolicy::THROW},
    {"create", IcebergDefaultSchemaPolicy::CREATE},
    {"unenforced", IcebergDefaultSchemaPolicy::UNENFORCED}};
static constexpr AttachOptionValue<IcebergIdentifierCase> IDENTIFIER_CASES[] = {
    {"preserve_case", IcebergIdentifierCase::PRESERVE_CASE}, {"lowercase", IcebergIdentifierCase::LOWERCASE}};

template <class T, size_t N>
static T ParseEnumOption(const string &name, const Value &argument, const AttachOptionValue<T> (&options)[N]) {
	auto value = StringUtil::Lower(argument.ToString());
	for (auto &option : options) {
		if (value == option.spelling) {
			return option.value;
		}
	}
	auto accepted = StringUtil::Join(options, ", ", [](const auto &option) { return option.spelling; });
	throw InvalidConfigurationException("Unrecognized '%s' (%s), accepted options are: %s", name, value, accepted);
}

} // namespace

int64_t IcebergAttachInput::ParseStaleness(const string &name, const Value &value) {
	auto interval = value.DefaultCastAs(LogicalType::INTERVAL);
	int64_t micros;
	if (!Interval::TryGetMicro(interval.GetValue<interval_t>(), micros)) {
		throw ConversionException("Could not get interval information from %s", interval.ToString());
	}
	if (name == "max_table_metadata_staleness" && micros <= 0) {
		throw InvalidConfigurationException("MAX_TABLE_METADATA_STALENESS must be greater than zero");
	}
	if (micros < 0) {
		throw InvalidConfigurationException("'%s' cannot be negative", name);
	}
	return micros;
}

bool IcebergAttachInput::ParseGenericOption(const string &lower_name, const Value &argument) {
	if (lower_name == "table_resolution") {
		attach_options.table_resolution = ParseEnumOption(lower_name, argument, TABLE_RESOLUTIONS);
	} else if (lower_name == "support_nested_namespaces") {
		attach_options.support_nested_namespaces = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
	} else if (lower_name == "max_table_metadata_staleness") {
		attach_options.max_table_metadata_staleness_micros = ParseStaleness(lower_name, argument);
	} else if (lower_name == "allowed_namespaces" || lower_name == "denied_namespaces") {
		return true;
	} else if (lower_name == "default_schema") {
		if (argument.IsNull()) {
			default_schema = std::nullopt;
			return true;
		}
		auto schema_name = argument.ToString();
		if (schema_name.empty()) {
			default_schema = std::nullopt;
			return true;
		}
		default_schema = Identifier(schema_name);
	} else if (lower_name == "default_schema_policy") {
		attach_options.default_schema_policy = ParseEnumOption(lower_name, argument, DEFAULT_SCHEMA_POLICIES);
	} else if (lower_name == "identifier_case") {
		attach_options.identifier_case = ParseEnumOption(lower_name, argument, IDENTIFIER_CASES);
	} else {
		return false;
	}
	return true;
}

void IcebergAttachInput::VerifyDefaultSchemaPolicy() const {
	if (!client_options.count("default_schema_policy")) {
		return;
	}
	if (!client_options.count("default_schema")) {
		throw InvalidConfigurationException("DEFAULT_SCHEMA_POLICY requires DEFAULT_SCHEMA");
	}
	// an empty DEFAULT_SCHEMA means no default schema, which leaves nothing to check or create
	if (!default_schema && attach_options.default_schema_policy != IcebergDefaultSchemaPolicy::UNENFORCED) {
		throw InvalidConfigurationException(
		    "DEFAULT_SCHEMA_POLICY 'error' or 'create' requires a non-empty DEFAULT_SCHEMA");
	}
}

unique_ptr<Catalog> IcebergAttach::Attach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
                                          AttachedDatabase &db, const string &name, AttachInfo &info,
                                          AttachOptions &options) {
	IcebergAttachInput input(context, db, name, info, options);
	input.client_options = NormalizeIcebergAttachOptions(info.options);
	auto backend = make_uniq<IcebergRestBackend>(Identifier(input.name));
	backend->Attach(input);
	if (input.attach_options.table_resolution == IcebergTableResolution::LAZY &&
	    input.client_options.count("max_table_metadata_staleness")) {
		throw InvalidConfigurationException("MAX_TABLE_METADATA_STALENESS requires TABLE_RESOLUTION 'eager'");
	}
	auto catalog =
	    make_uniq<IcebergCatalog>(db, options.access_mode, input.attach_options, info.path, std::move(backend));
	catalog->SetAttachOptions(options.options);

	auto read_namespaces = [&](const Value &argument) {
		auto list = argument.DefaultCastAs(LogicalType::LIST(LogicalType::VARCHAR));
		unordered_set<string> names;
		for (auto &item : ListValue::GetChildren(list)) {
			if (item.IsNull() || StringValue::Get(item).empty()) {
				throw InvalidConfigurationException("Provide non-empty namespace names");
			}
			names.insert(catalog->FoldIdentifier(StringValue::Get(item)));
		}
		return names;
	};
	if (input.client_options.count("allowed_namespaces")) {
		catalog->attach_options.allowed_namespaces = read_namespaces(input.client_options.at("allowed_namespaces"));
	}
	if (input.client_options.count("denied_namespaces")) {
		catalog->attach_options.denied_namespaces = read_namespaces(input.client_options.at("denied_namespaces"));
	}
	auto default_schema = input.default_schema;
	if (default_schema) {
		default_schema = Identifier(catalog->FoldIdentifier(default_schema->GetIdentifierName()));
	}
	catalog->default_schema = default_schema;
	auto policy = input.attach_options.default_schema_policy;
	if (!default_schema) {
		return std::move(catalog);
	}
	auto &schema_name = default_schema->GetIdentifierName();
	if (!catalog->NamespaceAllowed(schema_name)) {
		throw InvalidConfigurationException(
		    "Choose a DEFAULT_SCHEMA included by ALLOWED_NAMESPACES and DENIED_NAMESPACES");
	}
	auto &catalog_backend = catalog->GetBackend();
	auto ns = catalog_backend.ParseNamespace(schema_name);
	switch (policy) {
	case IcebergDefaultSchemaPolicy::UNENFORCED:
		// no round trip here: IcebergSchemaSet verifies the default schema on its first lookup
		return std::move(catalog);
	case IcebergDefaultSchemaPolicy::THROW:
		if (!catalog_backend.NamespaceExists(context, ns)) {
			throw InvalidConfigurationException(
			    "default_schema '%s' does not exist. ATTACH with no DEFAULT_SCHEMA to successfully attach, or with "
			    "DEFAULT_SCHEMA_POLICY 'create' to create it",
			    schema_name);
		}
		return std::move(catalog);
	case IcebergDefaultSchemaPolicy::CREATE: {
		// check before creating: a create of an existing namespace costs a 409 plus a re-check
		if (catalog_backend.NamespaceExists(context, ns)) {
			return std::move(catalog);
		}
		if (options.access_mode == AccessMode::READ_ONLY) {
			throw InvalidConfigurationException("default_schema '%s' does not exist, and DEFAULT_SCHEMA_POLICY "
			                                    "'create' cannot create it on a READ_ONLY attach",
			                                    schema_name);
		}
		catalog_backend.CreateNamespace(context, ns);
		return std::move(catalog);
	}
	}
	throw InternalException("Unknown IcebergDefaultSchemaPolicy");
}

} // namespace duckdb
