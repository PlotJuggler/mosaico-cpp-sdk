#pragma once

#include <arrow/type_fwd.h>

#include <memory>
#include <nlohmann/json_fwd.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace mosaico {

// Extract ontology tag from Arrow schema KeyValueMetadata.
// Parses "mosaico:properties" JSON, returns "ontology_tag" field.
std::optional<std::string> extractOntologyTag(const std::shared_ptr<arrow::KeyValueMetadata>& metadata);

// Converts a mosaico user-metadata JSON object to a string map. Non-string
// values are kept as their JSON text; "ros:" keys are dropped. Malformed
// text or a non-object yields an empty map.
std::unordered_map<std::string, std::string> userMetadataFromObject(const nlohmann::json& object);
std::unordered_map<std::string, std::string> userMetadataFromJson(std::string_view json_text);

// Extract user metadata from Arrow schema KeyValueMetadata.
// Parses "mosaico:user_metadata" JSON to string map.
std::unordered_map<std::string, std::string> extractUserMetadata(
    const std::shared_ptr<arrow::KeyValueMetadata>& metadata);

// Detect ontology tag from Arrow schema column structure (heuristic).
// Used when server metadata has no ontology tag.
std::optional<std::string> detectOntologyTag(const std::shared_ptr<arrow::Schema>& schema);

}  // namespace mosaico
