// Minimal Avro object-container-file (OCF) reader and writer.
//
// Enough for Iceberg manifests and manifest lists: records, unions, arrays, maps, primitives, fixed,
// and the "null" and "deflate" codecs. A decoded value is a nlohmann::json:
//   null/boolean/int/long/float/double -> json scalars
//   string                             -> json string (bytes as-is)
//   bytes/fixed                        -> json binary
//   record                             -> json object keyed by field name
//   array                              -> json array;  map -> json object
//   union                              -> the value of the branch that was written
// The writer encodes the same json against a schema. Field "field-id" attributes in the schema are kept
// verbatim, which is what Iceberg readers use to resolve fields.
#pragma once
#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "json.hpp"

namespace lake {

using json = nlohmann::json;

struct AvroFile {
    json schema;                                  // the writer schema
    std::map<std::string, std::string> meta;      // header metadata (avro.schema, iceberg keys ...)
    std::vector<json> records;
};

AvroFile avro_read(const std::string& bytes);
AvroFile avro_read_file(const std::string& path);

// codec: "null" or "deflate". Extra metadata is written next to avro.schema / avro.codec.
std::string avro_write(const json& schema, const std::vector<json>& records,
                       const std::map<std::string, std::string>& meta, const std::string& codec = "deflate");

}  // namespace lake
