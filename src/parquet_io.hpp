#pragma once
#include "lake.hpp"

namespace lake {

// Writes rows as one Parquet file (zstd). Each column carries its Iceberg field id
// ("PARQUET:field_id"), which is how Iceberg readers match columns. Returns the file size.
int64_t write_parquet(const std::string& path, const LSchema& schema, const std::vector<LRow>& rows);

}  // namespace lake
