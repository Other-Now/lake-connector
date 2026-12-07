// lake-connector <-> nano-rdbms glue: an ExternalSource that scans an Iceberg or Delta table.
#pragma once
#include <memory>
#include <string>

#include "catalog.hpp"

namespace nrdb {

// Opens the table once to learn its schema. Columns map to engine types as
//   long/int/date(days)/timestamp(µs)/boolean(0/1) -> INT,  string -> TEXT;
// other types (double, decimal, nested) are left out, and `note` says which.
std::shared_ptr<ExternalSource> make_lake_source(const std::string& format, const std::string& location,
                                                 Schema& schema_out, std::string& note);

// SET lake_prune = on|off  (off: read every data file; for the pruning benchmark)
void set_lake_prune(bool on);

}  // namespace nrdb
