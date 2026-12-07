// Iceberg append through a REST catalog.
//
// One append = one Parquet data file + one manifest listing it + one manifest list (the new manifest
// followed by every manifest of the parent snapshot) + a commit:
//     POST /v1/namespaces/{ns}/tables/{t}
//       requirements: assert-table-uuid, assert-ref-snapshot-id(main == parent)
//       updates:      add-snapshot, set-snapshot-ref(main -> new)
// The catalog applies it only if `main` still points at the parent (compare-and-swap); otherwise it
// answers 409 and the writer re-reads the table and rebuilds the manifest list on the new parent.
#pragma once
#include <string>
#include <vector>

#include "lake.hpp"

namespace lake {

enum class Rebase {
    Correct,   // on 409: re-read the table and rebuild the manifest list from the new parent's manifests
    Stale,     // control bug: on 409, refresh parent id + sequence number but keep the manifest list
               // built from the original parent (drops whatever the other writer committed)
};

struct AppendOptions {
    std::string catalog;        // http://host:port
    std::string ns, table;
    Rebase rebase = Rebase::Correct;
    int max_attempts = 100;
    // Idempotency token stored in the snapshot summary ("lakecat.commit-id"). If a snapshot on main
    // already carries it, the append is reported as already committed instead of being applied again --
    // so a client that retries after a crash or timeout does not append the same rows twice.
    std::string commit_id;
};

struct AppendResult {
    int64_t snapshot_id = 0;
    int64_t sequence_number = 0;
    int attempts = 0;           // 1 = no conflict
    double ms = 0;
    std::string data_file;
    bool already_committed = false;   // commit_id was found on main: nothing was written
};

AppendResult iceberg_append(const AppendOptions& opt, const std::vector<LRow>& rows);

// GET the table from the catalog: {metadata-location, metadata}
nlohmann::json rest_load_table(const std::string& catalog, const std::string& ns, const std::string& table);

}  // namespace lake
