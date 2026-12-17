#pragma once

#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/manifest/iceberg_written_manifest.hpp"

namespace duckdb {

//! Content retained by a transaction until a commit attempt assigns a manifest path and identity.
class IcebergPendingManifest {
public:
	IcebergPendingManifest(IcebergManifestMetadata metadata, vector<IcebergManifestEntry> entries)
	    : metadata(std::move(metadata)), entries(std::move(entries)) {
	}

	const IcebergManifestMetadata &GetMetadata() const {
		return metadata;
	}
	const vector<IcebergManifestEntry> &GetEntries() const {
		return entries;
	}

	//! The manifest of the entries, if it was written when the statement finished (iceberg_copy_to_manifest's
	//! IcebergWrittenManifest::Write): the commit then only adds it to the manifest list
	const optional<IcebergWrittenManifest> &GetWrittenManifest() const {
		return written_manifest;
	}
	void SetWrittenManifest(IcebergWrittenManifest manifest) {
		written_manifest = std::move(manifest);
	}

	//! Adapt to the scanner's manifest representation without allocating a file path.
	//! Sequence numbers order deletes within the scan. Row IDs are assigned only at commit.
	IcebergManifestListEntry CreateScanEntry(ClientContext &context, const IcebergTableMetadata &table_metadata,
	                                         sequence_number_t sequence_number) const;

private:
	IcebergManifestMetadata metadata;
	vector<IcebergManifestEntry> entries;
	optional<IcebergWrittenManifest> written_manifest;
};

} // namespace duckdb
