# File structure of an export

The file structure outlined below is used to export data both to the file system and an S3-compatible object storage. When working with S3, the file path is added to the object key, and the key's prefix specifies the export directory. If a file is encrypted, additional `.enc` extension is added.

## Cluster {#cluster}

{% note info %}

A cluster can be exported only to the file system.

{% endnote %}

A cluster corresponds to a directory in the file structure, which contains:

- Directories describing [databases](#db) in the cluster, except:
  - Database schema objects
  - Database users and groups that are not administrators
- The `permissions.pb` file, which describes the cluster root ACL and its owner in [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
- The `create_user.sql` file, which describes the cluster users in YQL format
- The `create_group.sql` file, which describes the cluster groups in YQL format
- The `alter_group.sql` file, which describes user membership in the cluster groups in YQL format

## Database {#db}

{% note info %}

You can export only database schema objects to an S3-compatible object storage.

{% endnote %}

A database corresponds to a directory in the file structure, which contains:

- Directories describing the database schema objects, for example, [tables](#tables)
- The `database.pb` file, which describes the database settings in [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
- The `permissions.pb` file, which describes the cluster root ACL and its owner in [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
- The `create_user.sql` file, which describes the cluster users in YQL format
- The `create_group.sql` file, which describes the cluster groups in YQL format
- The `alter_group.sql` file, which describes user membership in the cluster groups in YQL format

## Schema mapping {#schema-mapping}

When exporting data to S3-compatible object storage with a common prefix, a `SchemaMapping/mapping.json` file is generated. This file contains a list of schema objects in the export, mapped to the paths in the S3 storage.

For encrypted exports, this mapping serves two purposes: it anonymizes the original object names and stores additional metadata required for decryption.

The example of `SchemaMapping/mapping.json` file content:

```json
{
    "exportedObjects": {
        "dir/table1": {
            "exportPrefix": "dir/table1"
        },
        "table2": {
            "exportPrefix": "table2"
        }
    }
}
```

## Directories {#dir}

Each database directory has a corresponding directory in the file structure. Each of them includes a `permissions.pb` file, which describes the directory ACL and owner in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format. The directory hierarchy in the file structure mirrors the hierarchy in the database. If a database directory contains no items (neither tables nor subdirectories), directory in the file structure includes an empty file named `empty_dir`.

## Tables {#tables}

For each table in the database, there's a same-name directory in the file structure's directory hierarchy that includes:

- The `scheme.pb` file describing the table structure and parameters in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
- The `permissions.pb` file describes the table ACL and owner in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
- One or more `data_XX.csv` files with the table data in `csv` format, where `XX` is the file's sequence number. The export starts with the `data_00.csv` file, with a next file created whenever the current file exceeds 100 MB
- Directories describing the [changefeeds](https://ydb.tech/docs/en/concepts/cdc). Directory names match the names of the changefeeds. Each directory contains the following files:
  - The `changefeed_description.pb` file describing the changefeed in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
  - The `topic_description.pb` file describing the underlying topic in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format

## Topics {#topics}

For each topic in the database, there's a same-name directory in the file structure's directory hierarchy that includes the `create_topic.pb` file. This file provides information about the topic parameters, partitioning settings, and consumers in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format.

## Files with data {#datafiles}

The format of data files is `.csv`, where each row corresponds to a record in the table (except the row with column headings). The urlencoded format is used for rows. For example, the file row for the table with the uint64 and utf8 columns that includes the number 1 and the Russian string "Привет" (translates to English as "Hi"), would look like this:

```text
1,"%D0%9F%D1%80%D0%B8%D0%B2%D0%B5%D1%82"
```

## Checksums {#checksums}

### File checksums {#file-checksums}

{% note info %}

File checksums are only generated when exporting to S3-compatible object storage.

{% endnote %}

{{ ydb-short-name }} generates a checksum for each export file and saves it to a corresponding file with the `.sha256` suffix.

The file checksum can be validated using the `sha256sum` console utility:

```sh
$ sha256sum -c scheme.pb.sha256
scheme.pb: OK
```

### Table checksums {#table-checksums}

When the [`enable_backup_table_checksum`](../../../configuration/feature_flags.md#functional-flags) feature flag is enabled, server-side export to S3 or the filesystem calculates one checksum per row table as it scans the data. The checksum includes the row count and a combined hash of the row values, including `NULL` values. It is independent of row order and partitioning. A checksum calculation error fails the export.

The table's `metadata.json` contains `"table_checksum_enabled": true` when the export includes a checksum. The checksum itself is saved in `table_checksum.json` in the same directory. With encryption enabled, the file is named `table_checksum.json.enc`. The file contains the format version, hash algorithm, row count as a decimal string, and hash as a hexadecimal string.

```json
{"version":1,"algorithm":"CityHash64","count":"123","hash":"35AA8C37C0CAF564"}
```

When validation is enabled, import reads the checksum file if the metadata advertises it. Import calculates the checksum as it writes the rows and compares the result with the archived value when the table restore finishes. A mismatch or a missing, invalid, or unsupported advertised checksum fails the import. Tables and data already restored remain in the database.

The first checksum error stops new work and requests cancellation of the other active restores. The operation also reports mismatches already recorded for other tables when cancellation began. Use [`ydb operation get`](../../operation-get.md) to see the issues.

Use `--skip-table-checksum-validation` in the CLI or `skip_table_checksum_validation` in the API to skip table checksum validation. The option is off by default. Use `--skip-checksum-validation` (`skip_checksum_validation` in the API) to skip file checksum validation. Import also skips the checksum file when `enable_backup_table_checksum` is disabled or the metadata does not advertise it.

#### Configuration requirements {#table-checksum-requirements}

The `enable_backup_table_checksum` flag is disabled by default. The following cluster configuration enables automatic calculation and validation.

```yaml
feature_flags:
  enable_backup_table_checksum: true
```

For filesystem/NFS export and import, also enable `enable_fs_backups`, which is disabled by default. See the [NFS backup requirements](../../../../recipes/backup/nfs-backup/nfs-backup.md#nfs-feature-flags).

Check the [effective configuration](../../../configuration/feature_flags.md#check-availability) on the nodes serving the database.

A manual check can use [`CHECKSUM TABLE`](../../../../yql/reference/syntax/checksum-table.md) with the algorithm recorded in `table_checksum.json`. This SQL command requires the separate `enable_checksum_table` flag. For the result to reflect the restored data, the table must remain unchanged from the end of import until the query finishes.

## Examples {#example}

### Cluster {#example-cluster}

When you export a cluster containing a database named `/Root/db1` and a database named `/Root/db2`, the system will create the following file structure:

```text
backup
├─ Root
│  ├─ db1
│  │  ├─ alter_group.sql
│  │  ├─ create_group.sql
│  │  ├─ create_user.sql
│  │  ├─ permissions.pb
│  │  └─ database.pb
│  └─ db2
│    ├─ alter_group.sql
│    ├─ create_group.sql
│    ├─ create_user.sql
│    ├─ permissions.pb
│    └─ database.pb
├─ alter_group.sql
├─ create_group.sql
├─ create_user.sql
└─ permissions.pb
```

### Database {#example-db}

When you export a database containing a table named `episodes`, the system will create the following file structure:

```text
├─ episodes
│    ├─ data00.csv
│    ├─ scheme.pb
│    └─ permissions.pb
├─ alter_group.sql
├─ create_group.sql
├─ create_user.sql
├─ permissions.sql
└─ database.pb
```

### Tables {#example-table}

When you export the tables created under [{#T}]({{ quickstart-path }}) in Getting started, the system will create the following file structure:

```text
├── episodes
│   ├── data_00.csv
│   ├── permissions.pb
│   └── scheme.pb
├── seasons
│   ├── data_00.csv
│   ├── permissions.pb
│   └── scheme.pb
└── series
    ├── data_00.csv
    ├── permissions.pb
    └── scheme.pb
    └── updates_feed
        └── changefeed_description.pb
        └── topic_description.pb
```

Contents of the `series/scheme.pb` file:

```proto
columns {
  name: "series_id"
  type {
    optional_type {
      item {
        type_id: UINT64
      }
    }
  }
}
columns {
  name: "title"
  type {
    optional_type {
      item {
        type_id: UTF8
      }
    }
  }
}
columns {
  name: "series_info"
  type {
    optional_type {
      item {
        type_id: UTF8
      }
    }
  }
}
columns {
  name: "release_date"
  type {
    optional_type {
      item {
        type_id: UINT64
      }
    }
  }
}
primary_key: "series_id"
storage_settings {
  store_external_blobs: DISABLED
}
column_families {
  name: "default"
  compression: COMPRESSION_NONE
}
```

Contents of the `series/update_feed/topic_description.pb` file:

```proto
retention_period {
  seconds: 86400
}
consumers {
  name: "my_consumer"
  read_from {
  }
  attributes {
    key: "_service_type"
    value: "data-streams"
  }
}
```

### Directories {#example-directory}

When you export an empty directory `series`, the system will create the following file structure:

```markdown
└── series
    ├── permissions.pb
    └── empty_dir
```

When you export a directory `series` with the nested table `episodes`, the system will create the following file structure:

```markdown
└── series
    ├── permissions.pb
    └── episodes
        ├── data_00.csv
        ├── permissions.pb
        └── scheme.pb
```
