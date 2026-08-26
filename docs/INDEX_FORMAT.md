# Semantic CAS index v2

Media type:

```text
application/vnd.soci.semantic-cas-index.v2
```

All integers are little-endian.

## Header: 160 bytes

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | Magic `SCASIDX2` |
| 8 | 4 | Version |
| 12 | 4 | Header size |
| 16 | 4 | Entry size |
| 20 | 4 | File-record size |
| 24 | 8 | Flags |
| 32 | 8 | Entry count |
| 40 | 8 | File count |
| 48 | 8 | Indexed payload bytes |
| 56 | 8 | Entries offset |
| 64 | 8 | Files offset |
| 72 | 8 | String-table offset |
| 80 | 8 | String-table length |
| 88 | 32 | Compressed layer SHA-256 |
| 120 | 32 | zTOC SHA-256 |
| 152 | 8 | Checksum offset |

## Entry: 64 bytes

| Size | Field |
|---:|---|
| 8 | Absolute uncompressed tar offset |
| 8 | File-relative payload offset |
| 4 | Chunk length |
| 4 | File ID |
| 32 | Chunk SHA-256 |
| 4 | Boundary flags |
| 4 | Reserved |

## File record: 64 bytes

| Size | Field |
|---:|---|
| 8 | Payload start in uncompressed tar |
| 8 | Payload size |
| 8 | First entry index |
| 4 | Entry count |
| 4 | Path offset in string table |
| 4 | Path length |
| 4 | Mode |
| 4 | File flags |
| 20 | Reserved |

The path table concatenates raw path bytes. A 32-byte SHA-256 over every preceding artifact byte follows the table.

The format is mmap-friendly: fixed records can be decoded directly from mapped pages, while paths are materialized only when requested. Runtime lookup uses binary search over sorted entries. Sparse gaps are valid and indicate fallback bytes.
