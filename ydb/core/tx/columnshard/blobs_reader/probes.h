#pragma once

#include <library/cpp/lwtrace/all.h>

#include <cstddef>

namespace NKikimr::NOlap {

#define YDB_CS_BLOB_READ(PROBE, EVENT, GROUPS, TYPES, NAMES)                                                            \
    PROBE(ColumnsFetcherTaskCreated, GROUPS("BlobRead"), TYPES(ui64, ui64, ui64, ui64, ui64),                           \
        NAMES("taskId", "pathId", "tabletId", "txId", "sourceId"))                                                      \
    PROBE(BlobReadActorStarted, GROUPS("BlobRead"), TYPES(ui64), NAMES("taskId"))                                       \
    PROBE(BlobReadActorWaiting, GROUPS("BlobRead"), TYPES(ui64, i64), NAMES("taskId", "rangesCount"))                   \
    PROBE(BlobReadRangeCompleted, GROUPS("BlobRead"), TYPES(ui64, size_t, bool), NAMES("taskId", "bytes", "fromCache")) \
    PROBE(ColumnsFetcherTaskReady, GROUPS("BlobRead"), TYPES(ui64, ui64, ui64, ui64, ui64),                             \
        NAMES("taskId", "pathId", "tabletId", "txId", "sourceId"))

LWTRACE_DECLARE_PROVIDER(YDB_CS_BLOB_READ)

}   // namespace NKikimr::NOlap
