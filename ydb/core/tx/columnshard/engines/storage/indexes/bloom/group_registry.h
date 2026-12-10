#pragma once

#include <ydb/core/tx/columnshard/common/blob.h>
#include <ydb/core/tx/columnshard/common/path_id.h>

#include <util/system/mutex.h>

#include <map>
#include <optional>
#include <tuple>
#include <vector>

namespace NKikimr::NOlap::NIndexes {

class TPackedBloomGroups {
public:
    struct TMember {
        TUnifiedBlobId BlobId;
        ui32 Slot;
    };

    struct TEntry {
        TInternalPathId PathId;
        ui32 IndexId;
        ui64 PortionId;
        TMember Member;
    };

private:
    mutable TMutex Mutex;
    std::map<std::tuple<ui64, ui32, ui64>, TMember> Entries;

public:
    void Replace(std::vector<TEntry>&& entries) {
        TGuard<TMutex> guard(Mutex);
        Entries.clear();
        for (auto& entry : entries) {
            Entries.insert_or_assign(std::make_tuple(entry.PathId.GetRawValue(), entry.IndexId, entry.PortionId), std::move(entry.Member));
        }
    }

    void Add(const TInternalPathId pathId, const ui32 indexId, const ui64 portionId, const TMember& member) {
        TGuard<TMutex> guard(Mutex);
        Entries.insert_or_assign(std::make_tuple(pathId.GetRawValue(), indexId, portionId), member);
    }

    std::optional<TMember> Find(const TInternalPathId pathId, const ui32 indexId, const ui64 portionId) const {
        TGuard<TMutex> guard(Mutex);
        const auto it = Entries.find(std::make_tuple(pathId.GetRawValue(), indexId, portionId));
        if (it == Entries.end()) {
            return std::nullopt;
        }
        return it->second;
    }
};

}   // namespace NKikimr::NOlap::NIndexes
