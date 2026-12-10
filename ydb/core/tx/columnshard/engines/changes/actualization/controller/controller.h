#pragma once
#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>

#include <ydb/library/accessor/accessor.h>

namespace NKikimr::NOlap::NActualizer {

class TController {
private:
    THashMap<NActualizer::TRWAddress, i32> ActualizationsInProgress;
    ui32 GetLimitForAddress(const NActualizer::TRWAddress& address, bool packedBloomGroup) const;

public:
    void StartActualization(const NActualizer::TRWAddress& address, bool packedBloomGroup) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
            {"event", "actualization_start"},
            {"count", ActualizationsInProgress[address]},
            {"limit", GetLimitForAddress(address, packedBloomGroup)},
            {"rw", address.DebugString()});
        YDB_LOG_VERIFY(++ActualizationsInProgress[address] <= (i32)GetLimitForAddress(address, packedBloomGroup));
    }

    void FinishActualization(const NActualizer::TRWAddress& address, bool packedBloomGroup) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
            {"event", "actualization_finished"},
            {"count", ActualizationsInProgress[address]},
            {"limit", GetLimitForAddress(address, packedBloomGroup)},
            {"rw", address.DebugString()});
        YDB_LOG_VERIFY(--ActualizationsInProgress[address] >= 0);
    }

    bool IsNewTaskAvailable(const NActualizer::TRWAddress& address, const ui32 readyTemporaryTasks, bool packedBloomGroup) const {
        auto it = ActualizationsInProgress.find(address);
        if (it == ActualizationsInProgress.end()) {
            return readyTemporaryTasks < GetLimitForAddress(address, packedBloomGroup);
        } else {
            return it->second + readyTemporaryTasks < GetLimitForAddress(address, packedBloomGroup);
        }
    }
};

}   // namespace NKikimr::NOlap::NActualizer
