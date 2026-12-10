#include "context.h"

#include <ydb/core/tx/columnshard/common/limits.h>
#include <ydb/core/tx/columnshard/data_locks/manager/manager.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

namespace NKikimr::NOlap::NActualizer {

TTieringProcessContext::TTieringProcessContext(const ui64 memoryUsageLimit, const TSaverContext& saverContext,
    const std::shared_ptr<NDataLocks::TManager>& dataLocksManager, const TVersionedIndex& versionedIndex,
    const NColumnShard::TEngineLogsCounters& counters, const std::shared_ptr<TController>& controller)
    : VersionedIndex(versionedIndex)
    , MemoryUsageLimit(memoryUsageLimit)
    , SaverContext(saverContext)
    , Counters(counters)
    , Controller(controller)
    , ActualInstant(TlsActivationContext ? AppData()->TimeProvider->Now() : TInstant::Now())
    , DataLocksManager(dataLocksManager)
{
}

TTieringProcessContext::EAddPortionResult TTieringProcessContext::AddPortion(
    const std::shared_ptr<const TPortionInfo>& info, TPortionEvictionFeatures&& features, const std::optional<TDuration> dWait) {
    if (!UsedPortions.emplace(info->GetAddress()).second) {
        return EAddPortionResult::PORTION_LOCKED;
    }
    if (DataLocksManager->IsLocked(*info, NDataLocks::ELockCategory::Actualization)) {
        Counters.OnActualizationSkipRWProgress();
        return EAddPortionResult::PORTION_LOCKED;
    }

    const auto buildNewTask = [&]() {
        return TTaskConstructor(
            TTTLColumnEngineChanges::BuildMemoryPredictor(), std::make_shared<TTTLColumnEngineChanges>(features.GetRWAddress(), SaverContext));
    };
    auto it = Tasks.find(features.GetRWAddress());
    if (it != Tasks.end() && it->second.back().GetTask()->GetPackedBloomGroupPortionsCount() > 1) {
        return EAddPortionResult::TASK_LIMIT_EXCEEDED;
    }
    if (it == Tasks.end()) {
        if (!Controller->IsNewTaskAvailable(features.GetRWAddress(), 0, false)) {
            return EAddPortionResult::TASK_LIMIT_EXCEEDED;
        }
        std::vector<TTaskConstructor> tasks = { buildNewTask() };
        it = Tasks.emplace(features.GetRWAddress(), std::move(tasks)).first;
    }
    if (!it->second.back().CanTakePortionInTx(info, VersionedIndex)) {
        if (Controller->IsNewTaskAvailable(it->first, it->second.size(), false)) {
            it->second.emplace_back(buildNewTask());
        } else {
            return EAddPortionResult::TASK_LIMIT_EXCEEDED;
        }
        features.OnSkipPortionWithProcessMemory(Counters, *dWait);
    }
    if (features.NeedRewrite()) {
        if (MemoryUsageLimit <= it->second.back().GetMemoryUsage()) {
            if (Controller->IsNewTaskAvailable(it->first, it->second.size(), false)) {
                it->second.emplace_back(buildNewTask());
            } else {
                return EAddPortionResult::TASK_LIMIT_EXCEEDED;
            }
            features.OnSkipPortionWithTxLimit(Counters, *dWait);
        }
        it->second.back().MutableMemoryUsage() = it->second.back().GetMemoryPredictor()->AddPortion(info);
    }
    it->second.back().TakePortionInTx(info, VersionedIndex);
    if (features.GetTargetTierName() == NTiering::NCommon::DeleteTierName) {
        YDB_LOG_VERIFY(dWait);
        Counters.OnPortionToDrop(info->GetTotalBlobBytes(), *dWait);
        it->second.back().GetTask()->AddPortionToRemove(info);
        YDB_LOG_VERIFY(!it->second.back().GetTask()->GetPortionsToEvictCount(),
            {"rw", features.GetRWAddress().DebugString()},
            {"f", it->first.DebugString()});
    } else {
        if (!dWait) {
            YDB_LOG_VERIFY(features.GetPortionSchemaVersion() < features.GetTargetScheme()->GetVersion());
        } else {
            Counters.OnPortionToEvict(info->GetTotalBlobBytes(), *dWait);
        }
        it->second.back().GetTask()->AddPortionToEvict(info, std::move(features));
        YDB_LOG_VERIFY(!it->second.back().GetTask()->GetPortionsToRemove().HasPortions(),
            {"rw", features.GetRWAddress().DebugString()},
            {"f", it->first.DebugString()});
    }
    return EAddPortionResult::SUCCESS;
}

TTieringProcessContext::EAddPortionResult TTieringProcessContext::AddGroup(std::vector<TGroupPortion>&& portions,
    std::vector<std::unique_ptr<NDataLocks::TLockLease>>&& reservations, std::vector<ui32>&& indexIds, const ui32 portionsCount,
    const TString& storageId) {
    YDB_LOG_VERIFY(!portions.empty() && portions.size() == reservations.size());
    const auto address = portions.front().Features.GetRWAddress();
    auto it = Tasks.find(address);
    if (!Controller->IsNewTaskAvailable(address, it == Tasks.end() ? 0 : it->second.size(), true)) {
        return EAddPortionResult::TASK_LIMIT_EXCEEDED;
    }
    auto task = std::make_shared<TTTLColumnEngineChanges>(address, SaverContext);
    TTaskConstructor constructor(TTTLColumnEngineChanges::BuildMemoryPredictor(), task);
    for (const auto& member : portions) {
        if (UsedPortions.contains(member.Portion->GetAddress()) ||
            DataLocksManager->IsLocked(*member.Portion, NDataLocks::ELockCategory::Actualization)) {
            return EAddPortionResult::PORTION_LOCKED;
        }
        if (!constructor.CanTakePortionInTx(member.Portion, VersionedIndex) ||
            (constructor.GetPortionsCount() && MemoryUsageLimit <= constructor.GetMemoryUsage())) {
            return EAddPortionResult::GROUP_TOO_LARGE;
        }
        constructor.MutableMemoryUsage() = constructor.GetMemoryPredictor()->AddPortion(member.Portion);
        constructor.TakePortionInTx(member.Portion, VersionedIndex);
    }
    task->SetPackedBloomIndexIds(std::move(indexIds), portionsCount);
    task->SetPackedBloomStorageId(storageId);
    for (size_t i = 0; i < portions.size(); ++i) {
        auto& member = portions[i];
        YDB_LOG_VERIFY(UsedPortions.emplace(member.Portion->GetAddress()).second);
        Counters.OnPortionToEvict(member.Portion->GetTotalBlobBytes(), member.Lateness);
        task->AddPortionToEvict(member.Portion, std::move(member.Features));
        task->AddReservation(std::move(reservations[i]));
    }
    Tasks[address].emplace_back(std::move(constructor));
    return EAddPortionResult::SUCCESS;
}

}   // namespace NKikimr::NOlap::NActualizer
