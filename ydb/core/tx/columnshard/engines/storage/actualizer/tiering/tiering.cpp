#include "tiering.h"

#include <ydb/core/tx/columnshard/data_locks/locks/list.h>
#include <ydb/core/tx/columnshard/data_locks/manager/manager.h>
#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/tx/columnshard/engines/changes/actualization/construction/context.h>
#include <ydb/core/tx/columnshard/engines/column_engine.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/versioned_index.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

#include <algorithm>

namespace NKikimr::NOlap::NActualizer {

namespace {

bool NeedsTierChange(const TString& current, const TString& target, const TTiering& tiering, const bool tieringNeedActualization) {
    if (current == target) {
        return false;
    }

    if (tieringNeedActualization || current == IStoragesManager::DefaultStorageId || target == IStoragesManager::DefaultStorageId ||
        target == NTiering::NCommon::DeleteTierName) {
        return true;
    }

    using NColumnShard::NTiers::TExternalStorageId;
    const auto currentStorage = TExternalStorageId::FromString(current);
    if (currentStorage.GetConfigPath() != TExternalStorageId::FromString(target).GetConfigPath()) {
        return true;
    }

    for (auto&& tier : tiering.GetOrderedTiers()) {
        if (tier.Get().GetExternalStorageId() == currentStorage) {
            return true;
        }
    }

    return false;
}

}   // namespace

std::optional<TTieringActualizer::TFullActualizationInfo> TTieringActualizer::BuildActualizationInfo(
    const TPortionInfo& portion, const TInstant now) const {
    std::shared_ptr<ISnapshotSchema> portionSchema = portion.GetSchema(VersionedIndex);
    std::shared_ptr<ISnapshotSchema> targetSchema = portion.GetRewriteSchema(VersionedIndex);
    const TString& currentTierName = portion.GetTierNameDef(IStoragesManager::DefaultStorageId);

    if (Tiering) {
        YDB_LOG_VERIFY(TieringColumnId);
        std::shared_ptr<arrow::Scalar> max;
        {
            auto it = MaxByPortionId.find(portion.GetPortionId());
            if (it == MaxByPortionId.end()) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
                    {"event", "skip_add_portion"},
                    {"reason", "data not ready"});
                return {};
            } else if (!it->second) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
                    {"event", "skip_add_portion"},
                    {"reason", "no data for ttl usage (need to create index or use first pk column)"});
                return {};
            } else {
                max = it->second;
            }
        }
        const bool skipEviction = !NYDBTest::TControllers::GetColumnShardController()->CheckPortionForEvict(portion);
        auto tieringInfo = Tiering->GetTierToMove(
            max, now, skipEviction, portionSchema->GetIndexInfo().GetColumnFeaturesVerified(*TieringColumnId).GetTypeInfo().GetTypeId());
        YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"tieringInfo", tieringInfo.DebugString()});
        std::optional<i64> d;
        std::set<TString> storagesWrite;
        TString targetTierName;
        if (NeedsTierChange(currentTierName, tieringInfo.GetCurrentTierName(), *Tiering,
                VersionedIndex.GetLastSchema()->GetIndexInfo().GetTieringNeedActualization())) {
            d = -1 * tieringInfo.GetCurrentTierLag().GetValue();
            targetTierName = tieringInfo.GetCurrentTierName();
        } else if (tieringInfo.GetNextTierName()) {
            // DyNumber can represent dates beyond the signed scheduling range.
            d = Min<ui64>(tieringInfo.GetNextTierWaitingVerified().GetValue(), Max<i64>());
            targetTierName = tieringInfo.GetNextTierNameVerified();
        }
        if (d) {
            //            if (currentTierName == "deploy_logs_s3" && targetTierName == IStoragesManager::DefaultStorageId) {
            //                YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            //                    {"tieringInfo", tieringInfo.DebugString()},
            //                    {"max", max->ToString()},
            //                    {"now", now},
            //                    {"d", *d},
            //                    {"tiering", Tiering->GetDebugString()},
            //                    {"pathId", PathId});
            //                YDB_LOG_VERIFY(false,
            //                    {"tieringInfo", tieringInfo.DebugString()},
            //                    {"max", max->ToString()},
            //                    {"now", now},
            //                    {"d", *d},
            //                    {"tiering", Tiering->GetDebugString()},
            //                    {"pathId", PathId});
            //            }
            auto storagesWrite = targetSchema->GetIndexInfo().GetUsedStorageIds(targetTierName);
            auto storagesRead = portionSchema->GetIndexInfo().GetUsedStorageIds(currentTierName);
            return TFullActualizationInfo(TRWAddress(std::move(storagesRead), std::move(storagesWrite)), targetTierName, *d, targetSchema);
        } else {
            YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
                {"event", "skip_add_portion"},
                {"reason", "no_eviction"},
                {"portion", portion.GetPortionId()},
                {"skipEviction", skipEviction},
                {"optimized", portion.HasRuntimeFeature(NOlap::TPortionInfo::ERuntimeFeature::Optimized)},
                {"hasInsertWriteId", portion.GetPortionType()});
            return {};
        }
    } else if (currentTierName != IStoragesManager::DefaultStorageId) {
        //        if (currentTierName == "deploy_logs_s3") {
        //            YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        //                  {"pathId", PathId});
        //            YDB_LOG_VERIFY(false,
        //                  {"pathId", PathId});
        //        }
        auto storagesWrite = targetSchema->GetIndexInfo().GetUsedStorageIds(IStoragesManager::DefaultStorageId);
        auto storagesRead = portionSchema->GetIndexInfo().GetUsedStorageIds(currentTierName);
        TRWAddress address(std::move(storagesRead), std::move(storagesWrite));
        return TFullActualizationInfo(std::move(address), IStoragesManager::DefaultStorageId, 0, targetSchema);
    }
    YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
        {"event", "skip_add_portion"},
        {"reason", "no_tiering"});
    return {};
}

void TTieringActualizer::AddPortionImpl(const TPortionInfo& portion, const TInstant now) {
    auto info = BuildActualizationInfo(portion, now);
    if (!info) {
        return;
    }
    YDB_LOG_VERIFY(PortionIdByWaitDuration[info->GetAddress()].AddPortion(*info, portion.GetPortionId(), now));
    auto address = info->GetAddress();
    TFindActualizationInfo findId(std::move(address), info->GetWaitInstant(now));
    YDB_LOG_VERIFY(PortionsInfo.emplace(portion.GetPortionId(), std::move(findId)).second);
}

void TTieringActualizer::DoAddPortion(const TPortionInfo& portion, const TAddExternalContext& addContext) {
    YDB_LOG_VERIFY(PathId == portion.GetPathId());
    if (!addContext.GetPortionExclusiveGuarantee()) {
        if (PortionsInfo.contains(portion.GetPortionId())) {
            return;
        }
    } else {
        YDB_LOG_VERIFY(!PortionsInfo.contains(portion.GetPortionId()),
            {"id", portion.GetPortionId()},
            {"pathId", portion.GetPathId()});
        YDB_LOG_VERIFY(!NewPortionIds.contains(portion.GetPortionId()),
            {"id", portion.GetPortionId()},
            {"pathId", portion.GetPathId()});
    }
    if (!Tiering || MaxByPortionId.contains(portion.GetPortionId())) {
        AddPortionImpl(portion, addContext.GetNow());
    } else {
        auto schema = portion.GetSchema(VersionedIndex);
        if (*TValidator::CheckNotNull(TieringColumnId) == schema->GetIndexInfo().GetPKColumnIds().front()) {
            NYDBTest::TControllers::GetColumnShardController()->OnMaxValueUsage();
            const auto lastPk = portion.IndexKeyEnd();
            const auto max = lastPk.GetScalar(0);
            YDB_LOG_VERIFY(MaxByPortionId.emplace(portion.GetPortionId(), max).second);
            AddPortionImpl(portion, addContext.GetNow());
        } else {
            NewPortionIds.emplace(portion.GetPortionId());
        }
    }
}

void TTieringActualizer::ActualizePortionInfo(const TPortionDataAccessor& accessor, const TActualizationContext& context) {
    if (!NewPortionIds.erase(accessor.GetPortionInfo().GetPortionId())) {
        return;
    }
    if (NewPortionIds.empty()) {
        NYDBTest::TControllers::GetColumnShardController()->OnTieringMetadataActualized();
    }
    auto& portion = accessor.GetPortionInfo();
    if (Tiering) {
        std::shared_ptr<ISnapshotSchema> portionSchema = portion.GetSchema(VersionedIndex);
        std::shared_ptr<arrow::Scalar> max;
        YDB_LOG_VERIFY(*TieringColumnId != portionSchema->GetIndexInfo().GetPKColumnIds().front());
        if (auto indexMeta = portionSchema->GetIndexInfo().GetIndexMetaMinMax(*TieringColumnId)) {
            NYDBTest::TControllers::GetColumnShardController()->OnStatisticsUsage(NIndexes::TIndexMetaContainer(indexMeta));
            const std::vector<TString> data = accessor.GetIndexInplaceDataOptional(indexMeta->GetIndexId());
            if (!data.empty()) {
                auto type = portionSchema->GetIndexInfo().GetColumnFieldVerified(*TieringColumnId)->type();
                auto minmax = NArrow::NAccessor::TMinMax::MakeNull(type);
                for (auto&& d : data) {
                    minmax.UniteWith(NArrow::NAccessor::TMinMax::FromBinaryString(d, type));
                }
                max = minmax.Max();
            }
        }
        YDB_LOG_VERIFY(MaxByPortionId.emplace(portion.GetPortionId(), max).second);
    }
    AddPortionImpl(portion, context.GetNow());
}

void TTieringActualizer::DoRemovePortion(const ui64 portionId) {
    BloomReservations.erase(portionId);
    MaxByPortionId.erase(portionId);
    NewPortionIds.erase(portionId);
    auto it = PortionsInfo.find(portionId);
    if (it == PortionsInfo.end()) {
        return;
    }
    auto itAddress = PortionIdByWaitDuration.find(it->second.GetRWAddress());
    YDB_LOG_VERIFY(itAddress != PortionIdByWaitDuration.end());
    if (itAddress->second.RemovePortion(it->second, portionId)) {
        PortionIdByWaitDuration.erase(itAddress);
    }
    PortionsInfo.erase(it);
}

std::optional<TTieringActualizer::TPackedBloomSettings> TTieringActualizer::GetTieredBloomGroupSettings(
    const TFullActualizationInfo& info) const {
    if (info.GetTargetTierName() == IStoragesManager::DefaultStorageId || info.GetTargetTierName() == NTiering::NCommon::DeleteTierName) {
        return std::nullopt;
    }
    TPackedBloomSettings result;
    for (const auto& [indexId, indexMeta] : info.GetTargetScheme()->GetIndexInfo().GetIndexes()) {
        const auto& meta = *indexMeta.GetObjectPtrVerified();
        const ui32 groupSize = meta.GetPackedGroupPortionsCount();
        if (groupSize > 1 && meta.GetClassName() == NIndexes::TBloomIndexMeta::GetClassNameStatic() && meta.GetInheritPortionStorage() &&
            meta.GetDefaultStorageId() == IStoragesManager::DefaultStorageId) {
            if (result.GroupSize && result.GroupSize != groupSize) {
                return std::nullopt;
            }
            result.GroupSize = groupSize;
            result.IndexIds.emplace_back(indexId);
        }
    }
    if (result.IndexIds.empty()) {
        return std::nullopt;
    }
    std::sort(result.IndexIds.begin(), result.IndexIds.end());
    return result;
}

bool TTieringActualizer::ReserveBloomPortions(
    const std::vector<TReadyBloomPortion>& portions, const size_t first, const size_t count, TTieringProcessContext& tasksContext) {
    size_t newReservations = 0;
    for (size_t i = first; i < first + count; ++i) {
        if (!BloomReservations.contains(portions[i].Portion->GetPortionId())) {
            if (tasksContext.DataLocksManager->IsLocked(*portions[i].Portion, NDataLocks::ELockCategory::Actualization)) {
                return false;
            }
            ++newReservations;
        }
    }
    if (BloomReservations.size() + newReservations > portions[first].GroupSize) {
        return false;
    }
    for (size_t i = first; i < first + count; ++i) {
        const auto& portion = portions[i].Portion;
        if (BloomReservations.contains(portion->GetPortionId())) {
            continue;
        }
        const TString name = TStringBuilder() << "packed-bloom-tiering:" << PathId.GetRawValue() << ":" << portion->GetPortionId();
        auto lock = std::make_shared<NDataLocks::TListPortionsLock>(
            name, std::vector<TPortionInfo::TConstPtr>{ portion }, NDataLocks::ELockCategory::TieringReservation);
        auto guard = tasksContext.DataLocksManager->RegisterLock(lock);
        BloomReservations.emplace(portion->GetPortionId(), std::make_unique<NDataLocks::TLockLease>(tasksContext.DataLocksManager, guard));
    }
    return true;
}

size_t TTieringActualizer::ProcessBloomRun(
    const std::vector<TReadyBloomPortion>& portions, TTieringProcessContext& tasksContext, THashSet<ui64>& selected, THashSet<ui64>& deferred) {
    const ui32 groupSize = portions.front().GroupSize;
    size_t first = 0;
    for (; first + groupSize <= portions.size(); first += groupSize) {
        if (!ReserveBloomPortions(portions, first, groupSize, tasksContext)) {
            continue;
        }
        std::vector<TTieringProcessContext::TGroupPortion> members;
        std::vector<std::unique_ptr<NDataLocks::TLockLease>> leases;
        for (size_t i = first; i < first + groupSize; ++i) {
            const auto& candidate = portions[i];
            auto schema = candidate.Portion->GetSchema(VersionedIndex);
            TPortionEvictionFeatures features(candidate.Portion->GetSchemaVersionVerified(), schema, candidate.Info.GetTargetScheme(),
                candidate.Portion->GetTierNameDef(IStoragesManager::DefaultStorageId));
            features.SetTargetTierName(candidate.Info.GetTargetTierName());
            members.emplace_back(TTieringProcessContext::TGroupPortion{ candidate.Portion, std::move(features), candidate.Info.GetLateness() });
            auto reservation = BloomReservations.find(candidate.Portion->GetPortionId());
            leases.emplace_back(std::move(reservation->second));
            BloomReservations.erase(reservation);
        }
        const auto result = tasksContext.AddGroup(std::move(members), std::move(leases), std::vector<ui32>(portions[first].IndexIds), groupSize,
            portions[first].Info.GetTargetTierName());
        for (size_t i = first; i < first + groupSize; ++i) {
            const ui64 portionId = portions[i].Portion->GetPortionId();
            if (result == TTieringProcessContext::EAddPortionResult::SUCCESS) {
                selected.emplace(portionId);
            } else if (result != TTieringProcessContext::EAddPortionResult::GROUP_TOO_LARGE) {
                deferred.emplace(portionId);
            }
        }
    }
    return first;
}

THashSet<ui64> TTieringActualizer::ExtractPackedBloomGroups(
    TTieringProcessContext& tasksContext, const TExternalTasksContext& externalContext, THashSet<ui64>& selected) {
    THashSet<ui64> deferred;
    std::vector<std::shared_ptr<TPortionInfo>> sorted;
    for (const auto& [_, portion] : externalContext.GetPortions()) {
        if (portion->GetPathId() == PathId) {
            sorted.emplace_back(portion);
        }
    }
    std::sort(sorted.begin(), sorted.end(), [](const auto& left, const auto& right) {
        if (left->IndexKeyStart() < right->IndexKeyStart()) {
            return true;
        }
        if (right->IndexKeyStart() < left->IndexKeyStart()) {
            return false;
        }
        return left->GetPortionId() < right->GetPortionId();
    });
    std::vector<std::vector<TReadyBloomPortion>> runs;
    std::vector<TReadyBloomPortion> run;
    for (const auto& portion : sorted) {
        auto info = BuildActualizationInfo(*portion, tasksContext.GetActualInstant());
        if (!PortionsInfo.contains(portion->GetPortionId()) || !info ||
            info->GetWaitInstant(tasksContext.GetActualInstant()) > tasksContext.GetActualInstant() ||
            portion->GetTierNameDef(IStoragesManager::DefaultStorageId) == info->GetTargetTierName()) {
            continue;
        }
        auto settings = GetTieredBloomGroupSettings(*info);
        if (!settings) {
            continue;
        }
        if (!run.empty() &&
            (run.front().Info.GetAddress() != info->GetAddress() || run.front().Info.GetTargetTierName() != info->GetTargetTierName() ||
                run.front().IndexIds != settings->IndexIds || run.front().GroupSize != settings->GroupSize)) {
            runs.emplace_back(std::move(run));
            run.clear();
        }
        run.emplace_back(TReadyBloomPortion{ portion, std::move(*info), std::move(settings->IndexIds), settings->GroupSize });
    }
    if (!run.empty()) {
        runs.emplace_back(std::move(run));
    }
    BloomReservations.clear();
    std::optional<std::pair<size_t, size_t>> firstIncomplete;
    for (size_t i = 0; i < runs.size(); ++i) {
        const size_t first = ProcessBloomRun(runs[i], tasksContext, selected, deferred);
        if (!firstIncomplete && first < runs[i].size()) {
            firstIncomplete.emplace(i, first);
        }
    }
    if (firstIncomplete) {
        const auto& [runIndex, first] = *firstIncomplete;
        const auto& incomplete = runs[runIndex];
        if (ReserveBloomPortions(incomplete, first, incomplete.size() - first, tasksContext)) {
            for (size_t i = first; i < incomplete.size(); ++i) {
                deferred.emplace(incomplete[i].Portion->GetPortionId());
            }
        }
    }
    return deferred;
}

void TTieringActualizer::DoExtractTasks(
    TTieringProcessContext& tasksContext, const TExternalTasksContext& externalContext, TInternalTasksContext& /*internalContext*/) {
    THashSet<ui64> portionIds;
    THashSet<ui64> rejectedPortions;
    bool hasPackedBloom = false;
    if (Tiering) {
        for (const auto& [_, indexMeta] : VersionedIndex.GetLastSchema()->GetIndexInfo().GetIndexes()) {
            if (indexMeta.GetObjectPtrVerified()->GetPackedGroupPortionsCount() > 1) {
                hasPackedBloom = true;
                break;
            }
        }
    }
    const THashSet<ui64> deferred = hasPackedBloom ? ExtractPackedBloomGroups(tasksContext, externalContext, portionIds) : THashSet<ui64>();
    for (auto&& [address, addressPortions] : PortionIdByWaitDuration) {
        if (addressPortions.GetPortions().size() && tasksContext.GetActualInstant() < addressPortions.GetPortions().begin()->first) {
            Counters.SkipEvictionForTooEarly->Add(1);
            continue;
        }
        // This is a best-effort check, address might differ from the queue key when the task is built
        if (!tasksContext.IsRWAddressAvailable(address)) {
            Counters.SkipEvictionForLimit->Add(1);
            continue;
        }
        for (auto&& [wInstant, portions] : addressPortions.GetPortions()) {
            if (tasksContext.GetActualInstant() < wInstant) {
                break;
            }
            bool limitEnriched = false;
            for (auto&& p : portions) {
                if (deferred.contains(p) || portionIds.contains(p)) {
                    continue;
                }
                const auto& portion = externalContext.GetPortionVerified(p);
                auto info = BuildActualizationInfo(*portion, tasksContext.GetActualInstant());
                if (!info) {
                    Counters.SkipEvictionForNoLongerNeeded->Add(1);
                    rejectedPortions.insert(p);
                    continue;
                }
                auto portionScheme = portion->GetSchema(VersionedIndex);
                TPortionEvictionFeatures features(portion->GetSchemaVersionVerified(), portionScheme, info->GetTargetScheme(),
                    portion->GetTierNameDef(IStoragesManager::DefaultStorageId));
                features.SetTargetTierName(info->GetTargetTierName());

                switch (tasksContext.AddPortion(portion, std::move(features), info->GetLateness())) {
                    case TTieringProcessContext::EAddPortionResult::TASK_LIMIT_EXCEEDED:
                        Counters.SkipEvictionForLimit->Add(1);
                        limitEnriched = true;
                        break;
                    case TTieringProcessContext::EAddPortionResult::PORTION_LOCKED:
                        break;
                    case TTieringProcessContext::EAddPortionResult::SUCCESS:
                        YDB_LOG_VERIFY(portionIds.emplace(portion->GetPortionId()).second);
                        break;
                    case TTieringProcessContext::EAddPortionResult::GROUP_TOO_LARGE:
                        YDB_LOG_VERIFY(false);
                        break;
                }
                if (limitEnriched) {
                    break;
                }
            }
            if (limitEnriched) {
                break;
            }
        }
    }
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
        {"event", "ExtractTtlTasks"},
        {"totalPortions", PortionsInfo.size()},
        {"tasks", portionIds.size()});
    if (portionIds.size()) {
        ui64 waitDurationEvict = 0;
        ui64 waitQueueEvict = 0;
        ui64 waitDurationDelete = 0;
        ui64 waitQueueDelete = 0;
        for (auto&& i : PortionIdByWaitDuration) {
            std::shared_ptr<NColumnShard::TValueAggregationClient> waitDurationSignal;
            std::shared_ptr<NColumnShard::TValueAggregationClient> queueSizeSignal;
            if (i.first.WriteIs(NTiering::NCommon::DeleteTierName)) {
                i.second.CorrectSignals(waitQueueDelete, waitDurationDelete, tasksContext.GetActualInstant());
            } else {
                i.second.CorrectSignals(waitQueueEvict, waitDurationEvict, tasksContext.GetActualInstant());
            }
        }
        Counters.DifferenceWaitToDelete->SetValue(waitDurationDelete);
        Counters.DifferenceWaitToEvict->SetValue(waitDurationEvict);
        Counters.QueueSizeToDelete->SetValue(waitQueueDelete);
        Counters.QueueSizeToEvict->SetValue(waitQueueEvict);
    }
    for (auto&& i : portionIds) {
        RemovePortion(i);
    }
    for (auto&& i : rejectedPortions) {
        RemovePortion(i);
    }
}

void TTieringActualizer::RefreshScheme(const TAddExternalContext& externalContext) {
    Refresh(Tiering, externalContext);
}

void TTieringActualizer::Refresh(const std::optional<TTiering>& info, const TAddExternalContext& externalContext) {
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_TIERING, "",
        {"event", "refresh_tiering"},
        {"hasTiering", !!info},
        {"tiers", info ? info->GetOrderedTiers().size() : 0},
        {"hadTieringBefore", !!Tiering});
    Tiering = info;
    std::optional<ui32> newTieringColumnId;
    if (Tiering) {
        newTieringColumnId = VersionedIndex.GetLastSchema()->GetColumnId(Tiering->GetEvictColumnName());
    }
    PortionsInfo.clear();
    NewPortionIds.clear();
    PortionIdByWaitDuration.clear();
    BloomReservations.clear();
    if (newTieringColumnId != TieringColumnId) {
        MaxByPortionId.clear();
    }
    TieringColumnId = newTieringColumnId;

    for (auto&& i : externalContext.GetPortions()) {
        AddPortion(i.second, externalContext);
    }
}

namespace {
class TActualizationReply: public IMetadataAccessorResultProcessor {
private:
    std::weak_ptr<TTieringActualizer> TieringActualizer;

    virtual void DoApplyResult(
        NResourceBroker::NSubscribe::TResourceContainer<TDataAccessorsResult>&& result, TColumnEngineForLogs& /*engine*/) override {
        auto locked = TieringActualizer.lock();
        if (!locked) {
            return;
        }

        if (result.GetValue().HasErrors()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"error", "Data accessor result with errors " + result.GetValue().GetErrorMessage()});
        }

        if (result.GetValue().HasRemovedData()) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"error", TStringBuilder{} << "Data accessor result with removed data, " << result.GetValue().GetRemovedData().size()});
        }

        TActualizationContext context(HasAppData() ? AppDataVerified().TimeProvider->Now() : TInstant::Now());
        for (auto&& [_, portion] : result.GetValue().GetPortions()) {
            locked->ActualizePortionInfo(*portion, context);
        }
    }

public:
    TActualizationReply(const std::shared_ptr<TTieringActualizer>& tieringActualizer)
        : TieringActualizer(tieringActualizer)
    {
        YDB_LOG_VERIFY(tieringActualizer);
    }
};

}   // namespace

std::vector<TCSMetadataRequest> TTieringActualizer::BuildMetadataRequests(
    const TInternalPathId /*pathId*/, const THashMap<ui64, TPortionInfo::TPtr>& portions, const std::shared_ptr<TTieringActualizer>& index) {
    if (NewPortionIds.empty()) {
        NYDBTest::TControllers::GetColumnShardController()->OnTieringMetadataActualized();
        return {};
    }

    const ui64 batchMemorySoftLimit = NYDBTest::TControllers::GetColumnShardController()->GetMetadataRequestSoftMemoryLimit();
    std::vector<TCSMetadataRequest> requests;
    std::shared_ptr<TDataAccessorsRequest> currentRequest;
    for (auto&& i : NewPortionIds) {
        if (!currentRequest) {
            currentRequest = std::make_shared<TDataAccessorsRequest>(NGeneralCache::TPortionsMetadataCachePolicy::EConsumer::TTL);
        }
        auto it = portions.find(i);
        YDB_LOG_VERIFY(it != portions.end());
        currentRequest->AddPortion(it->second);
        if (currentRequest->PredictAccessorsMemory(it->second->GetSchema(VersionedIndex)) >= batchMemorySoftLimit) {
            requests.emplace_back(currentRequest, std::make_shared<TActualizationReply>(index));
            currentRequest.reset();
        }
    }
    if (currentRequest) {
        requests.emplace_back(std::move(currentRequest), std::make_shared<TActualizationReply>(index));
    }
    return requests;
}

}   // namespace NKikimr::NOlap::NActualizer
