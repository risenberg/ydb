#include "compacted_blob_constructor.h"

#include <ydb/core/tx/columnshard/blob.h>
#include <ydb/core/tx/columnshard/data_sharing/protos/data.pb.h>
#include <ydb/core/tx/columnshard/defs.h>
#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/tx/columnshard/engines/portions/write_with_blobs.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>
#include <ydb/core/tx/columnshard/splitter/settings.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap {

namespace {

const TIndexChunk* FindSingleIndexChunk(TWritePortionInfoWithBlobsResult& portion, const ui32 indexId) {
    const TIndexChunk* result = nullptr;
    for (const auto& chunk : portion.GetPortionConstructor().GetIndexes()) {
        if (chunk.GetIndexId() == indexId) {
            if (result) {
                return nullptr;
            }
            result = &chunk;
        }
    }
    return result;
}

}   // namespace

void TCompactedWriteController::BuildPackedBloomGroups(TColumnEngineChanges& changes) {
    const ui32 portionsCount = changes.GetPackedBloomGroupPortionsCount();
    if (portionsCount < 2) {
        return;
    }
    const ui64 maxBlobSize =
        NYDBTest::TControllers::GetColumnShardController()->GetBlobSplitSettings(NSplitter::TSplitSettings()).GetMaxBlobSize();
    for (const ui32 indexId : changes.GetPackedBloomIndexIds()) {
        for (ui32 first = 0; first + portionsCount <= changes.GetWritePortionsCount(); first += portionsCount) {
            NKikimrColumnShardDataSharingProto::TPackedBloomGroup group;
            std::vector<ui32> members;
            for (ui32 i = first; i < first + portionsCount; ++i) {
                if (!changes.NeedWritePortion(i)) {
                    break;
                }
                auto* portion = changes.GetWritePortionInfo(i);
                const TIndexChunk* chunk = FindSingleIndexChunk(*portion, indexId);
                if (!chunk) {
                    break;
                }
                *group.AddFilters() = portion->GetIndexChunkDataVerified(chunk->GetAddress());
                members.emplace_back(i);
            }
            if (members.size() != portionsCount || group.ByteSizeLong() > maxBlobSize) {
                continue;
            }
            const TString groupBlob = group.SerializeAsString();
            auto& task = AddWriteTask(
                TBlobWriteInfo::BuildIndexGroupWriteTask(groupBlob, changes.MutableBlobsAction().GetWriting(changes.GetPackedBloomStorageId())));
            WriteVolume += groupBlob.size();
            changes.AddPackedBloomGroup(indexId, task.GetBlobId(), std::move(members));
        }
    }
}

TCompactedWriteController::TCompactedWriteController(const TActorId& dstActor, TAutoPtr<NColumnShard::TEvPrivate::TEvWriteIndex> writeEv)
    : WriteIndexEv(writeEv)
    , DstActor(dstActor)
{
    auto& changes = *WriteIndexEv->IndexChanges;
    BuildPackedBloomGroups(changes);
    for (ui32 i = 0; i < changes.GetWritePortionsCount(); ++i) {
        if (!changes.NeedWritePortion(i)) {
            continue;
        }
        auto* pInfo = changes.GetWritePortionInfo(i);
        Y_ABORT_UNLESS(pInfo);
        TWritePortionInfoWithBlobsResult& portionWithBlobs = *pInfo;
        for (auto&& b : portionWithBlobs.MutableBlobs()) {
            auto& task = AddWriteTask(
                TBlobWriteInfo::BuildWriteTask(b.GetResultBlob(), changes.MutableBlobsAction().GetWriting(b.GetOperator()->GetStorageId())));
            b.RegisterBlobId(portionWithBlobs, task.GetBlobId());
            WriteVolume += b.GetSize();
        }
    }
}

void TCompactedWriteController::DoOnReadyResult(const NActors::TActorContext& ctx, const NColumnShard::TBlobPutResult::TPtr& putResult) {
    WriteIndexEv->PutResult = NYDBTest::TControllers::GetColumnShardController()->OverrideBlobPutResultOnCompaction(putResult, GetBlobActions());
    ctx.Send(DstActor, WriteIndexEv.Release());
}

TCompactedWriteController::~TCompactedWriteController() {
    if (WriteIndexEv && WriteIndexEv->IndexChanges) {
        WriteIndexEv->IndexChanges->AbortEmergency("TCompactedWriteController destructed with WriteIndexEv and WriteIndexEv->IndexChanges");
    }
}

const NKikimr::NOlap::TBlobsAction& TCompactedWriteController::GetBlobsAction() {
    return WriteIndexEv->IndexChanges->GetBlobsAction();
}

void TCompactedWriteController::DoAbort(const TString& reason) {
    YDB_LOG_WARN("",
        {"event", "TCompactedWriteController::DoAbort"},
        {"reason", reason});
}

}   // namespace NKikimr::NOlap
