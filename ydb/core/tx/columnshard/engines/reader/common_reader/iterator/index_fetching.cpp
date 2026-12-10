#include "index_fetching.h"

#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

namespace NKikimr::NOlap::NIndexes {

namespace {

TString GetStorageIdForIndexChunk(
    const NReader::NCommon::IDataSource& source, const std::shared_ptr<IIndexMeta>& indexMeta, const std::optional<TBlobRange>& blobRange) {
    if (blobRange && blobRange->BlobId.GetDsGroup() == Max<ui32>()) {
        return source.GetPortionAccessor().GetPortionInfo().GetMeta().GetTierName();
    }
    return source.GetIndexStorageId(indexMeta->GetIndexId());
}

}   // namespace

void TIndexFetcherLogic::DoStart(TReadActionsCollection& nextRead, NReader::NCommon::TFetchingResultContext& context) {
    TBlobsAction blobsAction(StoragesManager, NBlobOperations::EConsumer::SCAN);
    auto& source = context.GetSource();
    GetObjectHedgeControl = source.GetContext()->GetGetObjectHedgeControl();
    const auto& portionAccessor = source.GetPortionAccessor();
    auto indexChunks = portionAccessor.GetIndexChunksPointers(IndexMeta->GetIndexId());
    if (PackedMember) {
        YDB_LOG_VERIFY(indexChunks.size() == 1);
        PackedRange.emplace(PackedMember->BlobId, 0, PackedMember->BlobId.BlobSize());
        PackedStorageId = GetStorageIdForIndexChunk(source, IndexMeta, PackedRange);
        PackedRecordsCount = indexChunks.front()->GetRecordsCount();
        PackedReadState = source.GetContext()->GetPackedBloomReadState(PackedRange->BlobId);
        PackedReadStarted = PackedReadState->TryStartRead();
        if (PackedReadStarted) {
            auto reading = blobsAction.GetReading(PackedStorageId);
            reading->SetRequestContext(GetObjectHedgeControl);
            reading->AddRange(*PackedRange);
            nextRead.Add(reading);
            NYDBTest::TControllers::GetColumnShardController()->OnPackedBloomGroupReadStarted(PackedRange->BlobId.ToStringNew());
        }
        return;
    }
    for (auto&& i : indexChunks) {
        if (i->HasBlobData()) {
            TChunkOriginalData originalData(i->GetBlobDataVerified());
            const TString storageId = GetStorageIdForIndexChunk(source, IndexMeta, std::nullopt);
            FetchingStorageIds.emplace_back(storageId);
            Fetching.emplace_back(TIndexChunkFetching(
                storageId, IndexAddressesVector, originalData, IndexMeta->BuildHeader(originalData).DetachResult(), i->GetRecordsCount()));
        } else {
            const TBlobRange blobRange = portionAccessor.RestoreBlobRange(i->GetBlobRangeVerified());
            const TString storageId = GetStorageIdForIndexChunk(source, IndexMeta, blobRange);
            FetchingStorageIds.emplace_back(storageId);
            TChunkOriginalData originalData(blobRange);
            Fetching.emplace_back(TIndexChunkFetching(
                storageId, IndexAddressesVector, originalData, IndexMeta->BuildHeader(originalData).DetachResult(), i->GetRecordsCount()));
        }
    }
    THashMap<TString, std::vector<TBlobRange>> rangesByStorage;
    YDB_LOG_VERIFY(Fetching.size() == FetchingStorageIds.size());
    for (ui32 idx = 0; idx < Fetching.size(); ++idx) {
        auto rangesLocal = Fetching[idx].GetResult().GetRangesToFetch();
        auto& ranges = rangesByStorage[FetchingStorageIds[idx]];
        ranges.insert(ranges.end(), rangesLocal.begin(), rangesLocal.end());
    }
    for (auto&& [storageId, ranges] : rangesByStorage) {
        std::sort(ranges.begin(), ranges.end());
        ranges.erase(std::unique(ranges.begin(), ranges.end()), ranges.end());
        if (ranges.empty()) {
            continue;
        }
        std::shared_ptr<IBlobsReadingAction> reading = blobsAction.GetReading(storageId);
        reading->SetRequestContext(GetObjectHedgeControl);
        for (auto&& i : ranges) {
            reading->AddRange(i);
        }
        nextRead.Add(reading);
    }
}

void TIndexFetcherLogic::DoOnDataReceived(TReadActionsCollection& nextRead, NBlobOperations::NRead::TCompositeReadBlobs& blobs) {
    if (PackedReadState) {
        if (PackedReadStarted) {
            auto guard = blobs.BuildGuard();
            PackedReadState->Publish(guard.ExtractVerified(PackedStorageId, *PackedRange));
        }
        return;
    }
    if (blobs.IsEmpty()) {
        return;
    }
    TBlobsAction blobsAction(StoragesManager, NBlobOperations::EConsumer::SCAN);
    THashMap<TString, std::vector<TBlobRange>> rangesByStorage;
    {
        auto g = blobs.BuildGuard();
        YDB_LOG_VERIFY(Fetching.size() == FetchingStorageIds.size());
        for (ui32 idx = 0; idx < Fetching.size(); ++idx) {
            Fetching[idx].FetchFrom(IndexMeta, FetchingStorageIds[idx], g);
            auto rangesLocal = Fetching[idx].GetResult().GetRangesToFetch();
            auto& ranges = rangesByStorage[FetchingStorageIds[idx]];
            ranges.insert(ranges.end(), rangesLocal.begin(), rangesLocal.end());
        }
    }
    for (auto&& [storageId, ranges] : rangesByStorage) {
        std::sort(ranges.begin(), ranges.end());
        ranges.erase(std::unique(ranges.begin(), ranges.end()), ranges.end());
        if (ranges.empty()) {
            continue;
        }
        auto reading = blobsAction.GetReading(storageId);
        reading->SetRequestContext(GetObjectHedgeControl);
        for (auto&& i : ranges) {
            reading->AddRange(i);
        }
        nextRead.Add(reading);
    }
}

TConclusionStatus TIndexFetcherLogic::DoOnDataCollected(NReader::NCommon::TFetchingResultContext& context) {
    if (PackedReadState) {
        if (PackedReadState->HasFailed()) {
            return TConclusionStatus::Fail("Packed Bloom group read failed");
        }
        TChunkOriginalData originalData(PackedReadState->GetFilter(PackedMember->Slot));
        Fetching.emplace_back(TIndexChunkFetching(
            PackedStorageId, IndexAddressesVector, originalData, IndexMeta->BuildHeader(originalData).DetachResult(), PackedRecordsCount));
    }
    if (Fetching.empty()) {
        return TConclusionStatus::Success();
    }
    const bool hasIndex = context.GetIndexes().HasIndex(IndexMeta->GetIndexId());
    std::vector<std::vector<TString>> data;
    data.resize(IndexAddressesVector.size());
    for (auto&& i : Fetching) {
        if (!hasIndex) {
            context.GetIndexes().StartChunk(IndexMeta->GetIndexId(), IndexMeta, i.GetHeader(), i.GetRecordsCount());
        }
        ui32 idx = 0;
        for (auto&& c : i.GetResult().GetColumnsFetching()) {
            YDB_LOG_VERIFY(idx < data.size());
            data[idx].emplace_back(c.GetBlobData());
            ++idx;
        }
    }
    for (ui32 idx = 0; idx < IndexAddressesVector.size(); ++idx) {
        auto it = IndexAddresses.find(IndexAddressesVector[idx]);
        YDB_LOG_VERIFY(it != IndexAddresses.end());
        for (auto&& originalDataAddress : it->second) {
            YDB_LOG_VERIFY(idx < data.size());
            context.GetIndexes().AddData(originalDataAddress, IndexAddressesVector[idx], data[idx]);
        }
    }
    return TConclusionStatus::Success();
}

}   // namespace NKikimr::NOlap::NIndexes
