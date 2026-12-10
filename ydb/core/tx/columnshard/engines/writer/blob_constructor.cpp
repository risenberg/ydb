#include "blob_constructor.h"

namespace NKikimr::NOlap {

TBlobWriteInfo::TBlobWriteInfo(
    const TString& data, const std::shared_ptr<IBlobsWritingAction>& writeOperator, const std::optional<TUnifiedBlobId>& customBlobId)
    : Data(data)
    , WriteOperator(writeOperator)
{
    Y_ABORT_UNLESS(WriteOperator);
    BlobId = WriteOperator->AddDataForWrite(data, customBlobId);
}

TBlobWriteInfo::TBlobWriteInfo(const TString& data, const std::shared_ptr<IBlobsWritingAction>& writeOperator, TUnifiedBlobId blobId)
    : BlobId(std::move(blobId))
    , Data(data)
    , WriteOperator(writeOperator)
{
}

NKikimr::NOlap::TBlobWriteInfo TBlobWriteInfo::BuildWriteTask(
    const TString& data, const std::shared_ptr<IBlobsWritingAction>& writeOperator, const std::optional<TUnifiedBlobId>& customBlobId /*= {}*/) {
    return TBlobWriteInfo(data, writeOperator, customBlobId);
}

TBlobWriteInfo TBlobWriteInfo::BuildIndexGroupWriteTask(const TString& data, const std::shared_ptr<IBlobsWritingAction>& writeOperator) {
    Y_ABORT_UNLESS(writeOperator);
    return TBlobWriteInfo(data, writeOperator, writeOperator->AddIndexGroupDataForWrite(data));
}

}   // namespace NKikimr::NOlap
