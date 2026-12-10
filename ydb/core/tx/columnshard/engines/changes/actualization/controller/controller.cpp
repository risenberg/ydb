#include "controller.h"

namespace NKikimr::NOlap::NActualizer {

ui32 TController::GetLimitForAddress(const NActualizer::TRWAddress& address, bool packedBloomGroup) const {
    if (address.WriteIs(NTiering::NCommon::DeleteTierName)) {
        return 16;
    } else if (address.ReadIs(IStoragesManager::DefaultStorageId) && address.WriteIs(IStoragesManager::DefaultStorageId)) {
        return 16;
    } else if (packedBloomGroup) {
        // Bound simultaneous S3 writes while allowing several packed groups in flight.
        return 4;
    } else {
        return 1;
    }
}

}   // namespace NKikimr::NOlap::NActualizer
