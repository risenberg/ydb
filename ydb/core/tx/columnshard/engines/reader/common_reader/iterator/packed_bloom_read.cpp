#include "packed_bloom_read.h"

#include <ydb/core/tx/columnshard/data_sharing/protos/data.pb.h>

#include <util/system/yassert.h>

namespace NKikimr::NOlap::NReader::NCommon {

bool TPackedBloomReadState::TryStartRead() {
    TGuard<TMutex> guard(Mutex);
    if (Reading || Data || Failed) {
        return false;
    }
    Reading = true;
    return true;
}

bool TPackedBloomReadState::IsFinished() const {
    TGuard<TMutex> guard(Mutex);
    return Data || Failed;
}

bool TPackedBloomReadState::HasFailed() const {
    TGuard<TMutex> guard(Mutex);
    return Failed;
}

TString TPackedBloomReadState::GetFilter(const ui32 slot) const {
    TGuard<TMutex> guard(Mutex);
    Y_ABORT_UNLESS(Data && slot < Data->size());
    return (*Data)[slot];
}

void TPackedBloomReadState::Subscribe(std::function<void()> waiter) {
    {
        TGuard<TMutex> guard(Mutex);
        if (!Data && !Failed) {
            Waiters.emplace_back(std::move(waiter));
            return;
        }
    }
    waiter();
}

void TPackedBloomReadState::Publish(TString data) {
    NKikimrColumnShardDataSharingProto::TPackedBloomGroup group;
    if (!group.ParseFromString(data) || group.FiltersSize() == 0) {
        Fail();
        return;
    }
    std::vector<TString> filters;
    filters.reserve(group.FiltersSize());
    for (size_t i = 0; i < group.FiltersSize(); ++i) {
        filters.emplace_back(group.GetFilters(i));
    }
    std::vector<std::function<void()>> waiters;
    {
        TGuard<TMutex> guard(Mutex);
        Y_ABORT_UNLESS(Reading && !Data && !Failed);
        Data = std::move(filters);
        waiters = std::move(Waiters);
    }
    for (auto& waiter : waiters) {
        waiter();
    }
}

void TPackedBloomReadState::Fail() {
    std::vector<std::function<void()>> waiters;
    {
        TGuard<TMutex> guard(Mutex);
        if (Data || Failed) {
            return;
        }
        Failed = true;
        waiters = std::move(Waiters);
    }
    for (auto& waiter : waiters) {
        waiter();
    }
}

}   // namespace NKikimr::NOlap::NReader::NCommon
