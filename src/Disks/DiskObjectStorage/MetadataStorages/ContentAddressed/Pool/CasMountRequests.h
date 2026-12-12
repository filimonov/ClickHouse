#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.h>
#include <Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasMountIncarnation.h>

namespace DB::Cas
{

/// A continuation can only resume the admission it brought from this pool open.
class MountRequests final
{
public:
    MountRequests(const MountRequests &) = delete;
    MountRequests & operator=(const MountRequests &) = delete;

    /// Both methods reject a foreign origin with `LOGICAL_ERROR`. A resumed operation checks the saved
    /// generation at request time and rejects observe-only writes with `READONLY` before transport.
    CasOperation resume(const MountIncarnation & origin, Liveness alive = {}, std::function<void(uint64_t)> pause = {}) const;
    /// Check without reserving request time. A stale generation, lost fence or expired lease raises `NETWORK_ERROR` (210).
    void requireCurrent(const MountIncarnation & origin) const;

private:
    friend class Pool;

    MountRequests(std::shared_ptr<const MountDomain> domain_, CasRequests & plane_)
        : domain(std::move(domain_)), plane(plane_)
    {
    }

    void requireDomain(const MountIncarnation & origin) const;

    const std::shared_ptr<const MountDomain> domain;
    CasRequests & plane;
};

}
