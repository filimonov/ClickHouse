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

    CasOperation resume(const MountIncarnation & origin, Liveness alive = {}, std::function<void(uint64_t)> pause = {}) const;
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
