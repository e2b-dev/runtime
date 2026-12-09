package servicediscovery

import (
	"context"

	"github.com/samber/lo"
)

// uniqueAddressDiscovery lists inner's instances once per dial address, the
// first entry winning. One process listens on an address, so entries that
// share one under different IDs are the same process.
type uniqueAddressDiscovery struct {
	inner Discoverer
}

// NewUniqueAddresses creates a Discoverer that deduplicates inner's instances
// by Address, keeping the first.
func NewUniqueAddresses(inner Discoverer) Discoverer {
	return &uniqueAddressDiscovery{inner: inner}
}

func (d *uniqueAddressDiscovery) ListInstances(ctx context.Context) ([]Instance, error) {
	instances, err := d.inner.ListInstances(ctx)
	if err != nil {
		return nil, err
	}

	return lo.UniqBy(instances, Instance.Address), nil
}

func (d *uniqueAddressDiscovery) Start(ctx context.Context) {
	d.inner.Start(ctx)
}

func (d *uniqueAddressDiscovery) Stop(ctx context.Context) {
	d.inner.Stop(ctx)
}
