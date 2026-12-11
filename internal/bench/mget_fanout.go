//go:build mget && mgetfanout

// The direct driver's fan-out arrived in opensearch-go#1240, after the mget
// drivers themselves. Build with -tags mget,mgetfanout against a checkout of main
// at 6f56413 or later to pick it per variant.

package bench

import (
	"context"

	"github.com/opensearch-project/opensearch-go/v5/opensearchapi"
)

// withMGetFanOut returns ctx set to read through the direct driver's fan-out
// named name, such as fewest-nodes or least-loaded.
func withMGetFanOut(ctx context.Context, name string) (context.Context, error) {
	fanOut, err := opensearchapi.ParseMGetFanOut(name)
	if err != nil {
		return nil, err
	}
	return opensearchapi.WithMGetFanOut(ctx, fanOut), nil
}
