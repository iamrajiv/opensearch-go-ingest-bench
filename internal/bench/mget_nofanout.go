//go:build mget && !mgetfanout

package bench

import (
	"context"
	"fmt"
)

// withMGetFanOut refuses every fan-out: this build has no -tags mgetfanout.
func withMGetFanOut(_ context.Context, name string) (context.Context, error) {
	return nil, fmt.Errorf("-mget-driver: fan-out %q needs -tags mgetfanout and opensearch-go 6f56413 or later", name)
}
