//go:build mget && mgetfanout

package bench

import (
	"context"
	"testing"
)

func TestMGetVariantsFanOut(t *testing.T) {
	variants, err := mgetVariants("coordinator,direct:fewest-nodes,direct:least-loaded")
	if err != nil || len(variants) != 3 {
		t.Fatalf("got %v, %v", variants, err)
	}
	if got := variants[2].String(); got != "direct:least-loaded" {
		t.Errorf("got %q, want direct:least-loaded", got)
	}
	if _, err := variants[2].context(context.Background()); err != nil {
		t.Error(err)
	}
	if _, err := mgetVariants("direct:most"); err == nil {
		t.Error("direct:most: want an error")
	}
}
