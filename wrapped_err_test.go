
package measure

import (
	"context"
	"fmt"
	"testing"

	"github.com/ipfs/go-datastore"
)

type wrappedNotFoundDS struct {
	datastore.Datastore
}

func (w wrappedNotFoundDS) Get(ctx context.Context, key datastore.Key) ([]byte, error) {
	return nil, fmt.Errorf("wrapped: %w", datastore.ErrNotFound)
}

func (w wrappedNotFoundDS) GetSize(ctx context.Context, key datastore.Key) (int, error) {
	return -1, fmt.Errorf("wrapped: %w", datastore.ErrNotFound)
}

type countingCounter struct {
	count int
}

func (c *countingCounter) Inc()        { c.count++ }
func (c *countingCounter) Add(float64) {}

func TestWrappedErrNotFoundNotCountedAsError(t *testing.T) {
	m := New("test.wrapped", wrappedNotFoundDS{Datastore: datastore.NewMapDatastore()})
	getErrCounter := &countingCounter{}
	getSizeErrCounter := &countingCounter{}
	m.getErr = getErrCounter
	m.getsizeErr = getSizeErrCounter

	_, _ = m.Get(context.Background(), datastore.NewKey("/missing"))
	_, _ = m.GetSize(context.Background(), datastore.NewKey("/missing"))

	if getErrCounter.count != 0 {
		t.Fatalf("expected getErr count 0 for wrapped ErrNotFound, got %d", getErrCounter.count)
	}
	if getSizeErrCounter.count != 0 {
		t.Fatalf("expected getsizeErr count 0 for wrapped ErrNotFound, got %d", getSizeErrCounter.count)
	}
}
