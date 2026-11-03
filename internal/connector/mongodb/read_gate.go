package mongodb

// A pull's reads wait at most AcquireWait for a connection of the read
// client's pool and then answer connector.ErrBusy (docs/design/mongodb.md
// 6.1), as Postgres's BeginRead does. The driver waits for a pool
// connection as long as the operation's context allows and offers no
// separate bound on the wait, so the bound is kept here: each read runs
// under a context that is cancelled when the wait ends, unless the read's
// first command has started by then. A command monitor on the client,
// installed by ReadClientOptions, tells when it starts: the driver
// publishes the started event after it has checked a connection out, with
// the operation's context, so the read itself is never cut short.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	driverevent "go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector"
)

// readAcquireWait is how long a read waits for a pool connection by
// default.
const readAcquireWait = 5 * time.Second

// ReadClientOptions completes the options of the client pulls read on with
// the command monitor the acquire wait needs. A monitor already set keeps
// receiving every event.
func ReadClientOptions(opts *options.ClientOptions) *options.ClientOptions {
	prev := opts.Monitor
	opts.SetMonitor(&driverevent.CommandMonitor{
		Started: func(ctx context.Context, e *driverevent.CommandStartedEvent) {
			if g, ok := ctx.Value(gateKey{}).(*gate); ok {
				g.start()
			}
			if prev != nil && prev.Started != nil {
				prev.Started(ctx, e)
			}
		},
		Succeeded: func(ctx context.Context, e *driverevent.CommandSucceededEvent) {
			if prev != nil && prev.Succeeded != nil {
				prev.Succeeded(ctx, e)
			}
		},
		Failed: func(ctx context.Context, e *driverevent.CommandFailedEvent) {
			if prev != nil && prev.Failed != nil {
				prev.Failed(ctx, e)
			}
		},
	})
	return opts
}

type gateKey struct{}

// gate is one read's wait for a connection.
type gate struct {
	mu      sync.Mutex
	started bool
	expired bool
	cancel  context.CancelFunc
}

func (g *gate) start() {
	g.mu.Lock()
	g.started = true
	g.mu.Unlock()
}

func (g *gate) expire() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.started {
		g.expired = true
		g.cancel()
	}
}

// gated runs one read, waiting at most wait for a pool connection when on
// is set (the client was made with ReadClientOptions); a read still
// waiting then is connector.ErrBusy. Without on it waits as long as ctx
// allows.
func gated(ctx context.Context, on bool, wait time.Duration, read func(ctx context.Context) error) error {
	if !on {
		return read(ctx)
	}
	if wait <= 0 {
		wait = readAcquireWait
	}
	gctx, cancel := context.WithCancel(ctx)
	defer cancel()
	g := &gate{cancel: cancel}
	t := time.AfterFunc(wait, g.expire)
	err := read(context.WithValue(gctx, gateKey{}, g))
	t.Stop()
	g.mu.Lock()
	expired := g.expired
	g.mu.Unlock()
	if err != nil && expired && ctx.Err() == nil && errors.As(err, &topology.WaitQueueTimeoutError{}) {
		return connector.ErrBusy
	}
	return err
}

// readErr is a read's error as pull sees it: a snapshot the server no
// longer holds is changes.ErrSnapshotTooOld (design 6.1).
func readErr(err error) error {
	if err != nil && snapshotGone(err) {
		return fmt.Errorf("%w: %v", changes.ErrSnapshotTooOld, err)
	}
	return err
}

// snapshotRead runs one read of a pull: in the pull's snapshot session
// when there is one, waiting at most wait for a connection.
func snapshotRead(ctx context.Context, sess *mongo.Session, on bool, wait time.Duration, read func(ctx context.Context) error) error {
	if sess != nil {
		ctx = mongo.NewSessionContext(ctx, sess)
	}
	return readErr(gated(ctx, on, wait, read))
}
