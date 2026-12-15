package mongodb

// This file implements changes.Store on the since_changes collection of
// the application database: the writer lease, the generations, the
// position counter and the other bookkeeping documents
// (docs/design/mongodb.md, sections 2 and 3).
//
// The fence is a document, not a lock. Every write transaction is a
// multi-document transaction (snapshot read concern, majority write
// concern, primary) whose first statement updates the lease document on
// owner and generation, with the expiry compared against the server's
// $$NOW. From then until the transaction ends it holds a write intent on
// that document: another transaction that writes it fails at once with
// WriteConflict, and a write outside a transaction waits. The position
// counter is moved by $inc in the same transaction, so a writer that lost
// the lease cannot commit positions: either its fence matches nothing, or
// it passed the fence before a takeover and its commit conflicts. The
// store never retries a statement; a TransientTransactionError fails the
// whole transaction and the caller replays it, which reads the counter as
// committed. Only commitTransaction is retried, which never runs the body
// again.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	mrand "math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector"
)

// appFeed starts the appName of the client the feed's write transactions
// run on; feedAppName completes it with the database.
const appFeed = "since-feed"

// feedAppName is the appName of the feed's client for the application
// database db: since-feed followed by the database name. A standby ends a
// dead writer's session only when it comes from a client of exactly this
// name (design 3.5), so it never touches the writer of another Since
// deployment syncing another database on the same cluster. One database
// has one since_changes and one lease, so the name is the deployment.
func feedAppName(db string) string { return appFeed + " " + db }

var _ changes.Store = (*Store)(nil)

// Store is the MongoDB changes.Store.
type Store struct {
	// read is the database pulls and plain reads use; write the one the
	// lease operations and write transactions use (a client named
	// appFeed). They may be the same.
	read, write *mongo.Database
	// ttl is how far Begin, Extend and Commit extend the lease. Acquire
	// and Renew take their own ttl from the caller.
	ttl time.Duration
	// Log receives what an operator should know about takeovers; nil is
	// slog.Default().
	Log *slog.Logger
	// killIdle lets Acquire end the session of a writer that died inside
	// a transaction (design 3.5). On by default; it needs the optional
	// inprog and killAnySession privileges, and without them the standby
	// waits for transactionLifetimeLimitSeconds.
	killIdle bool
	// AcquireWait is how long a pull's read waits for a connection of the
	// read client's pool before it answers connector.ErrBusy (design 6.1);
	// zero is readAcquireWait. The wait is kept only on a client made with
	// ReadClientOptions; elsewhere a read waits as long as its context.
	AcquireWait time.Duration
	// gate is set when the read client was made with ReadClientOptions,
	// which the acquire wait needs.
	gate bool

	mu sync.Mutex
	// high is the highest position this store has seen committed, or the
	// counter at its last Acquire: a counter found below it means the
	// database went back under a running writer (changes.ErrRestored).
	high int64
	// gens is the generation each owner acquired through this store; the
	// fence compares it as well as the owner, so a transaction begun under
	// an older generation can never commit.
	gens map[string]int64
	// idle remembers the open transactions of other writers seen in a
	// write conflict on the lease document, with their active time when
	// first seen at it (design 3.5).
	idle map[string]idleTxn
	// noKillLogged is set once the standby has said it cannot end a dead
	// writer's session.
	noKillLogged bool
	// setName caches the replica set name of the identity.
	setName string
}

// idleTxn is an open transaction seen idle: its active time and since
// when it has not changed.
type idleTxn struct {
	active int64
	since  time.Time
}

// NewStore returns a store on the application database: read for pulls and
// plain reads, write for the lease and the write transactions (a client
// with the appName since-feed; it may be the same database handle).
// leaseTTL is how long a write transaction's fence extends the lease for.
func NewStore(read, write *mongo.Database, leaseTTL time.Duration) *Store {
	return &Store{read: read, write: write, ttl: leaseTTL, killIdle: true, gens: map[string]int64{}, idle: map[string]idleTxn{}}
}

// storeDatabase is the application database with the store's concerns:
// majority reads and writes on the primary.
func storeDatabase(c *mongo.Client, name string) *mongo.Database {
	return c.Database(name, options.Database().
		SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()).
		SetReadPreference(readpref.Primary()))
}

func (s *Store) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

func (s *Store) rc() *mongo.Collection { return s.read.Collection(changes.Table) }
func (s *Store) wc() *mongo.Collection { return s.write.Collection(changes.Table) }

func (s *Store) highest() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.high
}

func (s *Store) raise(pos int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.high = max(s.high, pos)
}

func (s *Store) generation(owner string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gens[owner]
}

// bk is the filter of one bookkeeping document; it names the whole
// since_changes_pk key.
func bk(doc string) bson.D {
	return bson.D{{Key: "source_table", Value: changes.Bookkeeping}, {Key: "doc_id", Value: doc}, {Key: "scope", Value: ""}}
}

// generationDocs is the filter of the generation documents, on the
// since_changes_pk index (an anchored regex is a range on doc_id).
func generationDocs() bson.D {
	return bson.D{{Key: "source_table", Value: changes.Bookkeeping},
		{Key: "doc_id", Value: bson.Regex{Pattern: "^" + changes.GenerationPrefix + "[0-9]{20}$"}}, {Key: "scope", Value: ""}}
}

// now is $$NOW plus d, as an aggregation expression.
func now(d time.Duration) any {
	if d == 0 {
		return "$$NOW"
	}
	return bson.D{{Key: "$add", Value: bson.A{"$$NOW", d.Milliseconds()}}}
}

// fence is the filter of owner's live lease, of generation gen when the
// store acquired one (0: any).
func fence(owner string, gen int64) bson.D {
	f := append(bk(changes.DocLease), bson.E{Key: "data.owner", Value: owner})
	if gen > 0 {
		f = append(f, bson.E{Key: "data.generation", Value: gen})
	}
	return append(f, bson.E{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$data.expires", "$$NOW"}}}})
}

// extend sets the lease's expiry to $$NOW plus ttl and counts the write in
// the document's top-level tick field. The count is what makes every fence
// a real write: $$NOW has millisecond precision, so without it a fence in
// the same millisecond as the one before would set the expiry to the value
// it already has, and an update that changes nothing takes no write intent.
// That transaction would then not hold the lease document, and a second one
// could pass its own fence beside it. tick is outside data, so the lease
// keeps its documented shape.
func extend(ttl time.Duration) mongo.Pipeline {
	return mongo.Pipeline{{{Key: "$set", Value: bson.D{
		{Key: "data.expires", Value: now(ttl)},
		{Key: "tick", Value: bson.D{{Key: "$add", Value: bson.A{bson.D{{Key: "$ifNull", Value: bson.A{"$tick", int64(0)}}}, int64(1)}}}},
	}}}}
}

// txnOptions are every write transaction's: a snapshot, majority commit,
// the primary.
func txnOptions() *options.TransactionOptionsBuilder {
	return options.Transaction().SetReadConcern(readconcern.Snapshot()).
		SetWriteConcern(writeconcern.Majority()).SetReadPreference(readpref.Primary())
}

// startTxn starts a session and a transaction on the write client.
func (s *Store) startTxn() (*mongo.Session, error) {
	sess, err := s.write.Client().StartSession()
	if err != nil {
		return nil, err
	}
	if err := sess.StartTransaction(txnOptions()); err != nil {
		sess.EndSession(context.Background())
		return nil, err
	}
	return sess, nil
}

// endTxn aborts the transaction if it is still open and ends the session.
func endTxn(sess *mongo.Session) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess.AbortTransaction(ctx)
	sess.EndSession(ctx)
}

// commitTxn commits, retrying commitTransaction (idempotent) while the
// outcome is unknown, three times in all (design 3.2). The body never
// runs again.
func commitTxn(ctx context.Context, sess *mongo.Session) error {
	for i := 0; ; i++ {
		err := sess.CommitTransaction(ctx)
		if err == nil || !hasLabel(err, "UnknownTransactionCommitResult") || i == 2 || ctx.Err() != nil {
			return err
		}
	}
}

func newGenerationID() (string, error) {
	var b [changes.GenerationIDLength / 2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("changes: generation id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

func codeOf(err error) int {
	se, ok := serverErrorOf(err)
	if !ok {
		return 0
	}
	return se.code
}

// isConflict reports a write conflict: another transaction holds the
// document.
func isConflict(err error) bool { return codeOf(err) == codeWriteConflict }

// storeErr keeps context errors as they are and hides the key values a
// duplicate key message quotes.
func storeErr(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if codeOf(err) == codeDuplicateKey {
		return fmt.Errorf("changes: since_changes: %w", classify(err))
	}
	return fmt.Errorf("changes: since_changes: %w", err)
}

// counter reads the {"n": int} of a bookkeeping document on ctx (which may
// carry a session).
func counter(ctx context.Context, coll *mongo.Collection, doc string) (int64, error) {
	var d struct {
		Data bson.Raw `bson:"data"`
	}
	err := coll.FindOne(ctx, bk(doc), options.FindOne().SetProjection(bson.D{{Key: "data.n", Value: 1}})).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, errNotSetUp
	}
	if err != nil {
		return 0, storeErr(err)
	}
	n, ok := asInt64(d.Data.Lookup("n"))
	if !ok {
		return 0, fmt.Errorf("changes: bookkeeping document %s has no n", doc)
	}
	return n, nil
}

// exists reports whether a bookkeeping document is there.
func exists(ctx context.Context, coll *mongo.Collection, doc string) (bool, error) {
	err := coll.FindOne(ctx, bk(doc), options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, storeErr(err)
}

func notSetUpUnless(ok bool, err error) error {
	if err != nil {
		return err
	}
	if !ok {
		return errNotSetUp
	}
	return nil
}

// Acquire implements changes.Store. It is one transaction: the free-or-mine
// update of the lease with the next generation number, the read of the
// counter and the insert of the generation document. A write conflict on
// the lease document means a write transaction holds it, so its owner holds
// the lease: the answer is no, at once, unless that transaction has been
// idle for longer than the lease, whose session is then ended (design 3.5)
// and the acquisition tried once more.
func (s *Store) Acquire(ctx context.Context, owner string, ttl time.Duration) (changes.Lease, bool, error) {
	id, err := newGenerationID()
	if err != nil {
		return changes.Lease{}, false, err
	}
	for attempt := 0; ; attempt++ {
		lease, ok, err := s.acquire(ctx, owner, ttl, id)
		if !isConflict(err) {
			return lease, ok, err
		}
		if attempt > 0 || !s.endIdleWriter(ctx, ttl) {
			return changes.Lease{}, false, nil
		}
	}
}

func (s *Store) acquire(ctx context.Context, owner string, ttl time.Duration, id string) (changes.Lease, bool, error) {
	sess, err := s.startTxn()
	if err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	defer endTxn(sess)
	sctx := mongo.NewSessionContext(ctx, sess)
	coll := s.wc()

	// The next number is above the lease's own and every generation
	// document's, so a lease reset by hand never makes a number repeat.
	// Both are read in this transaction's snapshot; a concurrent
	// acquisition writes the lease document too, so one of the two
	// conflicts.
	var top struct {
		DocID string `bson:"doc_id"`
	}
	var maxGen int64
	err = coll.FindOne(sctx, generationDocs(), options.FindOne().
		SetSort(bson.D{{Key: "doc_id", Value: -1}}).SetProjection(bson.D{{Key: "doc_id", Value: 1}})).Decode(&top)
	switch {
	case errors.Is(err, mongo.ErrNoDocuments):
	case err != nil:
		return changes.Lease{}, false, storeErr(err)
	default:
		maxGen, _ = changes.ParseGenerationDoc(top.DocID)
	}

	free := append(bk(changes.DocLease), bson.E{Key: "$or", Value: bson.A{
		bson.D{{Key: "data.owner", Value: nil}},
		bson.D{{Key: "data.owner", Value: owner}},
		bson.D{{Key: "data.expires", Value: nil}},
		bson.D{{Key: "$expr", Value: bson.D{{Key: "$lte", Value: bson.A{"$data.expires", "$$NOW"}}}}},
	}})
	next := bson.D{{Key: "$add", Value: bson.A{
		bson.D{{Key: "$max", Value: bson.A{bson.D{{Key: "$ifNull", Value: bson.A{"$data.generation", int64(0)}}}, maxGen}}},
		int64(1)}}}
	set := mongo.Pipeline{{{Key: "$set", Value: bson.D{{Key: "data", Value: bson.D{
		{Key: "owner", Value: bson.D{{Key: "$literal", Value: owner}}},
		{Key: "expires", Value: now(ttl)},
		{Key: "generation", Value: next},
	}}}}}}
	var got struct {
		Data struct {
			Generation int64     `bson:"generation"`
			Expires    time.Time `bson:"expires"`
		} `bson:"data"`
	}
	err = coll.FindOneAndUpdate(sctx, free, set, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&got)
	if errors.Is(err, mongo.ErrNoDocuments) {
		ok, err := exists(sctx, coll, changes.DocLease)
		return changes.Lease{}, false, notSetUpUnless(ok, err)
	}
	if err != nil {
		if isConflict(err) {
			return changes.Lease{}, false, err
		}
		return changes.Lease{}, false, storeErr(err)
	}

	// This transaction holds the lease document, and every position mover
	// writes it first: the counter cannot move until it commits, so the
	// new generation starts right after the last position handed out.
	pos, err := counter(sctx, coll, changes.DocPosition)
	if err != nil {
		return changes.Lease{}, false, err
	}
	// A restore of a dump taken while Since was writing (mongodump without
	// --oplog reads document by document) can hold entries and an
	// applied_through above the counter. The counter moves up past them
	// here, so no position is handed out twice.
	if top, err := positionsInUse(sctx, coll, pos); err != nil {
		return changes.Lease{}, false, err
	} else if top > pos {
		if _, err := coll.UpdateOne(sctx, bk(changes.DocPosition), bson.D{{Key: "$set", Value: bson.D{{Key: "data.n", Value: top}}}}); err != nil {
			return changes.Lease{}, false, storeErr(err)
		}
		s.log().Warn("since_changes holds positions above its counter, as a restore of a dump taken while Since was writing leaves it; the counter moves past them",
			"counter", pos, "to", top, "database", s.write.Name())
		pos = top
	}
	gen := got.Data.Generation
	res, err := coll.UpdateOne(sctx, bk(changes.GenerationDoc(gen)), mongo.Pipeline{{{Key: "$set", Value: bson.D{{Key: "data", Value: bson.D{
		{Key: "start", Value: pos + 1},
		{Key: "end", Value: pos},
		{Key: "owner", Value: bson.D{{Key: "$literal", Value: owner}}},
		{Key: "at", Value: "$$NOW"},
		{Key: "id", Value: id},
	}}}}}}, options.UpdateOne().SetUpsert(true))
	if err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	if res.UpsertedCount != 1 {
		return changes.Lease{}, false, fmt.Errorf("changes: generation document %s exists already", changes.GenerationDoc(gen))
	}
	if err := commitTxn(ctx, sess); err != nil {
		if isConflict(err) {
			return changes.Lease{}, false, err
		}
		return changes.Lease{}, false, storeErr(err)
	}
	s.mu.Lock()
	s.high = pos
	s.gens[owner] = gen
	s.mu.Unlock()
	return changes.Lease{Owner: owner, Generation: gen, GenerationID: id, Expires: got.Data.Expires.UTC()}, true, nil
}

// endIdleWriter is the optional takeover of design 3.5: when the lease, as
// committed, has expired while a transaction still holds the lease
// document, it looks for open transactions of this database's feed
// clients (feedAppName) and ends
// the session of one whose active time has not moved for a whole lease
// (ttl) since this store first saw it. A writer that is alive makes a
// statement at least every half lease (Extend), so its active time moves;
// one idle for a whole lease has let its lease lapse anyway, and ending its
// session only aborts what it could no longer commit. It reports whether a
// session was ended. Without the inprog and killAnySession privileges it
// says so once and does nothing: the server aborts the transaction after
// transactionLifetimeLimitSeconds.
func (s *Store) endIdleWriter(ctx context.Context, ttl time.Duration) bool {
	if !s.killIdle {
		return false
	}
	expired := append(bk(changes.DocLease), bson.E{Key: "$expr", Value: bson.D{{Key: "$lte", Value: bson.A{"$data.expires", "$$NOW"}}}})
	if err := s.wc().FindOne(ctx, expired, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err(); err != nil {
		return false
	}
	admin := s.write.Client().Database("admin")
	cur, err := admin.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$currentOp", Value: bson.D{{Key: "allUsers", Value: true}, {Key: "idleSessions", Value: true}}}},
		{{Key: "$match", Value: bson.D{{Key: "type", Value: "idleSession"}, {Key: "appName", Value: feedAppName(s.write.Name())}, {Key: "transaction", Value: bson.D{{Key: "$exists", Value: true}}}}}},
		{{Key: "$project", Value: bson.D{{Key: "lsid", Value: 1}, {Key: "transaction.parameters.txnNumber", Value: 1}, {Key: "transaction.timeActiveMicros", Value: 1}}}},
	})
	if err != nil {
		s.cannotKill(err)
		return false
	}
	var ops []struct {
		LSID        bson.Raw `bson:"lsid"`
		Transaction struct {
			Parameters struct {
				TxnNumber int64 `bson:"txnNumber"`
			} `bson:"parameters"`
			TimeActiveMicros int64 `bson:"timeActiveMicros"`
		} `bson:"transaction"`
	}
	if err := cur.All(ctx, &ops); err != nil {
		s.cannotKill(err)
		return false
	}
	t := time.Now()
	seen := map[string]bool{}
	var kill []bson.Raw
	s.mu.Lock()
	for _, op := range ops {
		key := fmt.Sprintf("%x/%d", []byte(op.LSID), op.Transaction.Parameters.TxnNumber)
		seen[key] = true
		prev, ok := s.idle[key]
		if !ok || prev.active != op.Transaction.TimeActiveMicros {
			s.idle[key] = idleTxn{active: op.Transaction.TimeActiveMicros, since: t}
			continue
		}
		if t.Sub(prev.since) >= ttl {
			kill = append(kill, op.LSID)
			delete(s.idle, key)
		}
	}
	for key := range s.idle {
		if !seen[key] {
			delete(s.idle, key)
		}
	}
	s.mu.Unlock()
	if len(kill) == 0 {
		return false
	}
	ids := make(bson.A, len(kill))
	for i, k := range kill {
		ids[i] = k
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "killSessions", Value: ids}}).Err(); err != nil {
		s.cannotKill(err)
		return false
	}
	s.log().Warn("ended the session of a writer idle inside a transaction for longer than the lease, so the lease can be taken over",
		"sessions", len(kill), "lease", ttl.String())
	return true
}

// cannotKill logs, once, why a dead writer's session is left to the
// server.
func (s *Store) cannotKill(err error) {
	s.mu.Lock()
	logged := s.noKillLogged
	s.noKillLogged = true
	s.mu.Unlock()
	if logged {
		return
	}
	msg := "a write transaction of an earlier writer still holds the lease document; this instance cannot end it"
	if codeOf(err) == codeUnauthorized {
		msg += " (the role lacks the optional inprog and killAnySession privileges)"
	}
	s.log().Info(msg+", so it waits until the server aborts it after transactionLifetimeLimitSeconds", "err", err)
}

// Renew implements changes.Store: one transaction extends the lease and
// records the counter as the generation's end when it moved. A write
// conflict means owner's own write transaction is open (or a standby is
// trying to acquire): it is retried with a short backoff until ctx ends,
// or for half a lease when ctx has no deadline.
func (s *Store) Renew(ctx context.Context, owner string, ttl time.Duration) (bool, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(ttl / 2)
	}
	wait := 20 * time.Millisecond
	for {
		ok, err := s.renew(ctx, owner, ttl)
		if !isConflict(err) || time.Now().Add(wait).After(deadline) {
			if isConflict(err) {
				err = storeErr(err)
			}
			return ok, err
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(wait):
		}
		wait = min(2*wait, 200*time.Millisecond)
	}
}

func (s *Store) renew(ctx context.Context, owner string, ttl time.Duration) (bool, error) {
	sess, err := s.startTxn()
	if err != nil {
		return false, storeErr(err)
	}
	defer endTxn(sess)
	sctx := mongo.NewSessionContext(ctx, sess)
	coll := s.wc()
	var got struct {
		Data struct {
			Generation int64 `bson:"generation"`
		} `bson:"data"`
	}
	err = coll.FindOneAndUpdate(sctx, fence(owner, s.generation(owner)), extend(ttl),
		options.FindOneAndUpdate().SetReturnDocument(options.After).SetProjection(bson.D{{Key: "data.generation", Value: 1}})).Decode(&got)
	if errors.Is(err, mongo.ErrNoDocuments) {
		ok, err := exists(sctx, coll, changes.DocLease)
		return false, notSetUpUnless(ok, err)
	}
	if err != nil {
		if isConflict(err) {
			return false, err
		}
		return false, storeErr(err)
	}
	pos, err := counter(sctx, coll, changes.DocPosition)
	if err != nil {
		return false, err
	}
	gen := append(bk(changes.GenerationDoc(got.Data.Generation)), bson.E{Key: "data.end", Value: bson.D{{Key: "$ne", Value: pos}}})
	if _, err := coll.UpdateOne(sctx, gen, bson.D{{Key: "$set", Value: bson.D{{Key: "data.end", Value: pos}}}}); err != nil {
		if isConflict(err) {
			return false, err
		}
		return false, storeErr(err)
	}
	if err := commitTxn(ctx, sess); err != nil {
		if isConflict(err) {
			return false, err
		}
		return false, storeErr(err)
	}
	return true, nil
}

// Release implements changes.Store: the expiry becomes $$NOW when owner
// holds the lease. The document keeps the last owner and generation.
func (s *Store) Release(ctx context.Context, owner string) error {
	res, err := s.wc().UpdateOne(ctx, fence(owner, s.generation(owner)), extend(0))
	if err != nil {
		return storeErr(err)
	}
	if res.MatchedCount == 1 {
		return nil
	}
	ok, err := exists(ctx, s.wc(), changes.DocLease)
	return notSetUpUnless(ok, err)
}

// Begin implements changes.Store. The fence is the transaction's first
// statement: from it on this transaction holds the lease document, so no
// one can acquire the lease and no other writer can pass its own fence
// until it ends.
//
// The fence is a write to the lease document, so two transactions of one
// process (the feed's and a purge step) cannot hold it at once: the second
// gets WriteConflict at once. That is the documented transient failure of
// a transaction that has done nothing yet, and it is retried here with a
// short backoff (up to beginConflictWait), so neither side fails because
// the other was committing.
func (s *Store) Begin(ctx context.Context, owner string) (changes.WriteTx, error) {
	deadline := time.Now().Add(beginConflictWait)
	wait := 5 * time.Millisecond
	for {
		tx, err := s.begin(ctx, owner)
		if !isConflict(err) || ctx.Err() != nil || time.Now().Add(wait).After(deadline) {
			return tx, err
		}
		s.log().Debug("the write fence conflicted with another transaction; trying again", "in", wait.String())
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(wait/2 + time.Duration(mrand.Int64N(int64(wait)))/2):
		}
		wait = min(2*wait, 100*time.Millisecond)
	}
}

// beginConflictWait is how long Begin keeps retrying a WriteConflict on the
// fence.
const beginConflictWait = 5 * time.Second

func (s *Store) begin(ctx context.Context, owner string) (changes.WriteTx, error) {
	gen := s.generation(owner)
	sess, err := s.startTxn()
	if err != nil {
		return nil, storeErr(err)
	}
	w := &writeTx{s: s, sess: sess, owner: owner, gen: gen}
	sctx := w.ctx(ctx)
	coll := s.wc()
	res, err := coll.UpdateOne(sctx, fence(owner, gen), extend(s.ttl))
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	if res.MatchedCount != 1 {
		ok, err := exists(sctx, coll, changes.DocLease)
		if err := notSetUpUnless(ok, err); err != nil {
			return nil, w.abort(err)
		}
		return nil, w.abort(changes.ErrLeaseLost)
	}
	// The counter regression guard, read under the fence.
	pos, err := counter(sctx, coll, changes.DocPosition)
	if err != nil {
		return nil, w.abort(err)
	}
	if pos < s.highest() {
		return nil, w.abort(changes.ErrRestored)
	}
	return w, nil
}

// BeginRead implements changes.Store: a snapshot session (design 6.1).
// Every read in it, entries and documents alike, is at the cluster time
// its first read chooses. It holds no transaction and no lock.
//
// Its first read is made here, so the snapshot's cluster time is taken at
// BeginRead, as Postgres takes its snapshot at the transaction's start,
// and a pull that finds every connection of the pool held waits at most
// AcquireWait for one and is turned away with connector.ErrBusy.
func (s *Store) BeginRead(ctx context.Context) (changes.ReadTx, error) {
	sess, err := s.read.Client().StartSession(options.Session().SetSnapshot(true))
	if err != nil {
		return nil, storeErr(err)
	}
	r := &readTx{s: s, sess: sess}
	err = r.read(ctx, func(ctx context.Context) error {
		err := s.rc().FindOne(ctx, bk(changes.DocAppliedThrough), options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil
		}
		return err
	})
	if err != nil {
		r.Rollback(ctx)
		if errors.Is(err, connector.ErrBusy) || errors.Is(err, changes.ErrSnapshotTooOld) {
			return nil, err
		}
		return nil, storeErr(err)
	}
	return r, nil
}

// snapshotSession returns the snapshot session of the read transaction ctx
// carries when it belongs to a store on client, so a pull reads its
// documents at the cluster time of its entries; nil otherwise.
func snapshotSession(ctx context.Context, client *mongo.Client) *mongo.Session {
	rt, ok := changes.ReadTxFrom(ctx).(*readTx)
	if !ok || rt.done || rt.s.read.Client() != client {
		return nil
	}
	return rt.sess
}

// snapshot runs a read in the snapshot of the read transaction ctx
// carries, when there is one on this store's client, as a read of that
// pull (snapshotRead); otherwise as a plain read.
func (s *Store) snapshot(ctx context.Context, read func(ctx context.Context) error) error {
	sess := snapshotSession(ctx, s.read.Client())
	if sess == nil {
		return read(ctx)
	}
	return snapshotRead(ctx, sess, s.gate, s.AcquireWait, read)
}

// errTxDone is returned by a transaction used after it ended.
var errTxDone = errors.New("changes: the transaction has ended")

// readTx is the MongoDB changes.ReadTx.
type readTx struct {
	s    *Store
	sess *mongo.Session
	done bool
}

// read runs one read in the snapshot (snapshotRead).
func (r *readTx) read(ctx context.Context, read func(ctx context.Context) error) error {
	return snapshotRead(ctx, r.sess, r.s.gate, r.s.AcquireWait, read)
}

// Rollback implements changes.ReadTx.
func (r *readTx) Rollback(ctx context.Context) error {
	if r.done {
		return nil
	}
	r.done = true
	r.sess.EndSession(context.WithoutCancel(ctx))
	return nil
}

func (r *readTx) Get(ctx context.Context, docID string) (json.RawMessage, bool, error) {
	if r.done {
		return nil, false, errTxDone
	}
	var data json.RawMessage
	var ok bool
	err := r.read(ctx, func(ctx context.Context) (err error) {
		data, ok, err = getDoc(ctx, r.s.rc(), docID)
		return err
	})
	return data, ok, err
}

func (r *readTx) Lookup(ctx context.Context, table string, docIDs []string) (map[string]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	var out map[string]changes.Entry
	err := r.read(ctx, func(ctx context.Context) (err error) {
		out, err = lookupEntries(ctx, r.s.rc(), table, docIDs)
		return err
	})
	return out, err
}

func (r *readTx) EntryAny(ctx context.Context, table, docID string) (changes.Entry, bool, error) {
	if r.done {
		return changes.Entry{}, false, errTxDone
	}
	var e changes.Entry
	var ok bool
	err := r.read(ctx, func(ctx context.Context) (err error) {
		e, ok, err = entryAny(ctx, r.s.rc(), table, docID)
		return err
	})
	return e, ok, err
}

func (r *readTx) Children(ctx context.Context, childTable string, parentKeys []string) ([]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	var out []changes.Entry
	err := r.read(ctx, func(ctx context.Context) (err error) {
		out, err = childEntries(ctx, r.s.rc(), childTable, parentKeys)
		return err
	})
	return out, err
}

// EntriesAfter implements changes.RangeReader in the read's snapshot.
func (r *readTx) EntriesAfter(ctx context.Context, after, upTo int64, limit int) ([]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	if limit < 1 || upTo <= after {
		return nil, nil
	}
	var out []changes.Entry
	err := r.read(ctx, func(ctx context.Context) (err error) {
		out, err = findEntries(ctx, r.s.rc(), entriesAfterFilter(after, upTo), options.Find().SetSort(entriesAfterSort).SetLimit(int64(limit)))
		return err
	})
	return out, err
}

func (r *readTx) LiveKeys(ctx context.Context, table string, after *string, limit int) ([]string, error) {
	if r.done {
		return nil, errTxDone
	}
	var out []string
	err := r.read(ctx, func(ctx context.Context) (err error) {
		out, err = liveKeys(ctx, r.s.rc(), table, after, limit)
		return err
	})
	return out, err
}

func (r *readTx) LiveTables(ctx context.Context, except []string) ([]changes.LiveTable, error) {
	if r.done {
		return nil, errTxDone
	}
	var out []changes.LiveTable
	err := r.read(ctx, func(ctx context.Context) (err error) {
		out, err = liveTables(ctx, r.s.rc(), except)
		return err
	})
	return out, err
}

// writeTx is the MongoDB changes.WriteTx.
type writeTx struct {
	s     *Store
	sess  *mongo.Session
	owner string
	// gen is the generation the fence compares (0: the store never
	// acquired for owner, and the fence compares the owner only).
	gen  int64
	done bool
	// last is the last position this transaction reserved; Commit raises
	// the store's guard to it.
	last int64
}

func (w *writeTx) ctx(ctx context.Context) context.Context {
	return mongo.NewSessionContext(ctx, w.sess)
}

// abort ends the transaction after a check refused it.
func (w *writeTx) abort(err error) error {
	w.done = true
	endTxn(w.sess)
	return err
}

// fail ends the transaction after a statement failed (MongoDB aborts a
// transaction on any error anyway) and says what the failure means. Once a
// writer is cut off or its session ended, the reason is usually that the
// lease was lost, which is asked of the database outside the transaction:
// the caller then learns ErrLeaseLost. A counter found below the guard,
// as a restore under a running writer leaves it (its $inc conflicts), is
// ErrRestored.
func (w *writeTx) fail(ctx context.Context, err error) error {
	w.abort(nil)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	coll := w.s.wc()
	if lerr := coll.FindOne(cctx, fence(w.owner, w.gen)).Err(); errors.Is(lerr, mongo.ErrNoDocuments) {
		return fmt.Errorf("%w (the transaction did not commit: %v)", changes.ErrLeaseLost, storeErr(err))
	}
	// The guard is read before the counter. Another transaction of this
	// process (the feed's, beside a purge step that conflicted with it) may
	// commit and raise the guard at any moment; a guard read after the
	// counter could then be higher than a counter that never went back, and
	// a plain conflict would be taken for a restore.
	high := w.s.highest()
	pos, cerr := counter(cctx, coll, changes.DocPosition)
	if cerr == nil && pos < high {
		return fmt.Errorf("%w (the transaction did not commit: %v)", changes.ErrRestored, storeErr(err))
	}
	if errors.Is(cerr, changes.ErrNotSetUp) {
		return fmt.Errorf("%w (the transaction did not commit: %v)", errNotSetUp, storeErr(err))
	}
	return fmt.Errorf("changes: the write transaction did not commit: %w", storeErr(err))
}

// NextPositions implements changes.WriteTx: $inc on the counter inside the
// fenced transaction (design 2.4).
func (w *writeTx) NextPositions(ctx context.Context, n int) (first, last int64, err error) {
	if w.done {
		return 0, 0, errTxDone
	}
	if n < 1 {
		return 0, 0, fmt.Errorf("changes: cannot reserve %d positions", n)
	}
	var d struct {
		Data bson.Raw `bson:"data"`
	}
	err = w.s.wc().FindOneAndUpdate(w.ctx(ctx), bk(changes.DocPosition), bson.D{{Key: "$inc", Value: bson.D{{Key: "data.n", Value: int64(n)}}}},
		options.FindOneAndUpdate().SetReturnDocument(options.After).SetProjection(bson.D{{Key: "data.n", Value: 1}})).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, 0, w.abort(errNotSetUp)
	}
	if err != nil {
		return 0, 0, w.fail(ctx, err)
	}
	last, ok := asInt64(d.Data.Lookup("n"))
	if !ok {
		return 0, 0, w.abort(errors.New("changes: the position document has no n"))
	}
	first = last - int64(n) + 1
	if first-1 < w.s.highest() {
		return 0, 0, w.abort(changes.ErrRestored)
	}
	w.last = last
	return first, last, nil
}

// Extend implements changes.WriteTx: the fence again, inside the
// transaction.
func (w *writeTx) Extend(ctx context.Context) error {
	if w.done {
		return errTxDone
	}
	res, err := w.s.wc().UpdateOne(w.ctx(ctx), fence(w.owner, w.gen), extend(w.s.ttl))
	if err != nil {
		return w.fail(ctx, err)
	}
	if res.MatchedCount != 1 {
		return w.abort(changes.ErrLeaseLost)
	}
	return nil
}

// CheckPlan implements changes.WriteTx. Both documents are read in the
// transaction's snapshot; only a lease holder moves either, and this
// transaction holds the lease document.
func (w *writeTx) CheckPlan(ctx context.Context, position, appliedThrough int64) error {
	if w.done {
		return errTxDone
	}
	sctx := w.ctx(ctx)
	pos, err := counter(sctx, w.s.wc(), changes.DocPosition)
	if err != nil {
		return w.readFail(ctx, err)
	}
	applied, err := counter(sctx, w.s.wc(), changes.DocAppliedThrough)
	if err != nil {
		return w.readFail(ctx, err)
	}
	if pos != position || applied != appliedThrough {
		return w.abort(fmt.Errorf("%w: the plan read position %d and applied_through %d, since_changes now holds %d and %d",
			changes.ErrStalePlan, position, appliedThrough, pos, applied))
	}
	return nil
}

// readFail ends the transaction after a read of a bookkeeping document
// failed: a missing document is ErrNotSetUp.
func (w *writeTx) readFail(ctx context.Context, err error) error {
	if errors.Is(err, changes.ErrNotSetUp) {
		return w.abort(err)
	}
	return w.fail(ctx, err)
}

// SetAppliedThrough implements changes.WriteTx. The counter it compares
// with includes this transaction's own reservations.
func (w *writeTx) SetAppliedThrough(ctx context.Context, pos int64) error {
	if w.done {
		return errTxDone
	}
	sctx := w.ctx(ctx)
	cur, err := counter(sctx, w.s.wc(), changes.DocAppliedThrough)
	if err != nil {
		return w.readFail(ctx, err)
	}
	top, err := counter(sctx, w.s.wc(), changes.DocPosition)
	if err != nil {
		return w.readFail(ctx, err)
	}
	if pos < cur {
		return fmt.Errorf("changes: applied_through cannot move back from %d to %d", cur, pos)
	}
	if pos > top {
		return fmt.Errorf("changes: applied_through cannot move to %d, past the last position handed out (%d)", pos, top)
	}
	if _, err := w.s.wc().UpdateOne(sctx, bk(changes.DocAppliedThrough), bson.D{{Key: "$set", Value: bson.D{{Key: "data.n", Value: pos}}}}); err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// SetFeedPosition implements changes.WriteTx. The position is a change
// stream resume token (its _data); it is recorded with the cluster time it
// encodes, as {"token", "at": {"t", "i"}}.
func (w *writeTx) SetFeedPosition(ctx context.Context, position string) error {
	data, err := feedPositionData(position)
	if err != nil {
		return err
	}
	return w.upsert(ctx, changes.DocFeedPosition, data)
}

// managed reports whether the store keeps a bookkeeping document itself:
// Set would bypass the rule that guards it.
func managed(docID string) bool {
	switch docID {
	case changes.DocLease, changes.DocPosition, changes.DocAppliedThrough, changes.DocIdentity:
		return true
	}
	return strings.HasPrefix(docID, "generation:")
}

// Set implements changes.WriteTx.
func (w *writeTx) Set(ctx context.Context, docID string, data json.RawMessage) error {
	if managed(docID) {
		return fmt.Errorf("changes: bookkeeping document %s is kept by the store and cannot be set directly", docID)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return fmt.Errorf("changes: bookkeeping document %s: data must be a JSON object", docID)
	}
	d, err := jsonData(data)
	if err != nil {
		return fmt.Errorf("changes: bookkeeping document %s: %w", docID, err)
	}
	return w.upsert(ctx, docID, d)
}

func (w *writeTx) upsert(ctx context.Context, docID string, data bson.D) error {
	if w.done {
		return errTxDone
	}
	_, err := w.s.wc().UpdateOne(w.ctx(ctx), bk(docID), bson.D{{Key: "$set", Value: bson.D{{Key: "data", Value: data}}}}, options.UpdateOne().SetUpsert(true))
	if err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// Remove implements changes.WriteTx.
func (w *writeTx) Remove(ctx context.Context, docID string) error {
	if managed(docID) || slices.Contains(changes.MongoSeedDocs, docID) {
		return fmt.Errorf("changes: bookkeeping document %s is kept by the store and cannot be removed", docID)
	}
	if w.done {
		return errTxDone
	}
	if _, err := w.s.wc().DeleteOne(w.ctx(ctx), bk(docID)); err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// Commit implements changes.WriteTx: the fence once more, then
// commitTransaction. No one can have taken the lease in between, since no
// one can write the lease document while this transaction holds it.
func (w *writeTx) Commit(ctx context.Context) error {
	if w.done {
		return errTxDone
	}
	res, err := w.s.wc().UpdateOne(w.ctx(ctx), fence(w.owner, w.gen), extend(w.s.ttl))
	if err != nil {
		return w.fail(ctx, err)
	}
	if res.MatchedCount != 1 {
		return w.abort(changes.ErrLeaseLost)
	}
	err = commitTxn(ctx, w.sess)
	w.done = true
	w.sess.EndSession(context.WithoutCancel(ctx))
	if err != nil {
		return fmt.Errorf("changes: the write transaction did not commit: %w", storeErr(err))
	}
	w.s.raise(w.last)
	return nil
}

// Rollback implements changes.WriteTx.
func (w *writeTx) Rollback(context.Context) error {
	if w.done {
		return nil
	}
	w.abort(nil)
	return nil
}

func (w *writeTx) Get(ctx context.Context, docID string) (json.RawMessage, bool, error) {
	if w.done {
		return nil, false, errTxDone
	}
	data, ok, err := getDoc(w.ctx(ctx), w.s.wc(), docID)
	if err != nil {
		return nil, false, w.fail(ctx, err)
	}
	return data, ok, nil
}

func (w *writeTx) Lookup(ctx context.Context, table string, docIDs []string) (map[string]changes.Entry, error) {
	if w.done {
		return nil, errTxDone
	}
	out, err := lookupEntries(w.ctx(ctx), w.s.wc(), table, docIDs)
	if err != nil {
		return nil, w.failRead(ctx, err)
	}
	return out, nil
}

func (w *writeTx) EntryAny(ctx context.Context, table, docID string) (changes.Entry, bool, error) {
	if w.done {
		return changes.Entry{}, false, errTxDone
	}
	e, ok, err := entryAny(w.ctx(ctx), w.s.wc(), table, docID)
	if err != nil {
		return changes.Entry{}, false, w.failRead(ctx, err)
	}
	return e, ok, nil
}

func (w *writeTx) Children(ctx context.Context, childTable string, parentKeys []string) ([]changes.Entry, error) {
	if w.done {
		return nil, errTxDone
	}
	out, err := childEntries(w.ctx(ctx), w.s.wc(), childTable, parentKeys)
	if err != nil {
		return nil, w.failRead(ctx, err)
	}
	return out, nil
}

func (w *writeTx) LiveKeys(ctx context.Context, table string, after *string, limit int) ([]string, error) {
	if w.done {
		return nil, errTxDone
	}
	out, err := liveKeys(w.ctx(ctx), w.s.wc(), table, after, limit)
	if err != nil {
		return nil, w.failRead(ctx, err)
	}
	return out, nil
}

func (w *writeTx) LiveTables(ctx context.Context, except []string) ([]changes.LiveTable, error) {
	if w.done {
		return nil, errTxDone
	}
	out, err := liveTables(w.ctx(ctx), w.s.wc(), except)
	if err != nil {
		return nil, w.failRead(ctx, err)
	}
	return out, nil
}

// failRead is fail for a read, except that a refused argument (an
// argumentError) leaves the transaction alone.
func (w *writeTx) failRead(ctx context.Context, err error) error {
	var ae argumentError
	if errors.As(err, &ae) {
		return err
	}
	return w.fail(ctx, err)
}

// AppliedThrough implements changes.Store.
func (s *Store) AppliedThrough(ctx context.Context) (int64, error) {
	return counter(ctx, s.rc(), changes.DocAppliedThrough)
}

// Position implements changes.Store.
func (s *Store) Position(ctx context.Context) (int64, error) {
	return counter(ctx, s.rc(), changes.DocPosition)
}

// PurgeHorizon implements changes.Store.
func (s *Store) PurgeHorizon(ctx context.Context) (int64, error) {
	return counter(ctx, s.rc(), changes.DocPurgeHorizon)
}

// generationDoc is a generation document as stored.
type generationDoc struct {
	DocID string `bson:"doc_id"`
	Data  struct {
		Start bson.RawValue `bson:"start"`
		End   bson.RawValue `bson:"end"`
		Owner string        `bson:"owner"`
		At    time.Time     `bson:"at"`
		ID    string        `bson:"id"`
	} `bson:"data"`
}

// readGenerations reads the generation documents, oldest first, and checks
// that setup ran (the lease document is there).
func readGenerations(ctx context.Context, coll *mongo.Collection) ([]changes.Generation, error) {
	ok, err := exists(ctx, coll, changes.DocLease)
	if err := notSetUpUnless(ok, err); err != nil {
		return nil, err
	}
	cur, err := coll.Find(ctx, generationDocs(), options.Find().SetSort(bson.D{{Key: "doc_id", Value: 1}}))
	if err != nil {
		return nil, storeErr(err)
	}
	var docs []generationDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, storeErr(err)
	}
	out := make([]changes.Generation, 0, len(docs))
	for _, d := range docs {
		n, ok := changes.ParseGenerationDoc(d.DocID)
		if !ok {
			continue
		}
		start, _ := asInt64(d.Data.Start)
		end, _ := asInt64(d.Data.End)
		out = append(out, changes.Generation{Number: n, ID: d.Data.ID, Start: start, Owner: d.Data.Owner, At: d.Data.At.UTC(), End: end})
	}
	return out, nil
}

// Generations implements changes.Store, in the snapshot of the read
// transaction ctx carries, if any.
func (s *Store) Generations(ctx context.Context) ([]changes.Generation, error) {
	var out []changes.Generation
	err := s.snapshot(ctx, func(ctx context.Context) (err error) {
		out, err = readGenerations(ctx, s.rc())
		return err
	})
	return out, err
}

// Identity implements changes.Store: the replica set name joined with the
// random id setup wrote in the identity document (design 3.4). A database
// restored into another replica set, or a cursor from another set, has
// another identity.
func (s *Store) Identity(ctx context.Context) (string, error) {
	set, err := s.replicaSet(ctx)
	if err != nil {
		return "", err
	}
	var id string
	err = s.snapshot(ctx, func(ctx context.Context) (err error) {
		id, err = identityID(ctx, s.rc())
		return err
	})
	if err != nil {
		return "", err
	}
	return set + "/" + id, nil
}

func identityID(ctx context.Context, coll *mongo.Collection) (string, error) {
	var d struct {
		Data struct {
			ID string `bson:"id"`
		} `bson:"data"`
	}
	err := coll.FindOne(ctx, bk(changes.DocIdentity)).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return "", errNotSetUp
	}
	if err != nil {
		return "", storeErr(err)
	}
	if d.Data.ID == "" {
		return "", errors.New("changes: the identity document has no id")
	}
	return d.Data.ID, nil
}

// replicaSet is hello.setName, read once.
func (s *Store) replicaSet(ctx context.Context) (string, error) {
	s.mu.Lock()
	set := s.setName
	s.mu.Unlock()
	if set != "" {
		return set, nil
	}
	var hello struct {
		SetName string `bson:"setName"`
	}
	if err := s.read.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return "", storeErr(err)
	}
	if hello.SetName == "" {
		return "", errors.New("changes: the server is not a replica set member")
	}
	s.mu.Lock()
	s.setName = hello.SetName
	s.mu.Unlock()
	return hello.SetName, nil
}

// Vouch implements changes.Store. It reads changes.VouchFacts in one
// snapshot session, so a generation starting between two reads cannot
// make a good cursor look restored, and answers by its rule.
func (s *Store) Vouch(ctx context.Context, identity, genID string, pos int64) (string, error) {
	set, err := s.replicaSet(ctx)
	if err != nil {
		return "", err
	}
	sess, err := s.read.Client().StartSession(options.Session().SetSnapshot(true))
	if err != nil {
		return "", storeErr(err)
	}
	defer sess.EndSession(context.WithoutCancel(ctx))
	sctx := mongo.NewSessionContext(ctx, sess)
	coll := s.rc()
	horizon, err := counter(sctx, coll, changes.DocPurgeHorizon)
	if err != nil {
		return "", err
	}
	top, err := counter(sctx, coll, changes.DocPosition)
	if err != nil {
		return "", err
	}
	id, err := identityID(sctx, coll)
	if err != nil {
		return "", err
	}
	gens, err := readGenerations(sctx, coll)
	if err != nil {
		return "", err
	}
	return vouchFacts(set+"/"+id, horizon, top, gens, genID).Reason(identity, pos), nil
}

// vouchFacts are the facts of changes.VouchFacts for generation id genID,
// from the generation documents gens (in doc_id order). The last document
// with the id is the one, as on the other stores.
func vouchFacts(cluster string, horizon, top int64, gens []changes.Generation, genID string) changes.VouchFacts {
	f := changes.VouchFacts{Identity: cluster, Horizon: horizon, Counter: top}
	at := -1
	for i, g := range gens {
		if g.ID == genID {
			at = i
		}
		if !f.HasOldest || g.Start < f.Oldest {
			f.Oldest, f.HasOldest = g.Start, true
		}
	}
	if at < 0 {
		return f
	}
	f.Known = true
	for _, g := range gens[at+1:] {
		if !f.HasLater || g.Start < f.Later {
			f.Later, f.HasLater = g.Start, true
		}
	}
	return f
}

// KeyColumns implements engine.KeyColumnSource: a MongoDB collection's key
// is always _id, so the deletes of a collection removed from the
// configuration name it even when the collection is gone (design 9.6).
func (s *Store) KeyColumns(context.Context, string) ([]string, bool, error) {
	return []string{"_id"}, true, nil
}

// getDoc reads a bookkeeping document's data as JSON.
func getDoc(ctx context.Context, coll *mongo.Collection, docID string) (json.RawMessage, bool, error) {
	var d struct {
		Data bson.Raw `bson:"data"`
	}
	err := coll.FindOne(ctx, bk(docID), options.FindOne().SetProjection(bson.D{{Key: "data", Value: 1}})).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, storeErr(err)
	}
	return dataJSON(d.Data), true, nil
}

// topEntryFilter is the entries above pos, on since_changes_position_idx
// (sorted down, the first is the highest).
func topEntryFilter(pos int64) bson.D {
	return bson.D{{Key: "position", Value: bson.D{{Key: "$gt", Value: pos}}},
		{Key: "source_table", Value: bson.D{{Key: "$ne", Value: changes.Bookkeeping}}}}
}

var topEntrySort = bson.D{{Key: "position", Value: -1}, {Key: "scope", Value: -1}, {Key: "doc_id", Value: -1}}

// positionsInUse is the highest of pos, applied_through and every entry's
// position, read on ctx.
func positionsInUse(ctx context.Context, coll *mongo.Collection, pos int64) (int64, error) {
	applied, err := counter(ctx, coll, changes.DocAppliedThrough)
	if err != nil {
		return 0, err
	}
	top := max(pos, applied)
	var e struct {
		Position int64 `bson:"position"`
	}
	err = coll.FindOne(ctx, topEntryFilter(top), options.FindOne().SetSort(topEntrySort).
		SetProjection(bson.D{{Key: "_id", Value: 0}, {Key: "position", Value: 1}})).Decode(&e)
	switch {
	case errors.Is(err, mongo.ErrNoDocuments):
	case err != nil:
		return 0, storeErr(err)
	default:
		top = max(top, e.Position)
	}
	return top, nil
}
