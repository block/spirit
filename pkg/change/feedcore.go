package change

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/table"
	"github.com/go-mysql-org/go-mysql/replication"
)

// feedCore is the state and behaviour shared by the two binlog-backed
// change.Source implementations, binlogClient (file+offset positions) and
// gtidClient (GTID positions). Both embed it, so every method here exists
// once instead of once per client.
//
// What lives here is everything that does not depend on how a client names
// its resume position: the connection settings and syncer config, the
// subscription set and how it is built, DDL filtering, the fatal-error
// callback, Stop/Close teardown, flush bookkeeping (FlushResidual, the
// FeedStats flush fields, the rotation and event-time counters), the periodic
// flush goroutine, and rows-event processing with the row dispatch that
// cooperates with the parker.
//
// What stays on each client is everything that does: the buffered/flushed
// position fields and their accessors, the client's own flush (which
// snapshots and advances the position), blockWait, Start/recreateStreamer,
// readStream and the decoding of every event other than a rows event. An
// embedded struct cannot call the embedding type's methods, so the shared
// methods that need the client's flush or BlockWait take them as arguments
// (see flushFunc), and each client keeps a one-line Source method that passes
// its own.
type feedCore struct {
	// mu protects the flush bookkeeping fields below, cfg, the syncer /
	// streamer / cancelFunc fields (see streamer for its unlocked reader),
	// and — on the embedding client — the position fields (binlogClient:
	// bufferedPos / flushedPos and the cached binlogStatusStmt; gtidClient:
	// bufferedGTID / flushedGTID and the pending GTID). It lives here so both
	// the shared methods and the client-specific ones take the same lock.
	// Subscriptions live in subs with its own RWMutex. Named (not embedded)
	// so the lock surface stays package-internal: sync.Mutex is not
	// re-entrant, and exposing public Lock/Unlock on an external API invites
	// accidental self-deadlocks from a caller that doesn't know what's
	// already held.
	mu sync.Mutex

	// host is the source's raw host:port. prepareSyncerConfig splits it into
	// cfg.Host and cfg.Port.
	host     string
	username string
	password string

	// db is the source connection used for position queries (SHOW BINARY LOG
	// STATUS, @@GLOBAL.gtid_executed). dbConfig supplies the TLS settings
	// for the binlog connection; see prepareSyncerConfig.
	db       *sql.DB
	dbConfig *dbconn.DBConfig

	// cfg is the syncer config built by prepareSyncerConfig in Start, and
	// reused by recreateStreamer.
	cfg replication.BinlogSyncerConfig

	// syncer is created by the client's Start and recreateStreamer under mu,
	// and closed by Close once the reader has exited.
	syncer *replication.BinlogSyncer

	// streamer is syncer's event stream, replaced alongside it under mu by
	// the client's Start and recreateStreamer. readStream reads it without
	// mu. That is safe only because recreateStreamer runs on the reader
	// goroutine itself and Start's write happens before it spawns that
	// goroutine; writing streamer from any other goroutine while the reader
	// runs would race.
	streamer *replication.BinlogStreamer

	// recreate replaces syncer and streamer after repeated read errors. The
	// client's constructor sets it to the client's recreateStreamer; it is a
	// field so the read loops call it without knowing which client they are
	// in, and so tests can substitute a reconnect that needs no server. It
	// runs on the reader goroutine, like recreateStreamer.
	recreate func() error

	applier applier.StreamedChangesWriter

	// subs owns the table-keyed subscription set and its own lock. See
	// subscriptionRegistry. The client mutex above does NOT cover map
	// access; reach the subscriptions only through these methods.
	subs *subscriptionRegistry

	// parker backs VerifyRowAtNextChange: it holds the reader between events
	// and owns the single armed watch. See park.go.
	parker RowParker

	// callerCancelFunc is an optional callback that is called when a DDL
	// change is detected on a subscribed table, or when a fatal stream
	// error occurs; the contract.FatalReason distinguishes the two so the caller
	// can decide whether persisted resume state must be invalidated. The
	// caller is expected to handle cancellation and cleanup in this
	// callback. It returns true if the error was acted upon (i.e. the
	// caller actually cancelled), or false if it was ignored (e.g.
	// because the migration is already past cutover).
	callerCancelFunc func(contract.FatalReason) bool
	ddlFilterSchema  string
	ddlFilterTables  map[string]struct{}

	// stopped is set once by Stop and read by the stream reader on every event
	// it would otherwise deliver. Atomic because the two are different
	// goroutines. Distinct from isClosed, which tears the reader down.
	stopped atomic.Bool

	serverID uint32 // server ID for the binlog reader

	// rotations counts binlog rotations followed by the reader. See
	// contract.FeedStats.Rotations. The GTID client tracks position by GTID, so for
	// it this is diagnostic only.
	rotations atomic.Int64

	// lastEventTime is the source's own wall-clock timestamp on the newest
	// binlog event the reader has seen, as unix seconds. Written by
	// recordEventTime from the read loop, read back by eventTime; see
	// contract.FeedStats.BufferedEventAt.
	lastEventTime atomic.Int64

	// lastReceived is this host's clock (unix nanoseconds) when the read loop
	// last got an event from the stream, heartbeats included, and
	// lastHeartbeat when it last got a heartbeat. See
	// contract.FeedStats.LastReceivedAt and LastHeartbeatAt.
	lastReceived  atomic.Int64
	lastHeartbeat atomic.Int64

	// bufferedEventTime is the source timestamp of the newest event covered
	// by the published buffered coordinate (bufferedPos / bufferedGTID).
	// Unlike lastEventTime, which the read loop stamps before it acts on an
	// event, this is written under mu in the same critical section that
	// publishes the coordinate, so a flush that snapshots the coordinate
	// gets the matching time rather than the time of an event not yet
	// buffered. Unix seconds, guarded by mu, never decreases.
	bufferedEventTime int64

	// flushedEventTime is bufferedEventTime as snapshotted, with the buffered
	// coordinate, by the most recent flush that applied every change: the
	// source's commit time of the newest change now applied. It advances
	// with the flushed position, and like it, not at all while a flush defers
	// changes. Unix seconds, written with advanceUnixSeconds; see
	// contract.FeedStats.FlushedEventAt.
	flushedEventTime atomic.Int64

	// flushResidual is the pending-change count observed at the end of the
	// most recent flush, and flushCount how many flushes have completed. Both
	// guarded by mu. See Source.FlushResidual.
	flushResidual int
	flushCount    int

	// lastFlush* describe the most recently completed flush, for contract.FeedStats.
	// Guarded by mu. Recorded for every flush, not just the periodic one, so
	// the status block's "flushed X ago" answers "when did the position last
	// advance?" rather than "when did the ticker last fire?".
	lastFlushAt       time.Time
	lastFlushDuration time.Duration
	lastFlushRows     int
	// lastFlushComplete is that flush's allChangesFlushed result: whether
	// every subscription drained everything it held. Flush reads it, alongside
	// each subscription's LastDrainHitBudget, to tell a backlog it can work
	// through from one it cannot — see backlogWorthDraining.
	lastFlushComplete bool
	// lastCompleteFlushAt is when the most recent flush with
	// lastFlushComplete set finished. See
	// contract.FeedStats.LastCompleteFlushAt.
	lastCompleteFlushAt time.Time

	// periodicFlushLock protects the cancel/done pair below. The cancel
	// signals the periodic-flush goroutine to exit; the done channel is
	// closed by the goroutine on its way out, so StopPeriodicFlush can
	// wait until the goroutine has fully exited before returning. This
	// matters because StartPeriodicFlush is allowed to be called again
	// after Stop — without the done-wait, an old goroutine could still
	// be live when a new one starts, briefly doubling up.
	periodicFlushLock   sync.Mutex
	periodicFlushCancel context.CancelFunc
	periodicFlushDone   chan struct{}

	cancelFunc func()
	isClosed   atomic.Bool
	logger     *slog.Logger
	streamWG   sync.WaitGroup // tracks readStream goroutine for proper cleanup

	// subscriptionSoftLimitBytes is the per-subscription byte cap passed
	// to bufferedMap.softLimitBytes on construction. Zero disables the
	// cap. See DefaultSubscriptionSoftLimitBytes.
	subscriptionSoftLimitBytes int64

	// subscriptionSoftLimitChanges is the per-subscription change-count
	// cap, applied alongside the byte cap. Zero disables it. See
	// DefaultSubscriptionSoftLimitChanges.
	subscriptionSoftLimitChanges int

	// eventCacheCount is ClientConfig.EventCacheCount, passed to the binlog
	// syncer. Zero means go-mysql's default. See buildSyncerConfig.
	eventCacheCount int

	// flushConcurrency is the map-mode flush batch concurrency passed
	// to each subscription on construction. See DefaultFlushConcurrency.
	flushConcurrency int

	// batchSize is the map-mode flush batch size passed to each
	// subscription on construction. It travels with flushConcurrency:
	// the two together set the rows a drain has in flight. See
	// DefaultBatchSize.
	batchSize int

	// heartbeatPeriod is ClientConfig.HeartbeatPeriod; see buildSyncerConfig.
	heartbeatPeriod time.Duration

	// underLoad is ClientConfig.UnderLoad, handed to every subscription so the
	// drain can narrow itself when the target is loaded. Nil disables it.
	underLoad func() bool

	// flushRequests receives the subscription that parked on its soft
	// memory limit. runPeriodicFlush selects on it and flushes that
	// subscription first — the all-subscription pass visits the
	// registry in nondeterministic order, and draining another
	// saturated subscription first would leave the binlog reader parked
	// for that entire drain. Buffered (cap 1); only one subscription
	// can be parked at a time (the single reader goroutine is what
	// parks), so requests never queue behind each other.
	flushRequests chan Subscription
}

// flushFunc is a client's own low-level flush (binlogClient.flush /
// gtidClient.flush): it drains every subscription and, if all of them drained
// fully, advances that client's flushed position. The shared flush loops below
// take it as an argument because an embedded feedCore cannot call the
// embedding client's methods.
type flushFunc func(ctx context.Context, underLock bool, locks []contract.TableLock) error

// configure fills in the shared fields from a client constructor's arguments,
// defaulting a nil config.DBConfig (in place, on the caller's config) and
// resolving the soft-limit defaults: zero selects the package default and a
// negative value is an explicit opt-out (stored as zero, which disables the
// cap). c must be the zero value embedded in a freshly allocated client.
func (c *feedCore) configure(db *sql.DB, host, username, password string, appl applier.StreamedChangesWriter, config *ClientConfig) {
	if config.DBConfig == nil {
		config.DBConfig = dbconn.NewDBConfig() // default DB config
	}
	softLimit := config.SubscriptionSoftLimitBytes
	if softLimit == 0 {
		softLimit = DefaultSubscriptionSoftLimitBytes
	} else if softLimit < 0 {
		softLimit = 0 // explicit opt-out
	}
	softLimitChanges := config.SubscriptionSoftLimitChanges
	if softLimitChanges == 0 {
		softLimitChanges = DefaultSubscriptionSoftLimitChanges
	} else if softLimitChanges < 0 {
		softLimitChanges = 0 // explicit opt-out
	}
	c.db = db
	c.dbConfig = config.DBConfig
	c.host = host
	c.username = username
	c.password = password
	c.logger = config.Logger
	c.subs = newSubscriptionRegistry()
	c.callerCancelFunc = config.CancelFunc
	c.ddlFilterSchema = config.DDLFilterSchema
	c.ddlFilterTables = toSet(config.DDLFilterTables)
	c.serverID = config.ServerID
	c.applier = appl
	c.subscriptionSoftLimitBytes = softLimit
	c.subscriptionSoftLimitChanges = softLimitChanges
	c.eventCacheCount = max(config.EventCacheCount, 0) // <=0: go-mysql's default
	c.flushConcurrency = config.resolveFlushConcurrency()
	c.batchSize = config.resolveBatchSize()
	c.underLoad = config.UnderLoad
	c.heartbeatPeriod = config.HeartbeatPeriod
	c.flushRequests = make(chan Subscription, 1)
}

// AddSubscription adds a new subscription.
// Returns an error if a subscription already exists for the given table.
// Satisfies Source interface.
func (c *feedCore) AddSubscription(currentTableDesc, newTableDesc contract.Table, chunker table.MappedChunker) error {
	currentTable, err := table.AsTableInfo(currentTableDesc)
	if err != nil {
		return fmt.Errorf("could not add subscription: current %w", err)
	}
	if currentTable == nil {
		return errors.New("could not add subscription: currentTable is nil")
	}
	newTable, err := table.AsTableInfo(newTableDesc)
	if err != nil {
		return fmt.Errorf("could not add subscription for table %s.%s: new %w", currentTable.SchemaName, currentTable.TableName, err)
	}
	subKey := encodeSchemaTable(currentTable.SchemaName, currentTable.TableName)
	// Build the buffered subscription via the shared public constructor so the
	// in-tree clients and out-of-tree change.Source implementations
	// (e.g. a VStream source) construct it the same way. The bufferedMap
	// transparently handles a non-memory-comparable PK: once the watermark
	// optimizations are disabled (copy done, checksum about to start) it acts
	// like a FIFO queue, which is required because of collation edge cases
	// (A == a on the server, but not in our map).
	sub, err := NewBufferedSubscription(BufferedSubscriptionConfig{
		CurrentTable:     currentTable,
		NewTable:         newTable,
		Applier:          c.applier,
		Chunker:          chunker,
		Logger:           c.logger,
		SoftLimitBytes:   c.subscriptionSoftLimitBytes,
		SoftLimitChanges: c.subscriptionSoftLimitChanges,
		FlushRequest:     c.flushRequests,
		FlushConcurrency: c.flushConcurrency,
		BatchSize:        c.batchSize,
		UnderLoad:        c.underLoad,
	})
	if err != nil {
		return fmt.Errorf("could not build subscription for table %s.%s: %w", currentTable.SchemaName, currentTable.TableName, err)
	}
	if !c.subs.Add(subKey, sub) {
		return fmt.Errorf("subscription already exists for table %s.%s", currentTable.SchemaName, currentTable.TableName)
	}
	return nil
}

// isHeartbeat reports whether ev is a heartbeat from the source's dump thread.
// A heartbeat carries no change and no source timestamp, and its LogPos is the
// dump thread's own position, which can name a different file than the one
// being read, so the read loops must not treat it as a position.
func isHeartbeat(ev *replication.BinlogEvent) bool {
	_, ok := ev.Event.(*replication.HeartbeatEvent)
	return ok
}

// isDumpPreamble reports whether ev is one of the events the server sends
// to open a dump, before anything from the binlog's body: the artificial
// RotateEvent (LogPos 0) naming the file, and that file's
// FormatDescriptionEvent and PreviousGTIDsEvent. Every reconnect delivers
// them, so they do not show that the stream can make progress.
func isDumpPreamble(ev *replication.BinlogEvent) bool {
	switch ev.Event.(type) {
	case *replication.RotateEvent:
		return ev.Header.LogPos == 0
	case *replication.FormatDescriptionEvent, *replication.PreviousGTIDsEvent:
		return true
	}
	return false
}

// received stamps lastReceived for ev, which the read loop has just taken off
// the stream, and lastHeartbeat too if ev is a heartbeat, and reports whether
// it is one, which the loop then skips. Stamped before the reader can park, so
// the stamps are when the stream last delivered, not when the loop last acted.
func (c *feedCore) received(ev *replication.BinlogEvent) bool {
	now := time.Now().UnixNano()
	c.lastReceived.Store(now)
	if !isHeartbeat(ev) {
		return false
	}
	c.lastHeartbeat.Store(now)
	return true
}

// fillLiveness sets the FeedStats fields that feedCore alone owns: when the
// stream last delivered, when it last sent a heartbeat, and when a flush last
// applied everything. The caller holds c.mu (for lastCompleteFlushAt).
func (c *feedCore) fillLiveness(stats *contract.FeedStats) {
	if ns := c.lastReceived.Load(); ns != 0 {
		stats.LastReceivedAt = time.Unix(0, ns)
	}
	if ns := c.lastHeartbeat.Load(); ns != 0 {
		stats.LastHeartbeatAt = time.Unix(0, ns)
	}
	stats.LastCompleteFlushAt = c.lastCompleteFlushAt
}

// GetDeltaLen returns the total number of changes
// that are pending across all subscriptions.
// Satisfies Source interface.
func (c *feedCore) GetDeltaLen() int {
	deltaLen := 0
	for _, subscription := range c.subs.Snapshot() {
		deltaLen += subscription.Length()
	}
	return deltaLen
}

// KeysDiscardedAboveWatermark satisfies DiscardCounter.
func (c *feedCore) KeysDiscardedAboveWatermark() int64 {
	var n int64
	for _, sub := range c.subs.Snapshot() {
		if buffered, ok := sub.(*bufferedMap); ok {
			n += buffered.keysDiscardedTotal.Load()
		}
	}
	return n
}

// buildSyncerConfig returns the BinlogSyncerConfig used by both clients'
// Start. Shared so the decode options below cannot drift between the two;
// TestSyncerConfigDecodeOptions still asserts them for both.
func (c *feedCore) buildSyncerConfig(host string, port uint16) replication.BinlogSyncerConfig {
	return replication.BinlogSyncerConfig{
		ServerID: c.serverID,
		Flavor:   "mysql",
		Host:     host,
		Port:     port,
		User:     c.username,
		Password: c.password,
		// Wrapped so go-mysql's per-rotation INFO line does not dominate the
		// log; we report rotations on the status block instead. See
		// syncerQuietMessages.
		Logger: newDemotingLogger(c.logger, syncerQuietMessages),
		// Zero (the default) requests no heartbeats; see
		// ClientConfig.HeartbeatPeriod. The read loops skip any that arrive
		// (feedCore.received).
		HeartbeatPeriod: c.heartbeatPeriod,
		// Render JSON columns directly from the JSONB byte stream in the
		// same textual form MySQL produces from SELECT json_col. The
		// default decoder goes through Go intermediate values + json.Marshal
		// and loses type tags — whole-number JSONB_DOUBLEs collapse to
		// JSON INTEGER, JSONB_OPAQUE/NEWDECIMAL collapses to JSON STRING —
		// which corrupts the JSON binary when the row is replayed into
		// the _new table and breaks the CRC32 checksum on every retry.
		// See replication/json_mysql_text.go in the go-mysql fork for
		// the renderer.
		RenderJSONAsMySQLText: true,
		// Decode TIMESTAMP values into UTC wall-clock strings. go-mysql
		// stores the epoch via time.Unix (local time) and, when this is
		// left nil, formats it in the spirit *process's* local timezone.
		// Every connection the applier uses is pinned to time_zone='+00:00'
		// (see dbconn), so a local-time string written back over a UTC
		// session shifts the stored value by the process's UTC offset —
		// silently corrupting TIMESTAMP columns on any host whose TZ isn't
		// UTC. Pinning the decoder to UTC keeps the binlog replay path
		// consistent with the UTC-pinned copier connections.
		TimestampStringLocation: time.UTC,
		// Decode row images only for subscribed tables. During the copy the
		// binlog is dominated by spirit's own writes to the _new table; see
		// newRowsEventDecodeFunc.
		RowsEventDecodeFunc: newRowsEventDecodeFunc(c.subs, &c.stopped),
		// Parsed events the streamer may hold ahead of readStream. Zero
		// selects go-mysql's default (10240); see ClientConfig.EventCacheCount.
		EventCacheCount: c.eventCacheCount,
	}
}

// prepareSyncerConfig parses c.host and stores in c.cfg the syncer config
// for it (see buildSyncerConfig), with the TLS configuration derived from
// c.dbConfig by the same infrastructure as the main database connections.
// Called by both clients' Start with mu held.
func (c *feedCore) prepareSyncerConfig() error {
	host, portStr, err := net.SplitHostPort(c.host)
	if err != nil {
		return fmt.Errorf("failed to parse host: %w", err)
	}
	// convert portStr to a uint16
	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return fmt.Errorf("failed to parse port: %w", err)
	}
	c.cfg = c.buildSyncerConfig(host, uint16(port))
	if c.dbConfig != nil {
		tlsConfig, err := dbconn.GetTLSConfigForBinlog(c.dbConfig, host)
		if err != nil {
			return fmt.Errorf("failed to configure TLS for binlog connection: %w", err)
		}
		c.cfg.TLSConfig = tlsConfig
	}
	return nil
}

// explainConnectErr names a refused post-quantum handshake in a syncer start
// failure, as the driver does for SQL connections: without it, a server
// without post-quantum key exchange fails the binlog connection with a bare
// TLS alert. See dbconn.ExplainPQTLSError.
func (c *feedCore) explainConnectErr(err error) error {
	return dbconn.ExplainPQTLSError(c.dbConfig, err)
}

// processDDLTables notifies processDDL of every table a DDL event names.
func (c *feedCore) processDDLTables(info queryEventInfo) {
	for i, ddlTable := range info.tables {
		c.processDDL(ddlTable.schema, ddlTable.table, i == 0 && info.foreignKeysOnly)
	}
}

// processDDL cancels the client if the DDL matches our filter criteria.
// By default, only exact schema.table matches against subscriptions trigger cancellation.
// If ddlFilterSchema is set, any DDL in that schema triggers cancellation instead.
// If ddlFilterTables is also set (alongside ddlFilterSchema), only DDL on those
// specific tables within the schema triggers cancellation — this is used for partial
// moves where only a subset of tables from a schema are being moved.
//
// With foreignKeysOnly (an ALTER of the table that only adds or drops foreign
// keys) a subscription's new table does not match. Such an ALTER changes no
// column and no row: the migration's experimental foreign key support adds the
// table's foreign keys to the new table under the cutover lock, and drops them
// again if the attempt fails, so a run resumed after a failed attempt reads
// those ALTERs after its checkpoint. The migration refuses a foreign key on the
// new table outside the cutover lock on its own.
func (c *feedCore) processDDL(schema, table string, foreignKeysOnly bool) {
	if c.stopped.Load() {
		// Post-cutover, where spirit's own RENAME TABLE is the DDL we would
		// otherwise be reporting on ourselves. See Source.Stop.
		return
	}
	if c.ddlFilterSchema != "" {
		// Schema-level filtering: cancel on DDL in the specified schema.
		if schema != c.ddlFilterSchema {
			return
		}
		// If ddlFilterTables is set, further narrow to only those tables.
		if len(c.ddlFilterTables) > 0 {
			if _, ok := c.ddlFilterTables[table]; !ok {
				return
			}
		}
	} else {
		// Check if the schema.table matches any of our subscriptions.
		// Tables() is a pure accessor and needs no further locking.
		matchFound := false
		for _, sub := range c.subs.Snapshot() {
			for i, tsub := range sub.Tables() { // currentTable, newTable
				if tsub == nil {
					// Defensive: in-tree subscriptions never emit nil
					// entries (bufferedMap.Tables omits a nil newTable),
					// but the interface can't guarantee it for other
					// implementations, and a DDL notification must never
					// crash the stream reader.
					continue
				}
				if id := tsub.ID(); id.Schema == schema && id.Name == table && (i == 0 || !foreignKeysOnly) {
					matchFound = true
					break
				}
			}
			if matchFound {
				break
			}
		}
		if !matchFound {
			return
		}
	}
	if c.fatalError(contract.FatalReasonSchemaChange) {
		c.logger.Error("table definition changed, cancelling operation", "schema", schema, "table", table)
	}
}

// fatalError is called from within the readStream goroutine when a truly fatal
// condition occurs, with reason distinguishing DDL on a watched table
// (contract.FatalReasonSchemaChange) from stream failures such as an unrecoverable
// stream error, minimal RBR detection, or a fatal rows event error
// (contract.FatalReasonStreamError). It returns true if the caller acknowledged the
// error (i.e. the cancel function was called and acted upon).
//
// IMPORTANT: This method must NOT call Close() because Close() calls
// streamWG.Wait(), which would deadlock since readStream is the caller.
func (c *feedCore) fatalError(reason contract.FatalReason) bool {
	if c.callerCancelFunc != nil {
		return c.callerCancelFunc(reason)
	}
	return false
}

// Stop satisfies Source. The reader goroutine keeps running — Close owns
// teardown — but stops delivering events to subscriptions, which is what makes
// it cheap enough to call inside cutover's lock window.
func (c *feedCore) Stop() {
	if c.stopped.Swap(true) {
		return
	}
	c.logger.Debug("change stream stopped; further events will not be dispatched")
}

// Close satisfies Source: it stops the reader and the periodic flush and
// waits for both to exit.
func (c *feedCore) Close() {
	c.isClosed.Store(true)

	// Read cancelFunc under c.mu — Start() writes it under the same lock.
	// We must not hold c.mu across streamWG.Wait() below: readStream
	// itself acquires c.mu from inside its loop (binlogClient:
	// setBufferedPos, recreateStreamer; gtidClient: setBufferedGTID,
	// promotePendingGTID, recreateStreamer), and holding the lock during
	// Wait would deadlock an in-flight lock acquisition there.
	c.mu.Lock()
	cancel := c.cancelFunc
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}

	// Wake any subscription parked on backpressure. Without this, readStream
	// can be stuck inside processRowsEvent → HasChanged on the soft-limit
	// cond and never observe the ctx cancel — streamWG.Wait() would block
	// forever.
	for _, sub := range c.subs.Snapshot() {
		sub.Close()
	}

	// Wait for the readStream goroutine to exit cleanly. This prevents
	// goroutine leaks detected by goleak in tests.
	// Join the independently cancellable writer too. Both background loops
	// must finish before Close returns; neither join depends on the other.
	c.StopPeriodicFlush()

	c.streamWG.Wait()

	// streamWG.Wait has returned, so readStream has exited and c.syncer
	// is no longer raced by it. Close is not expected to run concurrently
	// with Start() — the caller's sequenced-before edge (Start returned →
	// Close called) makes Start's write of c.syncer visible here without
	// further synchronization.
	if c.syncer != nil {
		c.syncer.Close()
		c.syncer = nil
	}
}

// flushUnderTableLock implements Source.FlushUnderTableLock for both clients;
// flush and blockWait are the client's own flush and BlockWait.
//
// It is a final flush under an exclusive table lock using the connection
// that holds a write lock. Because flushing generates binary log events,
// we actually want to call flush *twice*:
//   - The first time flushes the pending changes to the new table.
//   - We then ensure that we have all the binary log changes read from the server.
//   - The second time reads through the changes generated by the first flush
//     and updates the in memory applied position to match the server's position.
//     This is required so the position is updated for the c.AllChangesFlushed() check.
//
// For the GTID client the second pass is what makes the resume coordinate
// cover the GTIDs the first flush itself generated.
func (c *feedCore) flushUnderTableLock(ctx context.Context, locks []contract.TableLock, flush flushFunc, blockWait func(context.Context) error) error {
	if len(locks) == 0 {
		// Flushing "under lock" without any lock would silently execute the
		// statements outside the locks the caller believes are held.
		return errors.New("FlushUnderTableLock requires at least one table lock")
	}
	if err := flush(ctx, true, locks); err != nil {
		return err
	}
	// Wait for the changes flushed to be received.
	if err := blockWait(ctx); err != nil {
		return err
	}
	// Do a final flush
	return flush(ctx, true, locks)
}

// recordFlush captures what this flush left behind (for FlushResidual) and
// how long it took on how many changes (for contract.FeedStats). Recorded whether or
// not every change could be flushed: a flush that could not drain everything
// is exactly the case a caller watching for a feed losing ground needs to see.
//
// GetDeltaLen takes no lock of its own, so it is called before acquiring c.mu.
func (c *feedCore) recordFlush(start time.Time, batch int, complete bool) {
	residual := c.GetDeltaLen()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.flushResidual = residual
	c.flushCount++
	c.lastFlushAt = time.Now()
	c.lastFlushDuration = time.Since(start)
	c.lastFlushRows = batch
	c.lastFlushComplete = complete
	if complete {
		c.lastCompleteFlushAt = c.lastFlushAt
	}
}

// lastFlushWasComplete reports whether the most recent flush drained every
// subscription. Flush uses it to decide whether re-draining a backlog
// immediately would make progress or just re-defer the same keys.
func (c *feedCore) lastFlushWasComplete() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastFlushComplete
}

// FlushResidual satisfies Source.
func (c *feedCore) FlushResidual() (int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.flushResidual, c.flushCount
}

// flushUntilTrivial implements Source.Flush for both clients; flush and
// blockWait are the client's own flush and BlockWait, and readerName names the
// reader in the BlockWait-failure log line ("binlog" / "GTID").
//
// It empties the changeset in a loop until the amount of changes is considered "trivial".
// The loop is required, because changes continue to be added while the flush is occurring.
func (c *feedCore) flushUntilTrivial(ctx context.Context, flush flushFunc, blockWait func(context.Context) error, readerName string) error {
	for {
		// Repeat in a loop until the changeset length is trivial
		subs := c.subs.Snapshot()
		parks := watchParks(subs)
		if err := flush(ctx, false, nil); err != nil {
			return err
		}
		// Skip the wait entirely while the reader is not keeping up: draining
		// is both productive and the precondition for the wait ever
		// succeeding. See backlogWorthDraining — this is the case the comment
		// below used to describe as merely "a lot to do", which turned out to
		// cost 30s of idling per drain.
		//
		// pending is sampled once, so the logged figure is the one the branch
		// was decided on rather than a second reading taken next to it.
		pending := c.GetDeltaLen()
		redrainCanProgress := c.lastFlushWasComplete() || drainHitBudget(subs)
		if backlogWorthDraining(pending, parks.readerWasBlocked(subs), redrainCanProgress) {
			c.logger.Debug("reader is not keeping up, draining again instead of waiting on it",
				"pending", pending)
			continue
		}
		// BlockWait to ensure we've read everything from the server
		// into our buffer. This can timeout, in which case we start
		// a new loop. Typically a timeout occurs when we resume from a checkpoint
		// and move from the copy phase to the apply phase, and there's
		// actually a lot to do!
		if err := blockWait(ctx); err != nil {
			c.logger.Warn("error waiting for "+readerName+" reader to catch up", "error", err)
			// Check if the error is due to context cancellation
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		//  If it doesn't timeout, we ensure the deltas
		// are low, and then we can break. Otherwise we continue
		// with a new loop.
		if c.GetDeltaLen() < binlogTrivialThreshold {
			break
		}
	}
	// Flush one more time, since after BlockWait()
	// there might be more changes.
	return flush(ctx, false, nil)
}

// StopPeriodicFlush stops the periodic flush goroutine started by
// StartPeriodicFlush and blocks until that goroutine has fully exited.
// Safe to call when no periodic flush is running (no-op).
// Satisfies Source interface.
func (c *feedCore) StopPeriodicFlush() {
	c.periodicFlushLock.Lock()
	cancel := c.periodicFlushCancel
	done := c.periodicFlushDone
	c.periodicFlushCancel = nil
	c.periodicFlushDone = nil
	c.periodicFlushLock.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	<-done
}

// startPeriodicFlush implements Source.StartPeriodicFlush for both clients;
// flush is the client's own flush, and changesetName names what is flushed in
// the loop's log lines ("binary log" / "GTID changeset").
//
// It starts a goroutine that periodically flushes the changeset, used by the
// migrator to advance the resume position.
// Registration of the cancel/done pair happens synchronously in the
// caller's goroutine before the loop is spawned, so a follow-up
// StopPeriodicFlush is guaranteed to observe the registration. Callers
// MUST NOT prefix with `go` — the loop is spawned internally.
//
// Calling Start while a flush is already running or after Close is a no-op.
func (c *feedCore) startPeriodicFlush(ctx context.Context, interval time.Duration, flush flushFunc, changesetName string) {
	c.periodicFlushLock.Lock()
	if c.isClosed.Load() {
		c.periodicFlushLock.Unlock()
		c.logger.Debug("ignoring periodic flush start on a closed client")
		return
	}
	if c.periodicFlushCancel != nil {
		c.periodicFlushLock.Unlock()
		return
	}
	flushCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	c.periodicFlushCancel = cancel
	c.periodicFlushDone = done
	c.periodicFlushLock.Unlock()

	go c.runPeriodicFlush(flushCtx, interval, done, flush, changesetName)
}

func (c *feedCore) runPeriodicFlush(ctx context.Context, interval time.Duration, done chan struct{}, flush flushFunc, changesetName string) {
	defer close(done)
	startMsg := "starting periodic flush of " + changesetName
	errMsg := "error flushing " + changesetName
	finishMsg := "finished periodic flush of " + changesetName
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		trigger := "interval"
		select {
		case <-ctx.Done():
			return
		case parked := <-c.flushRequests:
			// A subscription parked on its soft memory limit. Flush now:
			// the parked reader stalls binlog ingestion, and waiting out
			// the remainder of the interval burns retention headroom.
			// Flush the parked subscription first — the all-subscription
			// pass below visits the registry in nondeterministic order,
			// and draining another saturated subscription first would
			// leave the reader parked for that entire drain. The full
			// pass still runs afterwards for position advancement.
			trigger = "soft-limit-park"
			if _, err := parked.Flush(ctx, false, nil); err != nil {
				if periodicFlushStopping(ctx) {
					return
				}
				c.logger.Error("error flushing parked subscription", "error", err)
				if c.fatalError(contract.FatalReasonFlushError) {
					return
				}
			}
		case <-ticker.C:
		}
		startLoop := time.Now()
		c.logger.Debug(startMsg, "trigger", trigger)
		// The periodic flush does not respect the throttler since we want to advance the binlog position
		// we allow this to run, and then expect that if it is under load the throttler
		// will kick in and slow down the copy-rows.
		if err := flush(ctx, false, nil); err != nil {
			if periodicFlushStopping(ctx) {
				return
			}
			c.logger.Error(errMsg, "error", err)
			// The failed changes stay buffered and the flushed position
			// stays where it is, so every later pass would fail the same
			// way while the checkpoint falls further behind the binlog
			// retention window. Stop the caller rather than carry on.
			if c.fatalError(contract.FatalReasonFlushError) {
				return
			}
		}
		// Debug, not Info: the runner reports the same information (when the
		// last flush was, how long it took, how many rows) on its periodic
		// status block, and this loop runs often enough that logging it here
		// was one of the top contributors to log volume (#329).
		c.logger.Debug(finishMsg, "total-duration", time.Since(startLoop).String(), "trigger", trigger)
	}
}

// SetWatermarkOptimization sets both high and low watermark optimizations
// for all subscriptions. This should be disabled before checksum/cutover to
// ensure all changes are flushed regardless of watermark position.
//
// Each subscription may drain its outgoing store on the toggle (see
// bufferedMap.SetWatermarkOptimization), so this can fail with the drain
// error. If one subscription fails, subsequent subscriptions are not
// touched and the caller should treat the operation as not-yet-applied.
//
// Subscriptions are toggled against a snapshot so a long-running drain on
// one subscription doesn't block processRowsEvent from finding
// subscriptions for unrelated tables.
func (c *feedCore) SetWatermarkOptimization(ctx context.Context, newVal bool) error {
	for _, sub := range c.subs.Snapshot() {
		if err := sub.SetWatermarkOptimization(ctx, newVal); err != nil {
			return err
		}
	}
	return nil
}

// dispatchRow delivers one row change to its subscription, cooperating with any
// armed verification (see park.go). All three steps are ordered, and each one
// is wrong anywhere else:
//
//   - RowParker.Watch runs first, so a rewrite of the watched row is counted
//     before it
//     can be buffered, and therefore before any flush could carry it;
//   - the change is buffered next, so the flush the verification runs puts it on
//     the target;
//   - the reader parks before the verification is released, so nothing past this
//     event is admitted while the target is read.
//
// The rest of this event still dispatches behind the park, which is what the
// rewrite count covers; no later event does.
func (c *feedCore) dispatchRow(sub Subscription, tbl *table.TableInfo, key, image []any, deleted bool) {
	watched := c.parker.Watch(tbl, key, image, deleted)
	sub.HasChanged(key, image, deleted)
	watched.Release()
}

// processRowsEvent processes a RowsEvent. It looks up the subscription
// for the event's table and dispatches per-row HasChanged calls.
//
//   - If there is no subscription, the event is ignored.
//   - Otherwise we call HasChanged for each affected key.
//
// The subscription lookup goes through c.subs (its own RWMutex); c.mu
// is not held here. That's load-bearing for backpressure: bufferedMap.
// HasChanged can park on its own condition variable when the buffer is
// full, and c.mu held across the park would block the client's flush — the
// very flush that drains the buffer and would wake the parker.
//
// We require binlog_row_image=FULL on the source. With FULL each row
// (before and after image alike) contains every column, so PK extraction
// works the same way for all event types and no reconstruction is needed.
// If a MINIMAL image slips through we error out.
func (c *feedCore) processRowsEvent(ev *replication.BinlogEvent, e *replication.RowsEvent) error {
	if c.stopped.Load() {
		// Post-cutover. The subscription's TableInfo no longer describes the
		// table this event's name resolves to, so decoding it would fail on a
		// row image that is perfectly valid for the table that produced it.
		// See Source.Stop.
		return nil
	}
	subName := encodeSchemaTable(string(e.Table.Schema), string(e.Table.Table))
	sub, ok := c.subs.Get(subName)
	if !ok {
		return nil // ignore event, it could be to a _new table.
	}
	if e.Rows == nil {
		// The decode-time filter (newRowsEventDecodeFunc) skipped this event's
		// row images because the table had no subscription when the event was
		// parsed — yet one exists now. That means AddSubscription was called
		// after Start, violating the Source lifecycle, and silently treating
		// the event as empty would lose rows. DecodeData always allocates
		// e.Rows, so nil cannot be a legitimately decoded event.
		return fmt.Errorf("rows event for subscribed table %s arrived with undecoded rows: subscriptions must be added before Start (see Source lifecycle)", subName)
	}

	if isMinimalRowImage(e) {
		return fmt.Errorf("received a minimal RBR event for table %s.%s, but we require binlog_row_image=FULL on the source server", string(e.Table.Schema), string(e.Table.Table))
	}

	eventType := parseEventType(ev.Header.EventType)
	if eventType == eventTypeUnknown {
		// Hard-fail, mirroring the minimal-row-image check above. go-mysql
		// parses several rows-event subtypes we don't recognize into a
		// plain *replication.RowsEvent — PARTIAL_UPDATE_ROWS_EVENT, which
		// the server emits once binlog_row_value_options=PARTIAL_JSON is
		// set, is the live one (the preflight check reads the global, and
		// the global can change afterwards). Such an event still carries
		// row changes for a table we are subscribed to, so dropping it with
		// only an error log loses them silently; they would surface, if at
		// all, as a checksum mismatch at the end of the run.
		return fmt.Errorf("%w for table %s.%s", unsupportedRowsEventError(ev.Header.EventType), string(e.Table.Schema), string(e.Table.Table))
	}

	// AddSubscription only registers subscriptions built from a
	// *table.TableInfo, so this cannot fail for them; the check covers a
	// subscription registered some other way.
	tbl, err := table.AsTableInfo(sub.Tables()[0])
	if err != nil {
		return fmt.Errorf("decoding binlog rows: subscription %w", err)
	}

	// Decode ENUM ordinals / SET bitmasks back to their string form and
	// re-pad BINARY(N) values (MySQL strips trailing 0x00 from the row
	// image) before we hand the row image to the subscription. Without
	// this the applier would insert ENUM/SET integers as literal values
	// on migrated columns, and replay short BINARY values into targets
	// that don't re-pad (e.g. VARBINARY). Padding must happen before
	// PrimaryKeyValues below so binary PK keys match what a SELECT
	// returns. See TableInfo.DecodeBinlogRow.
	if tbl.NeedsBinlogRowDecoding() {
		for _, row := range e.Rows {
			if err := tbl.DecodeBinlogRow(row); err != nil {
				return fmt.Errorf("decoding binlog row for %s.%s: %w", tbl.SchemaName, tbl.TableName, err)
			}
		}
	}

	if eventType == eventTypeUpdate {
		// UPDATE events always carry before/after image pairs.
		immutableOrdinal := sub.ImmutableColumnOrdinal()
		for i := 0; i < len(e.Rows); i += 2 {
			beforeRow := e.Rows[i]
			afterRow := e.Rows[i+1]

			beforeKey, err := tbl.PrimaryKeyValues(beforeRow)
			if err != nil {
				return err
			}
			afterKey, err := tbl.PrimaryKeyValues(afterRow)
			if err != nil {
				return err
			}

			// Sharded operations track changes by PRIMARY KEY only, so an
			// UPDATE to the sharding (vindex) column would leave a stale
			// copy of the row on its old shard. The subscription declares
			// the column immutable and we fail the stream fatally instead.
			if err := checkImmutableColumn(tbl, immutableOrdinal, beforeRow, afterRow, beforeKey); err != nil {
				return err
			}

			if pkChanged(beforeKey, afterKey) {
				c.dispatchRow(sub, tbl, beforeKey, nil, true)      // delete old PK
				c.dispatchRow(sub, tbl, afterKey, afterRow, false) // insert new PK
			} else {
				c.dispatchRow(sub, tbl, beforeKey, afterRow, false)
			}
		}
		return nil
	}

	// INSERT and DELETE: one row per entry.
	for _, row := range e.Rows {
		key, err := tbl.PrimaryKeyValues(row)
		if err != nil {
			return err
		}
		switch eventType { //nolint:exhaustive
		case eventTypeInsert:
			c.dispatchRow(sub, tbl, key, row, false)
		case eventTypeDelete:
			c.dispatchRow(sub, tbl, key, nil, true)
		default:
			// Unreachable today: eventTypeUnknown is rejected above and
			// eventTypeUpdate returned earlier. Kept as a hard error so a
			// future eventType addition cannot silently drop rows here.
			return fmt.Errorf("%w for table %s.%s", unsupportedRowsEventError(ev.Header.EventType), string(e.Table.Schema), string(e.Table.Table))
		}
	}
	return nil
}
