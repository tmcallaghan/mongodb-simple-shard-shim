package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/shardkey"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Operation kinds of the mixed workload.
const (
	opFind          = iota // find by shard key, limit 1, sometimes with a projection
	opAggregate            // aggregation whose $match is on the shard key, then $limit or $project
	opUpdate               // one $set/$inc update, no upsert
	opReplace              // one replacement upsert
	opInsert               // insert one document (a duplicate if it exists)
	opInsertMany           // unordered insert batch spanning clusters
	opInsertOrdered        // ordered insert batch of keys on one cluster
	opDelete               // delete one document
	opUpdateBatch          // unordered batch of updates and replacement upserts spanning clusters
	opDeleteBatch          // unordered delete batch spanning clusters
	opIncHot               // $inc of a hot counter shared by all workers
	numKinds
)

var kindNames = [numKinds]string{"find", "aggregate", "update", "replace", "insert", "insertMany", "insertOrdered",
	"delete", "updateBatch", "deleteBatch", "incHot"}

// codeDuplicateKey is the server's duplicate key error code.
const codeDuplicateKey = 11000

// Result summarizes a verification run.
type Result struct {
	Config       Config           `json:"config"`
	Mode         string           `json:"mode"` // lockstep, sequential or shim-only
	Mix          map[string]int   `json:"mix"`
	Clusters     int              `json:"clusters"`
	Passed       bool             `json:"passed"`
	Interrupted  bool             `json:"interrupted"`
	Phases       []PhaseResult    `json:"phases"`
	OpCounts     map[string]int64 `json:"opCounts"`
	Verified     *VerifyResult    `json:"verified,omitempty"`
	FailureCount int              `json:"failureCount"`
	Failures     []Failure        `json:"failures,omitempty"`
}

// PhaseResult describes one phase of the workload on its targets.
type PhaseResult struct {
	Name    string  `json:"name"`
	Seconds float64 `json:"seconds"`
	// Commands counts commands; in lockstep mode each was sent to both targets.
	Commands       int64     `json:"commands"`
	CommandsPerSec float64   `json:"commandsPerSec"`
	Latency        []Latency `json:"latency"`
}

// Latency summarizes the command latencies of one target in one phase.
type Latency struct {
	Target string  `json:"target"`
	P50ms  float64 `json:"p50ms"`
	P95ms  float64 `json:"p95ms"`
	P99ms  float64 `json:"p99ms"`
	MaxMs  float64 `json:"maxMs"`
}

// Failure is a detected divergence or error.
type Failure struct {
	Phase   string `json:"phase"`
	Target  string `json:"target"`
	Op      string `json:"op,omitempty"`
	Worker  int    `json:"worker"`
	Message string `json:"message"`
}

func (f Failure) String() string {
	if f.Op == "" {
		return fmt.Sprintf("[%s] %s: %s", f.Phase, f.Target, f.Message)
	}
	return fmt.Sprintf("[%s] worker %d, %s on %s: %s", f.Phase, f.Worker, f.Op, f.Target, f.Message)
}

// failures collects failures. The first one cancels the workload.
type failures struct {
	mu     sync.Mutex
	list   []Failure
	total  int
	max    int
	cancel context.CancelFunc
}

func (f *failures) add(x Failure) {
	f.mu.Lock()
	f.total++
	if len(f.list) < f.max {
		f.list = append(f.list, x)
	}
	f.mu.Unlock()
	f.cancel()
}

// room reports whether another failure would be reported in detail.
func (f *failures) room() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.list) < f.max
}

func (f *failures) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.total
}

// runner executes a command and returns the server's reply.
type runner interface {
	run(ctx context.Context, cmd bson.D) (bson.Raw, error)
}

type dbRunner struct{ db *mongo.Database }

// run returns the reply of cmd. Replies with write errors or a write
// concern error are replies, which the checks compare, not errors.
func (d dbRunner) run(ctx context.Context, cmd bson.D) (bson.Raw, error) {
	raw, err := d.db.RunCommand(ctx, cmd).Raw()
	if we := (mongo.WriteException{}); errors.As(err, &we) {
		err = nil
	}
	return raw, err
}

// target is a deployment the workload runs against.
type target struct {
	name string
	r    runner
}

// session holds the connections of a run.
type session struct {
	c Config
	// ctx is cancelled by the first failure, which stops the workload.
	ctx    context.Context
	cancel context.CancelFunc
	// ioCtx is used to set up and verify; failures don't cancel it.
	ioCtx    context.Context
	ioCancel context.CancelFunc
	clients  []*mongo.Client
	shim     *target
	ref      *target // nil without -reference
	// clusters and refColl are the collection, read directly.
	clusters []*mongo.Collection
	refColl  *mongo.Collection
	// byCluster lists, for every worker and cluster, the local indexes of
	// the worker's keys that the cluster owns (for opInsertOrdered).
	byCluster [][][]int32
	pad       string
	failures  failures
}

// Run executes the verification described by c. Cancelling ctx stops the
// mixed workload early; what ran is still verified.
func Run(ctx context.Context, c Config) (*Result, error) {
	if err := validate(&c); err != nil {
		return nil, err
	}
	s, err := connect(c)
	if err != nil {
		return nil, err
	}
	defer s.close()
	if err := s.setup(); err != nil {
		return nil, err
	}
	res := &Result{Config: c, Mode: c.Mode, Mix: map[string]int{}, Clusters: len(c.ClusterURIs)}
	for i, w := range c.Mix {
		res.Mix[kindNames[i]] = w
	}
	if s.ref == nil {
		res.Mode = "shim-only"
	}
	if c.Mix[opInsertOrdered] > 0 {
		s.byCluster = s.partition()
	}
	var final *workload
	switch {
	case s.ref != nil && c.Mode == modeSequential:
		final = s.newWorkload("shim ", s.shim)
		counts := final.execute(ctx, nil, res)
		if s.failures.count() == 0 {
			// The replay runs exactly the shim's operations, so it is not
			// interrupted.
			s.newWorkload("reference ", s.ref).execute(context.Background(), counts, res)
		}
	case s.ref != nil:
		final = s.newWorkload("", s.shim, s.ref)
		final.execute(ctx, nil, res)
	default:
		final = s.newWorkload("", s.shim)
		final.execute(ctx, nil, res)
	}
	res.OpCounts = map[string]int64{}
	for i := range final.counts {
		res.OpCounts[kindNames[i]] = final.counts[i].Load()
	}
	if s.failures.count() == 0 {
		if c.beforeVerify != nil {
			c.beforeVerify(s, final)
		}
		if res.Verified, err = s.verify(final); err != nil {
			return nil, err
		}
	}
	res.FailureCount, res.Failures = s.failures.total, s.failures.list
	res.Passed = res.FailureCount == 0
	return res, nil
}

func connect(c Config) (*session, error) {
	s := &session{c: c, pad: strings.Repeat("x", max(c.DocSize-80, 0))}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.ioCtx, s.ioCancel = context.WithCancel(context.Background())
	s.failures = failures{max: c.MaxFailures, cancel: s.cancel}
	// In lockstep mode a worker has one command in flight per target.
	pool := uint64(c.Workers + 8)
	type spec struct {
		name string
		uri  string
		auth bool
		pool uint64
	}
	specs := []spec{{"shim", c.ShimURI, false, pool}}
	for i, uri := range c.ClusterURIs {
		specs = append(specs, spec{fmt.Sprintf("cluster %d", i+1), uri, true, 4})
	}
	if c.ReferenceURI != "" {
		specs = append(specs, spec{"reference", c.ReferenceURI, true, pool})
	}
	for _, sp := range specs {
		o := options.Client().ApplyURI(sp.uri).SetMaxPoolSize(sp.pool).SetAppName("shimverify")
		if sp.auth && c.Username != "" {
			o.SetAuth(options.Credential{Username: c.Username, Password: string(c.Password)})
		}
		client, err := mongo.Connect(o)
		if err != nil {
			s.close()
			return nil, fmt.Errorf("connecting to the %s: %w", sp.name, err)
		}
		s.clients = append(s.clients, client)
	}
	s.shim = s.newTarget("shim", s.clients[0])
	for _, client := range s.clients[1 : 1+len(c.ClusterURIs)] {
		s.clusters = append(s.clusters, client.Database(c.DB).Collection(c.Coll))
	}
	if c.ReferenceURI != "" {
		client := s.clients[len(s.clients)-1]
		s.ref = s.newTarget("reference", client)
		s.refColl = client.Database(c.DB).Collection(c.Coll)
	}
	return s, nil
}

func (s *session) newTarget(name string, client *mongo.Client) *target {
	var r runner = dbRunner{client.Database(s.c.DB)}
	if s.c.wrap != nil {
		r = s.c.wrap(s, name, r)
	}
	return &target{name: name, r: r}
}

func (s *session) close() {
	for _, c := range s.clients {
		c.Disconnect(context.Background())
	}
	s.cancel()
	s.ioCancel()
}

// direct returns the collection on every cluster and on the reference, read
// directly, with names for messages.
func (s *session) direct() ([]string, []*mongo.Collection) {
	var names []string
	for i := range s.clusters {
		names = append(names, fmt.Sprintf("cluster %d", i+1))
	}
	colls := slices.Clone(s.clusters)
	if s.refColl != nil {
		names, colls = append(names, "reference"), append(colls, s.refColl)
	}
	return names, colls
}

// setup checks that -shim is a shim, drops the collection everywhere,
// checks with probe documents that the shim routes the collection to the
// given clusters as expected, and creates the shard key index.
func (s *session) setup() error {
	var hello struct {
		Msg string `bson:"msg"`
	}
	if err := s.clients[0].Database("admin").RunCommand(s.ioCtx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return fmt.Errorf("the shim does not answer: %w", err)
	}
	if hello.Msg != "isdbgrid" {
		return errors.New("-shim is not shardshim: its hello reply lacks msg: \"isdbgrid\"")
	}
	if err := s.prepare(false); err != nil {
		return err
	}
	if err := s.probe(); err != nil {
		return err
	}
	return s.prepare(true)
}

// prepare drops the collection on every cluster and on the reference, and,
// with index, creates an index on the shard key unless it is _id.
func (s *session) prepare(index bool) error {
	names, colls := s.direct()
	for i, coll := range colls {
		err := coll.Drop(s.ioCtx)
		if err == nil && index && s.c.Key != "_id" {
			_, err = coll.Indexes().CreateOne(s.ioCtx, mongo.IndexModel{Keys: bson.D{{Key: s.c.Key, Value: 1}}})
		}
		if err != nil {
			return fmt.Errorf("preparing %s.%s on the %s: %w", s.c.DB, s.c.Coll, names[i], err)
		}
	}
	return nil
}

// probesPerCluster is the number of probe documents per cluster.
const probesPerCluster = 8

// probe inserts, through the shim, probesPerCluster documents per cluster
// with keys that the cluster owns, and checks that each one landed there.
// This detects a shim whose cluster list or order differs from -clusters, or
// that does not shard the collection, before the workload runs.
func (s *session) probe() error {
	n := len(s.clusters)
	want := make([][]int64, n)
	docs := bson.A{}
	for k := s.c.Keys + s.c.Hot; len(docs) < n*probesPerCluster; k++ {
		if c := s.ownerOfKey(k); len(want[c]) < probesPerCluster {
			want[c] = append(want[c], int64(k))
			docs = append(docs, s.keyDoc(k))
		}
	}
	cmd := bson.D{{Key: "insert", Value: s.c.Coll}, {Key: "documents", Value: docs}, {Key: "ordered", Value: false}}
	reply, err := s.shim.r.run(s.ioCtx, cmd)
	if err == nil {
		if p := checkWrite(reply, writeWant{n: len(docs), nModified: -1}); p != "" {
			err = errors.New(p)
		}
	}
	if err != nil {
		return fmt.Errorf("preflight: inserting %d probe documents into %s.%s through the shim: %w", len(docs), s.c.DB, s.c.Coll, err)
	}
	got := make([][]int64, n)
	for c, coll := range s.clusters {
		if err := scan(s.ioCtx, coll, func(d bson.Raw) {
			k, _ := d.Lookup("k").Int64OK()
			got[c] = append(got[c], k)
		}); err != nil {
			return fmt.Errorf("preflight: reading the probe documents on cluster %d: %w", c+1, err)
		}
		slices.Sort(got[c])
	}
	if !slices.EqualFunc(got, want, slices.Equal) {
		return fmt.Errorf("preflight: the shim placed probe documents (listed by key k) on the clusters as %v, but the clusters "+
			"that own their shard keys are %v. Check that the shim shards %s.%s on %q, and that -clusters lists exactly "+
			"the shim's clusters, in the shim's order", got, want, s.c.DB, s.c.Coll, s.c.Key)
	}
	return nil
}

// keyValue is the shard-key value (and _id) of the document with key k.
// Even keys are int64 and odd keys strings, so that routing of both types
// is exercised.
func keyValue(k int) any {
	if k%2 == 0 {
		return int64(k)
	}
	return "u" + strconv.Itoa(k)
}

// filterValue is an equality filter value for key k, chosen by variant
// r: the value itself, a numerically equal value of another type, or an
// explicit $eq. The shim must route all of them like the value itself.
func filterValue(k, r int) any {
	if k%2 == 1 {
		if r%2 == 0 {
			return keyValue(k)
		}
		return bson.D{{Key: "$eq", Value: keyValue(k)}}
	}
	switch r {
	case 0:
		return int64(k)
	case 1:
		return int32(k)
	case 2:
		return float64(k)
	}
	return bson.D{{Key: "$eq", Value: int64(k)}}
}

// ownerOfKey returns the cluster index that owns key k.
func (s *session) ownerOfKey(k int) int {
	v := bsoncore.Value{Type: bsoncore.TypeInt64, Data: bsoncore.AppendInt64(nil, int64(k))}
	if k%2 == 1 {
		v = bsoncore.Value{Type: bsoncore.TypeString, Data: bsoncore.AppendString(nil, keyValue(k).(string))}
	}
	c, _ := shardkey.Canonical(v)
	return shardkey.ShardFor(c, len(s.clusters))
}

// ownerOfDoc returns the cluster index that owns a stored document, or -1
// if its shard key is missing or can't be routed.
func (s *session) ownerOfDoc(d bson.Raw) int {
	rv := d.Lookup(s.c.Key)
	c, err := shardkey.Canonical(bsoncore.Value{Type: bsoncore.Type(rv.Type), Data: rv.Value})
	if err != nil {
		return -1
	}
	return shardkey.ShardFor(c, len(s.clusters))
}

// keyDoc returns the _id and shard key fields of the document with key k,
// followed by k.
func (s *session) keyDoc(k int) bson.D {
	d := bson.D{{Key: "_id", Value: keyValue(k)}}
	if s.c.Key != "_id" {
		d = append(d, bson.E{Key: s.c.Key, Value: keyValue(k)})
	}
	return append(d, bson.E{Key: "k", Value: int64(k)})
}

// doc returns the workload document with key k, version v and counter n.
// The field f depends only on v, and pads the document to -docsize.
func (s *session) doc(k int, v, n int64) bson.D {
	return append(s.keyDoc(k), bson.E{Key: "v", Value: v}, bson.E{Key: "n", Value: n}, bson.E{Key: "f", Value: s.f(v)})
}

func (s *session) f(v int64) string { return strconv.FormatInt(v, 16) + ":" + s.pad }

// hotV is the version of hot document h, which only $inc modifies.
func hotV(h int) int64 { return -int64(h) - 1 }

// partition computes byCluster.
func (s *session) partition() [][][]int32 {
	out := make([][][]int32, s.c.Workers)
	for w := range out {
		out[w] = make([][]int32, len(s.clusters))
		for j := range keysOf(s.c, w) {
			c := s.ownerOfKey(w + j*s.c.Workers)
			out[w][c] = append(out[w][c], int32(j))
		}
	}
	return out
}

// keysOf returns the number of keys worker w owns: k = w + j*workers.
func keysOf(c Config, w int) int { return (c.Keys - w + c.Workers - 1) / c.Workers }

// workload is one execution of the workload on a set of targets, with the
// model of the documents it writes.
type workload struct {
	s       *session
	label   string // prefix of the phase names
	targets []*target
	models  []*model
	hot     []atomic.Int64 // the expected counter n of every hot document
	counts  [numKinds]atomic.Int64
}

// model is what a worker expects its documents to be, by local key index:
// v[j] is the version of key j (0 if the document doesn't exist) and n[j]
// its counter.
type model struct{ v, n []int64 }

func (s *session) newWorkload(label string, targets ...*target) *workload {
	wl := &workload{s: s, label: label, targets: targets, hot: make([]atomic.Int64, s.c.Hot)}
	for w := range s.c.Workers {
		n := keysOf(s.c, w)
		wl.models = append(wl.models, &model{v: make([]int64, n), n: make([]int64, n)})
	}
	return wl
}

// expect returns the expected version (0: absent) and counter of key k.
func (wl *workload) expect(k int) (v, n int64) {
	c := wl.s.c
	if k >= c.Keys {
		h := k - c.Keys
		return hotV(h), wl.hot[h].Load()
	}
	m := wl.models[k%c.Workers]
	return m.v[k/c.Workers], m.n[k/c.Workers]
}

// execute runs the load and the mixed phases and returns the number of
// mixed operations each worker ran. With limits, worker w runs exactly
// limits[w] operations; otherwise -ops or -duration bounds them, and
// cancelling stop ends the phase early.
func (wl *workload) execute(stop context.Context, limits []int64, res *Result) []int64 {
	c := wl.s.c
	workers := make([]*worker, c.Workers)
	for w := range workers {
		workers[w] = &worker{wl: wl, id: w, m: wl.models[w], rng: rand.New(rand.NewPCG(c.Seed, uint64(w)))}
	}
	wl.phase(res, "load", workers, (*worker).load)
	if wl.s.failures.count() > 0 {
		return nil
	}
	if limits == nil && c.Ops > 0 {
		limits = make([]int64, c.Workers)
		for w := range limits {
			limits[w] = c.Ops / int64(c.Workers)
			if int64(w) < c.Ops%int64(c.Workers) {
				limits[w]++
			}
		}
	}
	end := time.Now().Add(c.Duration)
	done := make([]int64, c.Workers)
	wl.phase(res, "run", workers, func(w *worker) {
		more := func(i int64) bool { return time.Now().Before(end) }
		if limits != nil {
			more = func(i int64) bool { return i < limits[w.id] }
		}
		for ; stop.Err() == nil && wl.s.ctx.Err() == nil && more(done[w.id]); done[w.id]++ {
			if !w.exec(w.next()) {
				return
			}
		}
	})
	if stop.Err() != nil {
		res.Interrupted = true
	}
	return done
}

// phase runs fn on every worker concurrently and records the phase.
func (wl *workload) phase(res *Result, name string, workers []*worker, fn func(*worker)) {
	start := time.Now()
	var wg sync.WaitGroup
	for _, w := range workers {
		w.commands = 0
		w.hist = make([]histogram, len(wl.targets))
		wg.Go(func() { fn(w) })
	}
	wg.Wait()
	p := PhaseResult{Name: wl.label + name, Seconds: time.Since(start).Seconds()}
	for _, w := range workers {
		p.Commands += w.commands
	}
	for i, t := range wl.targets {
		var h histogram
		for _, w := range workers {
			h.merge(&w.hist[i])
		}
		p.Latency = append(p.Latency, Latency{Target: t.name, P50ms: h.quantile(0.50), P95ms: h.quantile(0.95),
			P99ms: h.quantile(0.99), MaxMs: ms(h.max)})
	}
	p.CommandsPerSec = float64(p.Commands) / p.Seconds
	res.Phases = append(res.Phases, p)
}

// worker runs one worker's share of the workload. Only it touches its keys.
type worker struct {
	wl       *workload
	id       int
	m        *model
	rng      *rand.Rand
	seq      int64
	commands int64
	hist     []histogram // per target, for the current phase
}

// op is one command with the outcome it must have.
type op struct {
	kind  int // index into kindNames; -1 for the load phase
	name  string
	cmd   bson.D
	check func(reply bson.Raw) string // returns a description of what is wrong, or ""
	apply func()                      // updates the model after a successful check
}

// nextID returns a version unique to this worker and operation.
func (w *worker) nextID() int64 {
	w.seq++
	return int64(w.id+1)<<40 | w.seq
}

func (w *worker) key(j int) int { return w.id + j*w.wl.s.c.Workers }

// filter returns an equality filter on the shard key of key k.
func (w *worker) filter(k int) bson.D {
	return bson.D{{Key: w.wl.s.c.Key, Value: filterValue(k, w.rng.IntN(4))}}
}

// exec runs o on every target concurrently, checks each reply, compares the
// replies of the targets with each other, and applies o to the model. It
// reports whether everything matched.
func (w *worker) exec(o op) bool {
	type result struct {
		raw bson.Raw
		err error
	}
	s := w.wl.s
	res := make([]result, len(w.wl.targets))
	var wg sync.WaitGroup
	for i, t := range w.wl.targets {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(s.ctx, s.c.Timeout)
			start := time.Now()
			res[i].raw, res[i].err = t.r.run(ctx, o.cmd)
			w.hist[i].add(time.Since(start))
			cancel()
		})
	}
	wg.Wait()
	w.commands++
	ok := true
	for i, t := range w.wl.targets {
		var problem string
		switch {
		case res[i].err != nil && s.ctx.Err() != nil:
			// The workload was stopped by a failure elsewhere.
			return false
		case res[i].err != nil:
			problem = "command failed: " + res[i].err.Error()
		default:
			problem = o.check(res[i].raw)
		}
		if problem != "" {
			ok = false
			w.fail(o, t.name, problem+"\n    command: "+ext(o.cmd)+"\n    reply:   "+ext(res[i].raw))
		}
	}
	if ok && len(res) == 2 {
		a, b := normalize(res[0].raw), normalize(res[1].raw)
		if !slices.Equal(a, b) {
			ok = false
			w.fail(o, "shim and reference", "the replies differ\n    command:   "+ext(o.cmd)+
				"\n    shim:      "+ext(bson.Raw(a))+"\n    reference: "+ext(bson.Raw(b)))
		}
	}
	if ok {
		o.apply()
		if o.kind >= 0 {
			w.wl.counts[o.kind].Add(1)
		}
	}
	return ok
}

func (w *worker) fail(o op, target, msg string) {
	phase := "run"
	if o.kind < 0 {
		phase = "load"
	}
	w.wl.s.failures.add(Failure{Phase: w.wl.label + phase, Target: target, Op: o.name, Worker: w.id, Message: msg})
}

// load inserts the first -preload fraction of the worker's keys in
// unordered batches. Worker 0 first creates the hot documents.
func (w *worker) load() {
	c := w.wl.s.c
	if w.id == 0 && c.Hot > 0 && !w.exec(w.hotSetup()) {
		return
	}
	p := int(float64(len(w.m.v)) * c.Preload)
	for start := 0; start < p; start += c.Batch {
		o := w.insertOp(-1, "load insert", seq(start, min(start+c.Batch, p)), false)
		if !w.exec(o) {
			return
		}
	}
}

func seq(from, to int) []int {
	out := make([]int, 0, to-from)
	for i := from; i < to; i++ {
		out = append(out, i)
	}
	return out
}

func (w *worker) hotSetup() op {
	s := w.wl.s
	docs := bson.A{}
	for h := range s.c.Hot {
		docs = append(docs, s.doc(s.c.Keys+h, hotV(h), 0))
	}
	return op{kind: -1, name: "hot documents insert", check: func(r bson.Raw) string {
		return checkWrite(r, writeWant{n: s.c.Hot, nModified: -1})
	}, apply: func() {}, cmd: bson.D{{Key: "insert", Value: s.c.Coll}, {Key: "documents", Value: docs}, {Key: "ordered", Value: false}}}
}

// next draws the next mixed operation.
func (w *worker) next() op {
	c := w.wl.s.c
	total := 0
	for _, wt := range c.Mix {
		total += wt
	}
	r := w.rng.IntN(total)
	kind := 0
	for r >= c.Mix[kind] {
		r -= c.Mix[kind]
		kind++
	}
	name := kindNames[kind]
	switch kind {
	case opFind:
		return w.find()
	case opAggregate:
		return w.aggregate()
	case opUpdate:
		return w.updateOp(kind, name, w.keys(1), []bool{false})
	case opReplace:
		return w.updateOp(kind, name, w.keys(1), []bool{true})
	case opInsert:
		return w.insertOp(kind, name, w.keys(1), true)
	case opInsertMany:
		return w.insertOp(kind, name, w.keys(c.Batch), false)
	case opInsertOrdered:
		return w.insertOp(kind, name, w.clusterKeys(), true)
	case opDelete:
		return w.deleteOp(kind, name, w.keys(1))
	case opUpdateBatch:
		js := w.keys(c.Batch)
		replace := make([]bool, len(js))
		for i := range replace {
			replace[i] = w.rng.IntN(2) == 0
		}
		return w.updateOp(kind, name, js, replace)
	case opDeleteBatch:
		return w.deleteOp(kind, name, w.keys(c.Batch))
	}
	return w.incHot()
}

// keys draws n distinct local key indexes.
func (w *worker) keys(n int) []int { return sample(w.rng, len(w.m.v), n) }

// clusterKeys draws up to -batch distinct local key indexes owned by one
// cluster, for an ordered batch, which the shim accepts only if it targets
// a single cluster.
func (w *worker) clusterKeys() []int {
	byCluster := w.wl.s.byCluster[w.id]
	c := w.rng.IntN(len(byCluster))
	for len(byCluster[c]) == 0 {
		c = (c + 1) % len(byCluster)
	}
	list := byCluster[c]
	js := sample(w.rng, len(list), min(w.wl.s.c.Batch, len(list)))
	for i, x := range js {
		js[i] = int(list[x])
	}
	return js
}

// sample draws n distinct integers from [0, m) with Floyd's algorithm.
func sample(rng *rand.Rand, m, n int) []int {
	out := make([]int, 0, n)
	for j := m - n; j < m; j++ {
		t := rng.IntN(j + 1)
		if slices.Contains(out, t) {
			t = j
		}
		out = append(out, t)
	}
	return out
}

func (w *worker) find() op {
	s := w.wl.s
	j := w.rng.IntN(len(w.m.v))
	k := w.key(j)
	proj := w.rng.IntN(2) == 0
	cmd := bson.D{{Key: "find", Value: s.c.Coll}, {Key: "filter", Value: w.filter(k)}}
	if proj {
		cmd = append(cmd, bson.E{Key: "projection", Value: bson.D{{Key: "v", Value: int32(1)}, {Key: "n", Value: int32(1)}}})
	}
	cmd = append(cmd, bson.E{Key: "limit", Value: int64(1)})
	v, n := w.m.v[j], w.m.n[j]
	return op{kind: opFind, name: kindNames[opFind], cmd: cmd, apply: func() {},
		check: func(r bson.Raw) string { return s.checkFind(r, "find", k, v, n, proj) }}
}

// aggregate is the aggregation equivalent of find: a $match on the shard
// key, then a $limit or the projection of v and n.
func (w *worker) aggregate() op {
	s := w.wl.s
	j := w.rng.IntN(len(w.m.v))
	k := w.key(j)
	proj := w.rng.IntN(2) == 0
	next := bson.D{{Key: "$limit", Value: int64(1)}}
	if proj {
		next = bson.D{{Key: "$project", Value: bson.D{{Key: "v", Value: int32(1)}, {Key: "n", Value: int32(1)}}}}
	}
	cmd := bson.D{{Key: "aggregate", Value: s.c.Coll},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: w.filter(k)}}, next}},
		{Key: "cursor", Value: bson.D{}}}
	v, n := w.m.v[j], w.m.n[j]
	return op{kind: opAggregate, name: kindNames[opAggregate], cmd: cmd, apply: func() {},
		check: func(r bson.Raw) string { return s.checkFind(r, "aggregate", k, v, n, proj) }}
}

// insertOp inserts new documents for the local keys js. Existing ones are
// duplicate-key errors; an ordered batch stops at the first.
func (w *worker) insertOp(kind int, name string, js []int, ordered bool) op {
	s := w.wl.s
	docs := make(bson.A, len(js))
	ids := make([]int64, len(js))
	for i, j := range js {
		ids[i] = w.nextID()
		docs[i] = s.doc(w.key(j), ids[i], 0)
	}
	var want writeWant
	var inserted []int
	for i, j := range js {
		if w.m.v[j] != 0 {
			want.dups = append(want.dups, i)
			if ordered {
				break
			}
			continue
		}
		inserted = append(inserted, i)
	}
	want.n, want.nModified = len(inserted), -1
	return op{kind: kind, name: name,
		cmd:   bson.D{{Key: "insert", Value: s.c.Coll}, {Key: "documents", Value: docs}, {Key: "ordered", Value: ordered}},
		check: func(r bson.Raw) string { return checkWrite(r, want) },
		apply: func() {
			for _, i := range inserted {
				w.m.v[js[i]], w.m.n[js[i]] = ids[i], 0
			}
		}}
}

// updateOp updates the local keys js: with replace[i], statement i is a
// replacement upsert, otherwise a $set/$inc update without upsert. A single
// statement is ordered, a batch unordered.
func (w *worker) updateOp(kind int, name string, js []int, replace []bool) op {
	s := w.wl.s
	stmts := bson.A{}
	ids := make([]int64, len(js))
	exists := make([]bool, len(js))
	want := writeWant{}
	for i, j := range js {
		k := w.key(j)
		ids[i], exists[i] = w.nextID(), w.m.v[j] != 0
		st := bson.D{{Key: "q", Value: w.filter(k)}}
		if replace[i] {
			st = append(st, bson.E{Key: "u", Value: s.doc(k, ids[i], 0)}, bson.E{Key: "upsert", Value: true})
			want.n++
			if !exists[i] {
				want.upserted = append(want.upserted, upsert{index: i, id: keyValue(k)})
			}
		} else {
			st = append(st, bson.E{Key: "u", Value: bson.D{
				{Key: "$set", Value: bson.D{{Key: "v", Value: ids[i]}, {Key: "f", Value: s.f(ids[i])}}},
				{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(1)}}}}})
		}
		if exists[i] {
			want.nModified++
			if !replace[i] {
				want.n++
			}
		}
		stmts = append(stmts, st)
	}
	return op{kind: kind, name: name,
		cmd:   bson.D{{Key: "update", Value: s.c.Coll}, {Key: "updates", Value: stmts}, {Key: "ordered", Value: len(js) == 1}},
		check: func(r bson.Raw) string { return checkWrite(r, want) },
		apply: func() {
			for i, j := range js {
				switch {
				case replace[i]:
					w.m.v[j], w.m.n[j] = ids[i], 0
				case exists[i]:
					w.m.v[j], w.m.n[j] = ids[i], w.m.n[j]+1
				}
			}
		}}
}

// deleteOp deletes the documents of the local keys js. A single statement is
// ordered, a batch unordered.
func (w *worker) deleteOp(kind int, name string, js []int) op {
	s := w.wl.s
	stmts := bson.A{}
	want := writeWant{nModified: -1}
	for _, j := range js {
		stmts = append(stmts, bson.D{{Key: "q", Value: w.filter(w.key(j))}, {Key: "limit", Value: int32(1)}})
		if w.m.v[j] != 0 {
			want.n++
		}
	}
	return op{kind: kind, name: name,
		cmd:   bson.D{{Key: "delete", Value: s.c.Coll}, {Key: "deletes", Value: stmts}, {Key: "ordered", Value: len(js) == 1}},
		check: func(r bson.Raw) string { return checkWrite(r, want) },
		apply: func() {
			for _, j := range js {
				w.m.v[j], w.m.n[j] = 0, 0
			}
		}}
}

// incHot increments a hot document that every worker increments.
func (w *worker) incHot() op {
	s := w.wl.s
	h := w.rng.IntN(s.c.Hot)
	delta := int64(w.rng.IntN(100) + 1)
	cmd := bson.D{{Key: "update", Value: s.c.Coll}, {Key: "updates", Value: bson.A{bson.D{
		{Key: "q", Value: w.filter(s.c.Keys + h)},
		{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: delta}}}}}}}}}
	return op{kind: opIncHot, name: kindNames[opIncHot], cmd: cmd,
		check: func(r bson.Raw) string { return checkWrite(r, writeWant{n: 1, nModified: 1}) },
		apply: func() { w.wl.hot[h].Add(delta) }}
}
