//go:build linux

package userfaultfd

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// ExternalCell is one counter cell as an external handler reports it on its
// stats request: how many times, how many bytes, how long in total, and a
// histogram of the time in power-of-two microsecond buckets (entry i counts
// samples with 2^(i-1) <= us < 2^i, entry 0 those under 1 us).
type ExternalCell struct {
	Count int64   `json:"count"`
	Bytes int64   `json:"bytes"`
	Nanos int64   `json:"nanos"`
	Hist  []int64 `json:"hist"`
}

// maxExternalBucket is the highest histogram bucket a duration is computed
// for: its bound, 2^40 microseconds, is about 12 days. The histogram's
// length is the handler's word; a bucket past this one is read as this
// one, so a long histogram cannot overflow a duration.
const maxExternalBucket = 40

// maxExternalDuration is the top bucket's bound: the longest sample a
// reading is replayed with.
const maxExternalDuration = time.Duration(1<<maxExternalBucket) * time.Microsecond

// maxBound is the upper bound of the cell's highest populated bucket, zero
// for an empty histogram: bucket i holds samples under 2^i microseconds.
func (c ExternalCell) maxBound() time.Duration {
	for i, n := range slices.Backward(c.Hist) {
		if n > 0 {
			return time.Duration(1<<uint(min(i, maxExternalBucket))) * time.Microsecond
		}
	}

	return 0
}

// ExternalCounters is the cumulative counter set of an external handler,
// keyed like this package's metric labels: Serve by page class then result,
// WP by outcome, Prefault by result. Cells the handler never touched are
// absent.
type ExternalCounters struct {
	Serve    map[string]map[string]ExternalCell `json:"serve"`
	WP       map[string]ExternalCell            `json:"wp"`
	Prefault map[string]ExternalCell            `json:"prefault"`
}

func subCell(cur, prev ExternalCell) ExternalCell {
	d := ExternalCell{
		Count: cur.Count - prev.Count,
		Bytes: cur.Bytes - prev.Bytes,
		Nanos: cur.Nanos - prev.Nanos,
		Hist:  make([]int64, len(cur.Hist)),
	}
	for i, n := range cur.Hist {
		d.Hist[i] = n
		if i < len(prev.Hist) {
			d.Hist[i] -= prev.Hist[i]
		}
	}

	return d
}

func subCells(cur, prev map[string]ExternalCell) map[string]ExternalCell {
	out := make(map[string]ExternalCell, len(cur))
	for k, c := range cur {
		out[k] = subCell(c, prev[k])
	}

	return out
}

// Sub returns what happened between an earlier reading and this one. A cell
// missing from the earlier reading counts as zero there.
func (c ExternalCounters) Sub(prev ExternalCounters) ExternalCounters {
	d := ExternalCounters{
		Serve:    make(map[string]map[string]ExternalCell, len(c.Serve)),
		WP:       subCells(c.WP, prev.WP),
		Prefault: subCells(c.Prefault, prev.Prefault),
	}
	for class, results := range c.Serve {
		d.Serve[class] = subCells(results, prev.Serve[class])
	}

	return d
}

// Snapshot folds the counters into the cumulative view ServeStats returns
// for the in-process handler, with the same rules: a resolved fault is one
// that was installed or found present, bytes count installs only, and the
// source subset is what was pulled from the source. MaxServe is the upper
// bound of the highest populated histogram bucket, since the handler keeps
// no exact maximum: within a factor of two of the longest serve.
func (c ExternalCounters) Snapshot() ServeSnapshot {
	var s ServeSnapshot
	for class, results := range c.Serve {
		for result, cell := range results {
			switch result {
			case resultNames[faultResultInstalled], resultNames[faultResultPresent]:
				s.Pages += cell.Count
				s.Bytes += cell.Bytes
				s.ServeTime += time.Duration(cell.Nanos)
				s.MaxServe = max(s.MaxServe, cell.maxBound())
				if class == "new" && result == resultNames[faultResultInstalled] {
					s.SourcePages += cell.Count
					s.SourceServeTime += time.Duration(cell.Nanos)
				}
			case resultNames[faultResultDeferred]:
				s.Deferred += cell.Count
			case resultNames[faultResultDeduped]:
				s.Deduped += cell.Count
			}
		}
	}
	// As the in-process counter: a fault resolved by a copy counts too.
	s.WPFaults = c.WP["resolved"].Count + c.WP["resolved_cow"].Count
	s.WPDeferred = c.WP["deferred"].Count

	return s
}

var externalClasses = map[string]pageClass{
	"new":      pageClassNew,
	"zero":     pageClassZero,
	"resident": pageClassResident,
}

// externalWPOutcomes are the write-protect outcomes a handler may report,
// by the label the in-process handler records them under: every outcome
// this package knows, so a cell is never dropped for a label it has.
var externalWPOutcomes = map[string]wpResolveOutcome{
	"resolved":      wpResolveOK,
	"resolved_cow":  wpResolveOKCoW,
	"deferred":      wpResolveDeferred,
	"closed":        wpResolveClosed,
	"error":         wpResolveError,
	"stale_removed": wpResolveStale,
}

func externalResult(name string) (faultResult, bool) {
	for r, n := range resultNames {
		if n == name {
			return faultResult(r), true
		}
	}

	return 0, false
}

// bucketMidpoint is the representative sample of histogram bucket i: the
// geometric middle of [2^(i-1), 2^i) microseconds, within a factor of
// sqrt(2) of every sample the bucket holds; bucket 0 stands for under 1 us.
func bucketMidpoint(i int) time.Duration {
	if i <= 0 {
		return 0
	}
	i = min(i, maxExternalBucket)

	return time.Duration(math.Ldexp(math.Sqrt2, i-1) * float64(time.Microsecond))
}

// RecordExternal replays a delta of an external handler's counters under
// this package's serve, prefault and write-protect instruments, tagged as
// the in-process handler would tag its own faults. Each histogram bucket is
// replayed as that many samples at the bucket's midpoint, so the recorded
// distribution is the handler's to within a factor of 1.4 per sample. A
// deduped fault, like the in-process drop path, adds a count and no
// latency.
func RecordExternal(ctx context.Context, mode BalloonMode, generation uint64, d ExternalCounters) {
	gen := bucketForGeneration(generation)
	// One budget for the whole reading: the handler picks the names of its
	// cells as well as their counts, so a bound per cell would still let a
	// reading with many cells keep this goroutine busy.
	budget := int64(maxReplaySamples)
	if mode >= numBalloonMode {
		mode = BalloonModeUnknown
	}
	for className, results := range d.Serve {
		class, ok := externalClasses[className]
		if !ok {
			class = pageClassUnknown
		}
		for resultName, cell := range results {
			result, ok := externalResult(resultName)
			if !ok || cell.Count <= 0 {
				continue
			}
			attrs := serveAttrs[handlerExternal][mode][gen][class][result]
			if result == faultResultDeduped {
				serveCount.Add(ctx, cell.Count, attrs)

				continue
			}
			replay(ctx, cell, &budget, func(took time.Duration, bytes int64) {
				serveTimer.Record(ctx, took, bytes, attrs)
			})
		}
	}
	for resultName, cell := range d.Prefault {
		result, ok := externalResult(resultName)
		if !ok || cell.Count <= 0 {
			continue
		}
		attrs := prefaultAttrs[handlerExternal][gen][result]
		replay(ctx, cell, &budget, func(took time.Duration, bytes int64) {
			prefaultTimer.Record(ctx, took, bytes, attrs)
		})
	}
	for outcomeName, cell := range d.WP {
		outcome, ok := externalWPOutcomes[outcomeName]
		if !ok || cell.Count <= 0 {
			continue
		}
		attrs := wpResolveAttrs[handlerExternal][mode][gen][outcome]
		replay(ctx, cell, &budget, func(took time.Duration, _ int64) {
			wpResolveDuration.Record(ctx, took.Microseconds(), attrs)
			wpResolveCount.Add(ctx, 1, attrs)
		})
	}
}

// maxReplaySamples bounds the samples one reading replays, over all its
// cells. The counts and the cells come from another process, and each
// sample is a call into the instruments: a reading must not be able to keep
// this goroutine looping. It is above what a sandbox faults between two
// readings (4 million pages is 16 GiB of 4 KiB faults); a reading that
// claims more is replayed up to the bound and the rest is dropped.
const maxReplaySamples = 1 << 22

// replay calls record once per sample in the cell's histogram, at the
// bucket midpoint, spreading the cell's bytes evenly; samples the histogram
// does not account for (it never lags the count, but a reading could) are
// replayed at the mean. The cell is the handler's word: its count is cut to
// what is left of the reading's budget, which it is taken from, and a
// negative bucket, byte total or duration, which a later reading smaller
// than an earlier one produces, counts as zero.
func replay(ctx context.Context, cell ExternalCell, budget *int64, record func(took time.Duration, bytes int64)) {
	_ = ctx
	// A sample is one page: at most a huge page's bytes, and at most the
	// top bucket's time, whatever totals the cell claims.
	perSample := min(max(cell.Bytes, 0)/max(cell.Count, 1), header.HugepageSize)
	remaining := max(min(cell.Count, *budget), 0)
	*budget -= remaining
	for i, n := range cell.Hist {
		n = min(max(n, 0), remaining)
		for range n {
			record(bucketMidpoint(i), perSample)
		}
		remaining -= n
	}
	if remaining > 0 {
		mean := min(time.Duration(max(cell.Nanos, 0)/max(cell.Count, 1)), maxExternalDuration)
		for range remaining {
			record(mean, perSample)
		}
	}
}
