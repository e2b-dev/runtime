//go:build linux

package smoketest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/artifact"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/config"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// The environment of TestKernelCandidate. The first variable names the
// candidate and is what turns the test on.
const (
	// envCandidateFile is the path of the kernel image under test.
	envCandidateFile = "KERNEL_CANDIDATE_FILE"
	// envCandidateName is the name the candidate is installed and built under.
	envCandidateName = "KERNEL_CANDIDATE_NAME"
	// envCandidateVersion is the version the candidate was built from, such
	// as 6.1.193 or 6.1.193-android17. Empty when the candidate is a kernel
	// that was published before, whose name already says what it is.
	envCandidateVersion = "KERNEL_CANDIDATE_VERSION"
	// envBaselineFile and envBaselineName give the kernel the candidate's
	// figures are compared with. Both empty for a run without one.
	envBaselineFile = "KERNEL_BASELINE_FILE"
	envBaselineName = "KERNEL_BASELINE_NAME"
	// envResultFile is where the result is written.
	envResultFile = "KERNEL_SMOKE_RESULT"
)

const (
	kernelTemplateID = "kernel-candidate"
	kernelMemoryMB   = 512

	// kernelPairs is how many pairs of samples a run takes. Thirty put the
	// medians of two runs of one kernel under one percent apart. The count
	// is fixed and the run keeps no time limit of its own: a limit that cut
	// a sample short would fail a kernel that boots.
	kernelPairs = 30
)

// kernelPrerequisites is how TestKernelCandidate takes a missing prerequisite:
// once a candidate is named, a skip would read as a kernel that booted.
const kernelPrerequisites = failWhenMissing

// kernelMarker starts every line of a build's log that carries an item for
// the test: the marker, a space, then key=value.
const kernelMarker = "KERNEL-SMOKE"

// kernelStep is the build step every sample runs, as root. It prints what the
// guest says about its kernel and its boot, one marked line per item, and
// exits zero whatever its commands returned: a step that fails fails the
// build, and a missing item is for the reader of the result to count.
//
// The marker reaches echo through a variable, so the text of the step, which
// the build also logs, holds no marked line.
const kernelStep = `p=` + kernelMarker + `
echo "$p version=$(cat /proc/version)"
echo "$p boot_id=$(cat /proc/sys/kernel/random/boot_id)"
echo "$p analyze=$(systemd-analyze time 2>&1 | head -n1)"
grep -E '^(MemTotal|MemAvailable|Slab|KernelStack|PageTables):' /proc/meminfo | while read -r key value unit; do echo "$p mem_${key%:}=$value"; done
exit 0`

const (
	sideCandidate = "candidate"
	sideBaseline  = "baseline"
)

// What became of a sample. Only outcomeOK lets a sample count.
const (
	outcomeOK = "ok"
	// The build returned an error.
	outcomeBuildFailed = "build_failed"
	// The build was cancelled at its own timeout.
	outcomeBuildTimeout = "build_timeout"
	// The build's log carries no kernel banner.
	outcomeNoBanner = "no_banner"
	// The guest printed a banner the kernel file does not hold.
	outcomeOtherBanner = "other_banner"
	// The guest's release is not of the version the candidate was built from.
	outcomeOtherRelease = "other_release"
	// The guest printed its banner and no boot id: not shown to be a boot of its own.
	outcomeNoBootID = "no_boot_id"
	// The guest printed the boot id of an earlier sample: not a boot of its own.
	outcomeRepeatedBootID = "repeated_boot_id"
)

// kernelResult is the file a run leaves behind. It holds what was observed
// and derives nothing: medians, differences and the rendered report are the
// reader's.
type kernelResult struct {
	Candidate   kernelImage  `json:"candidate"`
	Baseline    *kernelImage `json:"baseline,omitempty"`
	Firecracker string       `json:"firecracker"`
	MemoryMB    int64        `json:"memory_mb"`

	// Failure says what stopped the run outside a sample.
	Failure string `json:"failure,omitempty"`
	// BaselineDropped says why a baseline that was named was not sampled.
	BaselineDropped string `json:"baseline_dropped,omitempty"`

	Samples []kernelSample `json:"samples"`
	// Resume is the resume and freeze probe after the first candidate sample.
	Resume *resumeOutcome `json:"resume,omitempty"`

	SamplingSeconds float64 `json:"sampling_seconds"`
	Seconds         float64 `json:"seconds"`
}

type kernelImage struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
	Bytes   int64  `json:"bytes"`
	// Banners are the "Linux version" lines the file holds.
	Banners []string `json:"banners"`
}

type kernelSample struct {
	Side    string  `json:"side"`
	Pair    int     `json:"pair"`
	Outcome string  `json:"outcome"`
	Error   string  `json:"error,omitempty"`
	Seconds float64 `json:"seconds"`
	// Items are the marked lines of the build's log, as the guest printed them.
	Items map[string]string `json:"items,omitempty"`
}

type resumeOutcome struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

// red is the gate: the reason the run fails, or "" when it passes. Only the
// candidate can fail a run. A run passes when at least one candidate sample
// ran, every candidate sample counts, and the resume after the first one
// worked; nothing the baseline does and no figure changes that.
func (r *kernelResult) red() string {
	if r.Failure != "" {
		return r.Failure
	}

	ran := 0
	for _, s := range r.Samples {
		if s.Side != sideCandidate {
			continue
		}
		if s.Outcome != outcomeOK {
			return fmt.Sprintf("candidate sample %d: %s: %s", s.Pair, s.Outcome, s.Error)
		}
		ran++
	}

	switch {
	case ran == 0:
		return "no candidate sample ran"
	case r.Resume == nil:
		return "the resume after the first candidate sample did not run"
	case !r.Resume.OK:
		return "the resume after the first candidate sample failed: " + r.Resume.Error
	}

	return ""
}

// settle makes the file agree with a test that failed for a reason no sample
// records: a reader of the file alone must not take such a run for a pass.
func (r *kernelResult) settle(testFailed bool) {
	switch {
	case !testFailed || r.Failure != "":
	case len(r.Samples) == 0:
		r.Failure = "the run stopped before its first sample; the test log says why"
	case r.red() == "":
		r.Failure = "the test failed outside its samples; the test log says why"
	}
}

// runUnfinished is the failure every write of the file but the last carries.
// A test that is killed mid-run leaves the file of its last sample, and that
// file must not read as a run that passed on the samples it holds.
const runUnfinished = "the run did not finish: the test ended before it took its samples"

// writeUnfinishedKernelResult writes the run as it stands after a sample.
func writeUnfinishedKernelResult(path string, r *kernelResult) error {
	unfinished := *r
	unfinished.Failure = runUnfinished

	return writeKernelResult(path, &unfinished)
}

func writeKernelResult(path string, r *kernelResult) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}

	// Renamed into place: a reader never sees half a file.
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o644); err != nil {
		return err
	}

	return os.Rename(tmp, path)
}

// kernelBanners returns the "Linux version ..." lines a kernel image holds. An
// x86_64 image holds two: the banner the running kernel prints in
// /proc/version, and a shorter form without the build number and date.
func kernelBanners(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	needle := []byte("Linux version ")

	var banners []string
	for {
		i := bytes.Index(data, needle)
		if i < 0 {
			break
		}
		data = data[i:]

		end := bytes.IndexAny(data, "\x00\n")
		if end < 0 {
			end = len(data)
		}
		if banner := strings.TrimSpace(string(data[:end])); !slices.Contains(banners, banner) {
			banners = append(banners, banner)
		}
		data = data[end:]
	}

	if len(banners) == 0 {
		return nil, fmt.Errorf("no kernel banner found in %s", path)
	}

	return banners, nil
}

func loadKernelImage(path, name, version string) (*kernelImage, error) {
	if name == "" {
		return nil, fmt.Errorf("no name given for the kernel at %s", path)
	}

	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}

	banners, err := kernelBanners(path)
	if err != nil {
		return nil, err
	}

	return &kernelImage{Name: name, Version: version, Bytes: info.Size(), Banners: banners}, nil
}

// releaseIsOf reports whether a banner's release, its third word, is of the
// version a kernel was built from: 6.1.193+ is of 6.1.193 and of the flavour
// 6.1.193-android17, and not of 6.1.19.
func releaseIsOf(banner, version string) bool {
	fields := strings.Fields(banner)
	if len(fields) < 3 {
		return false
	}

	upstream, _, _ := strings.Cut(version, "-")
	rest, found := strings.CutPrefix(fields[2], upstream)

	return found && (rest == "" || !strings.ContainsRune("0123456789.", rune(rest[0])))
}

// markedItems collects the key=value pairs of the marked lines in a build's log.
func markedItems(lines []string) map[string]string {
	items := map[string]string{}

	for _, line := range lines {
		_, marked, found := strings.Cut(line, kernelMarker+" ")
		if !found {
			continue
		}
		if key, value, ok := strings.Cut(marked, "="); ok {
			items[key] = strings.TrimSpace(value)
		}
	}

	return items
}

// kernelSampler takes the samples of a run. The build, the resume and the
// clock are its caller's, so the rules of a run can be driven without a guest.
type kernelSampler struct {
	candidate *kernelImage
	baseline  *kernelImage // nil: the candidate runs alone

	// build runs one forced template build on the named kernel and returns
	// the lines of its log.
	build func(ctx context.Context, kernel string) ([]string, error)
	// resume resumes the template the last build wrote and probes it. It
	// returns what failed, or "".
	resume func(ctx context.Context) string
	now    func() time.Time
	// took is called after every sample and after the resume, with the run
	// so far. It may be nil.
	took func(r *kernelResult)

	pairs        int
	buildTimeout time.Duration
}

// run samples in the order candidate, baseline, candidate, baseline, and
// applies the gate as it goes: a candidate sample that does not count, or a
// failed resume after the first one, ends the run. Nothing the baseline does
// ends it: after a baseline sample that does not count, the rest of the run
// takes candidate samples alone.
func (s *kernelSampler) run(ctx context.Context, r *kernelResult) {
	start := s.now()
	defer func() { r.SamplingSeconds = s.now().Sub(start).Seconds() }()
	took := func() {
		r.SamplingSeconds = s.now().Sub(start).Seconds()
		if s.took != nil {
			s.took(r)
		}
	}

	firstSampleByBootID := map[string]string{}
	baseline := s.baseline

	for pair := 1; pair <= s.pairs; pair++ {
		c := s.sample(ctx, sideCandidate, pair, s.candidate, firstSampleByBootID)
		r.Samples = append(r.Samples, c)
		took()
		if c.Outcome != outcomeOK {
			return
		}

		// Once a run: the pause and resume do not vary with the sample.
		if pair == 1 {
			failed := s.resume(ctx)
			r.Resume = &resumeOutcome{OK: failed == "", Error: failed}
			took()
			if failed != "" {
				return
			}
		}

		if baseline == nil {
			continue
		}

		b := s.sample(ctx, sideBaseline, pair, baseline, firstSampleByBootID)
		r.Samples = append(r.Samples, b)
		took()
		if b.Outcome != outcomeOK {
			// The baseline's first sample that does not count is its last:
			// one that fails slowly in every pair would outlast the time
			// the run has, and cost a candidate that boots its report.
			baseline = nil
		}
	}
}

func (s *kernelSampler) sample(ctx context.Context, side string, pair int, kernel *kernelImage, firstSampleByBootID map[string]string) kernelSample {
	started := s.now()

	buildCtx, cancel := context.WithTimeout(ctx, s.buildTimeout)
	lines, err := s.build(buildCtx, kernel.Name)
	cancel()

	ended := s.now()
	result := kernelSample{
		Side:    side,
		Pair:    pair,
		Outcome: outcomeOK,
		Seconds: ended.Sub(started).Seconds(),
		Items:   markedItems(lines),
	}
	fail := func(outcome, format string, args ...any) kernelSample {
		result.Outcome = outcome
		result.Error = fmt.Sprintf(format, args...)

		return result
	}

	switch {
	case err != nil && ended.Sub(started) >= s.buildTimeout:
		return fail(outcomeBuildTimeout, "the build ran into its timeout of %s: %v", s.buildTimeout, err)
	case err != nil:
		return fail(outcomeBuildFailed, "%v", err)
	}

	banner := result.Items["version"]
	switch {
	case banner == "":
		return fail(outcomeNoBanner, "the build log carries no kernel banner")
	case !slices.Contains(kernel.Banners, banner):
		return fail(outcomeOtherBanner, "the guest printed %q, which %s does not hold", banner, kernel.Name)
	case kernel.Version != "" && !releaseIsOf(banner, kernel.Version):
		return fail(outcomeOtherRelease, "the guest printed %q, which is not a build of %s", banner, kernel.Version)
	}

	id := result.Items["boot_id"]
	if id == "" {
		return fail(outcomeNoBootID, "the build log carries no boot id")
	}
	if first, repeated := firstSampleByBootID[id]; repeated {
		return fail(outcomeRepeatedBootID, "boot id %s was printed by %s before", id, first)
	}
	firstSampleByBootID[id] = fmt.Sprintf("%s sample %d", side, pair)

	return result
}

// TestKernelCandidate boots one guest kernel the way a sandbox's kernel is
// booted: through template builds on the default Firecracker version, with one
// resume of a built template. It runs only when the environment names the
// kernel, and then every reason for which the smoke test would skip is a
// failure: a skip would read as a kernel that booted.
//
// It takes samples, each one forced template build, alternating between the
// candidate and a baseline kernel when one is given, and writes what every
// guest printed to a result file. It fails when a candidate sample fails, its
// guest does not print the candidate's own banner, or the resume fails. The
// baseline and the figures never fail it.
func TestKernelCandidate(t *testing.T) { //nolint:paralleltest // boots one guest at a time on host state the smoke test shares
	in, named := kernelCandidateFromEnv(os.Getenv)
	if !named {
		t.Skipf("%s names no candidate kernel", envCandidateFile)
	}

	started := time.Now()
	fcVersion := featureflags.DefaultFirecrackerVersion
	result := &kernelResult{
		Candidate:   kernelImage{Name: in.candidateName, Version: in.candidateVersion},
		Firecracker: fcVersion,
		MemoryMB:    kernelMemoryMB,
		Samples:     []kernelSample{},
	}

	if in.resultFile == "" {
		require.Fail(t, envResultFile+" names no result file")
	}

	// Written after every sample, as a run that has not finished, so that a
	// test that is killed leaves the samples it took; and on every way out, a
	// failed assertion included, so that the reader of the result is never
	// left with the file of an earlier run. The last write is registered
	// first, so it runs after every other cleanup and the file knows of a
	// failure in any of them.
	t.Cleanup(func() {
		result.Seconds = time.Since(started).Seconds()
		result.settle(t.Failed())
		assert.NoError(t, writeKernelResult(in.resultFile, result), "writing the result file")
	})

	stop := func(format string, args ...any) {
		result.Failure = fmt.Sprintf(format, args...)
		require.Fail(t, result.Failure)
	}

	candidate, err := loadKernelImage(in.candidateFile, in.candidateName, in.candidateVersion)
	if err != nil {
		stop("the candidate kernel cannot be used: %v", err)
	}
	result.Candidate = *candidate

	var baseline *kernelImage
	switch {
	case in.baselineFile == "":
	case in.baselineName == in.candidateName:
		result.BaselineDropped = "it has the candidate's name"
	default:
		baseline, err = loadKernelImage(in.baselineFile, in.baselineName, "")
		if err != nil {
			result.BaselineDropped = err.Error()
		}
	}
	result.Baseline = baseline

	checkPrerequisites(t, kernelPrerequisites)

	dataDir := t.TempDir()
	envdPath := findOrBuildEnvd(t, kernelPrerequisites)

	setupLocalDirs(t, dataDir)
	setupEnvVars(t, dataDir, envdPath)

	// The kernels directory is new and holds these files only, so a build
	// cannot pick up another kernel of the candidate's version.
	if err := installKernel(dataDir, candidate.Name, in.candidateFile); err != nil {
		stop("the candidate kernel cannot be installed: %v", err)
	}
	if baseline != nil {
		// Like every failure of the baseline, one to install it costs the
		// comparison and not the run.
		if err := installKernel(dataDir, baseline.Name, in.baselineFile); err != nil {
			result.BaselineDropped = err.Error()
			result.Baseline, baseline = nil, nil
		}
	}
	downloadFC(t, dataDir, fcVersion)

	ctx := t.Context()

	baseImage := prepareSmokeImage(t, ctx)
	infra := newTestInfra(t, ctx)
	defer infra.close(ctx)

	var lastBuildID string
	sampler := &kernelSampler{
		candidate: candidate,
		baseline:  baseline,
		build: func(ctx context.Context, kernel string) ([]string, error) {
			lastBuildID = uuid.NewString()

			return buildOnKernel(t, ctx, infra, lastBuildID, kernel, fcVersion, baseImage)
		},
		resume: func(ctx context.Context) string {
			observed := &observedTB{forward: true}
			ran := false
			//nolint:paralleltest // one guest at a time
			passed := t.Run("resume", func(t *testing.T) {
				ran = true
				observed.TB = t
				resumeBuiltTemplate(observed, ctx, infra, lastBuildID, kernelTemplateID, fcVersion)
			})
			switch {
			case !ran:
				// t.Run reports a subtest that -run or -skip filtered out as passed.
				return "the resume was filtered out and did not run"
			case passed:
				return ""
			}

			return firstNonEmpty(observed.said(), "the resume failed; the test log says why")
		},
		now: time.Now,
		took: func(r *kernelResult) {
			r.Seconds = time.Since(started).Seconds()
			if err := writeUnfinishedKernelResult(in.resultFile, r); err != nil {
				t.Logf("writing the result file after a sample: %v", err)
			}
		},
		pairs:        kernelPairs,
		buildTimeout: smokeBuildTimeout,
	}
	sampler.run(ctx, result)

	for _, s := range result.Samples {
		t.Logf("%s sample %d: %s in %.1fs %s", s.Side, s.Pair, s.Outcome, s.Seconds, s.Error)
	}

	if reason := result.red(); reason != "" {
		require.Fail(t, "the candidate kernel failed", reason)
	}
}

type kernelCandidateInputs struct {
	candidateFile, candidateName, candidateVersion string
	baselineFile, baselineName                     string
	resultFile                                     string
}

// kernelCandidateFromEnv reads the test's inputs. It reports whether a
// candidate is named, which is what decides between a skip and a run in which
// nothing may skip.
func kernelCandidateFromEnv(getenv func(string) string) (kernelCandidateInputs, bool) {
	in := kernelCandidateInputs{
		candidateFile:    getenv(envCandidateFile),
		candidateName:    getenv(envCandidateName),
		candidateVersion: getenv(envCandidateVersion),
		baselineFile:     getenv(envBaselineFile),
		baselineName:     getenv(envBaselineName),
		resultFile:       getenv(envResultFile),
	}

	return in, in.candidateFile != ""
}

func installKernel(dataDir, name, file string) error {
	dst := filepath.Join(dataDir, "kernels", name, utils.TargetArch(), artifact.KernelFileName)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return fmt.Errorf("installing kernel %s: %w", name, err)
	}

	src, err := os.Open(file)
	if err != nil {
		return fmt.Errorf("installing kernel %s: %w", name, err)
	}
	defer src.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644)
	if err != nil {
		return fmt.Errorf("installing kernel %s: %w", name, err)
	}

	if _, err := io.Copy(out, src); err != nil {
		out.Close()

		return fmt.Errorf("installing kernel %s: %w", name, err)
	}
	if err := out.Close(); err != nil {
		return fmt.Errorf("installing kernel %s: %w", name, err)
	}

	return nil
}

// buildOnKernel is one sample: a template build that rebuilds every layer,
// with the one step that prints the guest's items into the build's log.
func buildOnKernel(t *testing.T, ctx context.Context, infra *testInfra, buildID, kernel, fcVersion, baseImage string) ([]string, error) {
	t.Helper()

	core, logs := observer.New(zapcore.DebugLevel)
	force := true
	_, err := infra.builder.Build(
		ctx,
		storage.Paths{BuildID: buildID},
		config.TemplateConfig{
			Version:            templates.TemplateV2LatestVersion,
			TemplateID:         kernelTemplateID,
			Force:              &force,
			VCpuCount:          2,
			MemoryMB:           kernelMemoryMB,
			DiskSizeMB:         512,
			FreeDiskSizeMB:     512,
			HugePages:          true,
			KernelVersion:      kernel,
			FirecrackerVersion: fcVersion,
			FromImage:          baseImage,
			Steps: []*templatemanager.TemplateStep{
				{Type: "RUN", Args: []string{kernelStep, "root"}, Force: &force},
			},
		},
		core,
	)

	lines := make([]string, 0, logs.Len())
	for _, entry := range logs.All() {
		lines = append(lines, entry.Message)
	}

	if err != nil {
		t.Logf("build %s on %s failed: %v", buildID, kernel, err)
		for _, line := range lines {
			t.Logf("  build log: %s", line)
		}
	}

	return lines, err
}

// observedTB stands in for a test where a helper's verdict has to be read
// rather than taken: it records what the helper reported. With forward set it
// passes everything on to the test it wraps; without, it keeps the failure or
// the skip to itself and only ends the calling goroutine, as a test would.
type observedTB struct {
	testing.TB

	forward bool

	mu      sync.Mutex
	failed  bool
	skipped bool
	errors  []string
}

func (o *observedTB) Helper() { o.TB.Helper() }

func (o *observedTB) Logf(format string, args ...any) {
	if o.forward {
		o.TB.Helper()
		o.TB.Logf(format, args...)
	}
}

func (o *observedTB) Errorf(format string, args ...any) {
	o.mu.Lock()
	o.failed = true
	o.errors = append(o.errors, strings.TrimSpace(fmt.Sprintf(format, args...)))
	o.mu.Unlock()

	if o.forward {
		o.TB.Helper()
		o.TB.Errorf(format, args...) //nolint:forbidigo // passes on what the helper reported
	}
}

func (o *observedTB) FailNow() {
	o.mu.Lock()
	o.failed = true
	o.mu.Unlock()

	if o.forward {
		o.TB.FailNow() //nolint:forbidigo // passes on what the helper reported
	}
	runtime.Goexit()
}

func (o *observedTB) Skipf(format string, args ...any) {
	o.mu.Lock()
	o.skipped = true
	o.mu.Unlock()

	if o.forward {
		o.TB.Skipf(format, args...)
	}
	runtime.Goexit()
}

func (o *observedTB) said() string {
	o.mu.Lock()
	defer o.mu.Unlock()

	return strings.Join(o.errors, "\n")
}

// observe runs a helper to its end, or to where it failed or skipped, and
// returns what it did, without touching the test that asks.
func observe(t *testing.T, helper func(o *observedTB)) *observedTB {
	t.Helper()

	observed := &observedTB{TB: t}
	done := make(chan struct{})

	go func() {
		defer close(done)
		helper(observed)
	}()
	<-done

	return observed
}

// --- tests that need no guest ------------------------------------------------

func TestKernelCandidateIsOptIn(t *testing.T) {
	t.Parallel()

	_, named := kernelCandidateFromEnv(func(string) string { return "" })
	assert.False(t, named, "without a candidate in the environment the test skips")

	in, named := kernelCandidateFromEnv(func(key string) string { return "value of " + key })
	assert.True(t, named)
	assert.Equal(t, kernelCandidateInputs{
		candidateFile:    "value of KERNEL_CANDIDATE_FILE",
		candidateName:    "value of KERNEL_CANDIDATE_NAME",
		candidateVersion: "value of KERNEL_CANDIDATE_VERSION",
		baselineFile:     "value of KERNEL_BASELINE_FILE",
		baselineName:     "value of KERNEL_BASELINE_NAME",
		resultFile:       "value of KERNEL_SMOKE_RESULT",
	}, in)
}

// A named candidate turns every skip of the smoke test's prerequisites into a
// failure. The busybox directory is empty here, so whatever else the host has,
// one prerequisite is missing.
func TestPrerequisitesFailOnceACandidateIsNamed(t *testing.T) { //nolint:paralleltest // sets the environment
	t.Setenv("HOST_BUSYBOX_DIR", t.TempDir())

	observed := observe(t, func(o *observedTB) { checkPrerequisites(o, kernelPrerequisites) })

	assert.True(t, observed.failed, "a missing prerequisite fails the test")
	assert.False(t, observed.skipped, "a missing prerequisite does not skip the test")
}

func TestEnvdFailsOnceACandidateIsNamed(t *testing.T) { //nolint:paralleltest // changes directory and sets the environment
	// No envd binary is named and no source tree is above this directory.
	t.Setenv("HOST_ENVD_PATH", "")
	t.Chdir(t.TempDir())

	observed := observe(t, func(o *observedTB) { findOrBuildEnvd(o, kernelPrerequisites) })

	assert.True(t, observed.failed, "a missing envd fails the test")
	assert.False(t, observed.skipped, "a missing envd does not skip the test")
}

const (
	testBanner193      = "Linux version 6.1.193+ (builder@host) (gcc 13.3.0, GNU ld 2.42) #1 SMP PREEMPT_DYNAMIC Tue Dec 15 10:37:33 UTC 2026"
	testBanner193Short = "Linux version 6.1.193+ (builder@host) (gcc 13.3.0, GNU ld 2.42) # SMP PREEMPT_DYNAMIC"
	testBanner192      = "Linux version 6.1.192+ (builder@host) (gcc 13.3.0, GNU ld 2.42) #1 SMP PREEMPT_DYNAMIC Mon Nov 30 08:11:02 UTC 2026"
)

func writeKernelFile(t *testing.T, content string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "vmlinux.bin")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))

	return path
}

func TestKernelBanners(t *testing.T) {
	t.Parallel()

	t.Run("finds both forms a kernel image holds", func(t *testing.T) {
		t.Parallel()

		path := writeKernelFile(t, "\x7fELF\x00\x01"+testBanner193Short+"\x00\xff\xfe"+testBanner193+"\n\x00tail")

		banners, err := kernelBanners(path)

		require.NoError(t, err)
		assert.Equal(t, []string{testBanner193Short, testBanner193}, banners)
	})

	t.Run("an image without a banner cannot be a candidate", func(t *testing.T) {
		t.Parallel()

		_, err := loadKernelImage(writeKernelFile(t, "\x7fELF\x00no banner here"), "vmlinux-6.1.193_pr-0000000", "6.1.193")

		require.ErrorContains(t, err, "no kernel banner")
	})

	t.Run("a missing file cannot be a candidate", func(t *testing.T) {
		t.Parallel()

		_, err := loadKernelImage(filepath.Join(t.TempDir(), "absent"), "vmlinux-6.1.193_pr-0000000", "6.1.193")

		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("a loaded image carries its size and banners", func(t *testing.T) {
		t.Parallel()

		content := testBanner193 + "\x00"
		image, err := loadKernelImage(writeKernelFile(t, content), "vmlinux-6.1.193_pr-0000000", "6.1.193")

		require.NoError(t, err)
		assert.Equal(t, &kernelImage{
			Name:    "vmlinux-6.1.193_pr-0000000",
			Version: "6.1.193",
			Bytes:   int64(len(content)),
			Banners: []string{testBanner193},
		}, image)
	})
}

func TestReleaseIsOf(t *testing.T) {
	t.Parallel()

	assert.True(t, releaseIsOf(testBanner193, "6.1.193"))
	assert.True(t, releaseIsOf(testBanner193, "6.1.193-android17"), "a flavour is built from its upstream version")
	assert.True(t, releaseIsOf("Linux version 6.1.193 (builder@host) #1", "6.1.193"))
	assert.False(t, releaseIsOf(testBanner193, "6.1.19"), "a shorter version is another version")
	assert.False(t, releaseIsOf(testBanner193, "6.1.194"))
	assert.False(t, releaseIsOf("Linux version", "6.1.193"))
}

func TestMarkedItems(t *testing.T) {
	t.Parallel()

	items := markedItems([]string{
		"Running step",
		"[cmd] " + kernelMarker + " version=" + testBanner193,
		kernelMarker + " analyze=Startup finished in 111ms (kernel) + 212ms (userspace) = 324ms ",
		kernelMarker + " mem_MemTotal=484384",
		kernelMarker + " not an item",
		"an unmarked line with key=value",
	})

	assert.Equal(t, map[string]string{
		"version":      testBanner193,
		"analyze":      "Startup finished in 111ms (kernel) + 212ms (userspace) = 324ms",
		"mem_MemTotal": "484384",
	}, items)
}

func TestKernelStepLogsNoMarkedLineOfItsOwn(t *testing.T) {
	t.Parallel()

	// The build logs the step's text. Were a marked line in it, a guest that
	// printed nothing would still seem to have printed one.
	assert.Empty(t, markedItems(strings.Split(kernelStep, "\n")))
	assert.Empty(t, markedItems([]string{kernelStep}))
}

// fakeGuest is what one scripted build does: how long it takes, whether it
// fails, and what its guest prints.
type fakeGuest struct {
	takes  time.Duration
	err    error
	banner string
	// bootID replaces the boot id of the build's own; "-" leaves the line out.
	bootID string
	// analyze replaces the line systemd-analyze printed; "-" leaves it out.
	analyze string
	// kernelMs moves the kernel's boot time away from its usual value.
	kernelMs int
}

func (g fakeGuest) log() []string {
	if g.banner == "" || g.banner == "-" {
		return []string{"Running step", "step finished"}
	}

	analyze := firstNonEmpty(g.analyze, fmt.Sprintf("Startup finished in %dms (kernel) + 212ms (userspace) = %dms", 111+g.kernelMs, 323+g.kernelMs))
	lines := []string{"Running step", "[cmd] " + kernelMarker + " version=" + g.banner}
	if g.bootID != "-" {
		lines = append(lines, "[cmd] "+kernelMarker+" boot_id="+g.bootID)
	}
	if analyze != "-" {
		lines = append(lines, "[cmd] "+kernelMarker+" analyze="+analyze)
	}

	return append(lines,
		"[cmd] "+kernelMarker+" mem_MemTotal=484384",
		"[cmd] "+kernelMarker+" mem_MemAvailable=420672",
		"[cmd] "+kernelMarker+" mem_Slab=24080",
		"[cmd] "+kernelMarker+" mem_KernelStack=1420",
		"[cmd] "+kernelMarker+" mem_PageTables=844",
	)
}

// firstNonEmpty returns the first of its arguments that is not empty.
func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}

	return ""
}

// fakeRun drives the sampler over scripted builds on a clock only the builds
// and the resume move, so that a case's result is the same on every machine.
type fakeRun struct {
	// version is the version the candidate is said to be built from.
	version    string
	noBaseline bool
	// builds are the builds in the order the sampler asks for them. Past the
	// end every build succeeds with a boot id of its own.
	builds []fakeGuest
	// resumeFails is what the resume reports.
	resumeFails string
	// pairs defaults to three.
	pairs int
	// took is the sampler's, called with the run so far.
	took func(r *kernelResult)
}

const (
	fakeBuildTakes  = 10 * time.Second
	fakeResumeTakes = 5 * time.Second
	fakeSetupTakes  = 70 * time.Second
)

func (f fakeRun) run(t *testing.T) *kernelResult {
	t.Helper()

	candidate := &kernelImage{Name: "vmlinux-6.1.193_pr-3fa9c1e", Version: f.version, Bytes: 58_800_000, Banners: []string{testBanner193Short, testBanner193}}
	baseline := &kernelImage{Name: "vmlinux-6.1.192_72ee22d", Bytes: 58_700_000, Banners: []string{testBanner192}}
	banners := map[string]string{candidate.Name: testBanner193, baseline.Name: testBanner192}
	if f.noBaseline {
		baseline = nil
	}

	started := time.Date(2026, 12, 18, 14, 0, 0, 0, time.UTC)
	now := started.Add(fakeSetupTakes)
	built := 0

	result := &kernelResult{
		Candidate:   *candidate,
		Baseline:    baseline,
		Firecracker: "v1.17-0.5.0",
		MemoryMB:    kernelMemoryMB,
		Samples:     []kernelSample{},
	}
	sampler := &kernelSampler{
		candidate: candidate,
		baseline:  baseline,
		build: func(_ context.Context, kernel string) ([]string, error) {
			guest := fakeGuest{}
			if built < len(f.builds) {
				guest = f.builds[built]
			}
			built++

			if guest.err == nil {
				guest.banner = firstNonEmpty(guest.banner, banners[kernel])
			}
			guest.bootID = firstNonEmpty(guest.bootID, fmt.Sprintf("00000000-0000-4000-8000-%012d", built))
			if guest.takes == 0 {
				guest.takes = fakeBuildTakes
			}
			now = now.Add(guest.takes)

			return guest.log(), guest.err
		},
		resume: func(context.Context) string {
			now = now.Add(fakeResumeTakes)

			return f.resumeFails
		},
		now:          func() time.Time { return now },
		took:         f.took,
		pairs:        f.pairs,
		buildTimeout: smokeBuildTimeout,
	}
	if sampler.pairs == 0 {
		sampler.pairs = 3
	}

	sampler.run(t.Context(), result)
	result.Seconds = now.Sub(started).Seconds()

	return result
}

// TestKernelResultOfAKilledRunIsRed holds that the file on disk never reads
// as a pass before the run has finished: whenever the test is killed, the
// file it leaves holds the samples taken and is red.
func TestKernelResultOfAKilledRunIsRed(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "result.json")
	read := func() *kernelResult {
		data, err := os.ReadFile(path)
		require.NoError(t, err)

		var onDisk kernelResult
		require.NoError(t, json.Unmarshal(data, &onDisk))

		return &onDisk
	}

	written := 0
	result := fakeRun{version: "6.1.193", took: func(r *kernelResult) {
		require.NoError(t, writeUnfinishedKernelResult(path, r))
		written++

		onDisk := read()
		assert.Len(t, onDisk.Samples, len(r.Samples))
		assert.Equal(t, runUnfinished, onDisk.red())
		// The run itself is not marked: its own outcome is still to come.
		assert.Empty(t, r.Failure)
	}}.run(t)

	// Three pairs and the resume after the first candidate sample.
	assert.Equal(t, 7, written)

	require.NoError(t, writeKernelResult(path, result))
	assert.Empty(t, read().red())
}

func outcomes(r *kernelResult) []string {
	var all []string
	for _, s := range r.Samples {
		all = append(all, fmt.Sprintf("%s %d %s", s.Side, s.Pair, s.Outcome))
	}

	return all
}

var errFakeBuild = errors.New("waiting for the guest to start: context deadline exceeded")

// TestKernelCandidateGate runs the sampler over one case for each thing a run
// can meet. Each case states its verdict and the samples it expects.
func TestKernelCandidateGate(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		run  fakeRun
		// red is whether the candidate fails the run.
		red bool
		// outcomes are the samples in the order taken. After a baseline
		// sample that does not count there is no further baseline sample.
		outcomes []string
		// resumed is whether the resume after the first candidate sample ran.
		resumed bool
	}{
		{
			name:    "every_sample_ok",
			run:     fakeRun{version: "6.1.193"},
			resumed: true,
			outcomes: []string{
				"candidate 1 ok", "baseline 1 ok",
				"candidate 2 ok", "baseline 2 ok",
				"candidate 3 ok", "baseline 3 ok",
			},
		},
		{
			name:     "published_candidate_without_a_version",
			run:      fakeRun{pairs: 1},
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 ok"},
		},
		{
			name:     "no_baseline",
			run:      fakeRun{version: "6.1.193", noBaseline: true},
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "candidate 2 ok", "candidate 3 ok"},
		},
		{
			name:     "candidate_build_fails",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{}, {}, {err: errFakeBuild}}},
			red:      true,
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 ok", "candidate 2 build_failed"},
		},
		{
			name:     "first_candidate_build_fails",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{err: errFakeBuild}}},
			red:      true,
			outcomes: []string{"candidate 1 build_failed"},
		},
		{
			name:     "candidate_prints_another_banner",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{banner: testBanner192}}},
			red:      true,
			outcomes: []string{"candidate 1 other_banner"},
		},
		{
			name:     "candidate_prints_the_short_banner_of_its_file",
			run:      fakeRun{version: "6.1.193", pairs: 1, builds: []fakeGuest{{banner: testBanner193Short}}},
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 ok"},
		},
		{
			name:     "candidate_prints_no_marked_line",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{}, {}, {banner: "-"}}},
			red:      true,
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 ok", "candidate 2 no_banner"},
		},
		{
			name:     "candidate_is_not_of_the_version_built",
			run:      fakeRun{version: "6.1.194"},
			red:      true,
			outcomes: []string{"candidate 1 other_release"},
		},
		{
			name:     "resume_fails",
			run:      fakeRun{version: "6.1.193", resumeFails: "resume failed for FC v1.17-0.5.0: envd did not answer"},
			red:      true,
			resumed:  true,
			outcomes: []string{"candidate 1 ok"},
		},
		{
			name: "candidate_repeats_a_boot_id",
			run: fakeRun{version: "6.1.193", builds: []fakeGuest{
				{}, {bootID: "11111111-1111-4111-8111-111111111111"}, {bootID: "11111111-1111-4111-8111-111111111111"},
			}},
			red:      true,
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 ok", "candidate 2 repeated_boot_id"},
		},
		{
			name:     "candidate_prints_no_boot_id",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{}, {}, {bootID: "-"}}},
			red:      true,
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 ok", "candidate 2 no_boot_id"},
		},
		{
			name:     "baseline_prints_no_boot_id",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{}, {bootID: "-"}}},
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 no_boot_id", "candidate 2 ok", "candidate 3 ok"},
		},
		{
			name:     "baseline_build_fails",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{}, {err: errFakeBuild}}},
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 build_failed", "candidate 2 ok", "candidate 3 ok"},
		},
		{
			name: "baseline_repeats_a_boot_id",
			run: fakeRun{version: "6.1.193", builds: []fakeGuest{
				{bootID: "11111111-1111-4111-8111-111111111111"}, {bootID: "11111111-1111-4111-8111-111111111111"},
			}},
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 repeated_boot_id", "candidate 2 ok", "candidate 3 ok"},
		},
		{
			name:     "baseline_prints_another_banner",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{}, {banner: testBanner193}}},
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 other_banner", "candidate 2 ok", "candidate 3 ok"},
		},
		{
			name:     "baseline_build_times_out",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{}, {takes: smokeBuildTimeout, err: context.DeadlineExceeded}}},
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 build_timeout", "candidate 2 ok", "candidate 3 ok"},
		},
		{
			name:     "baseline_build_fails_in_a_later_pair",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{}, {}, {}, {err: errFakeBuild}}},
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 ok", "candidate 2 ok", "baseline 2 build_failed", "candidate 3 ok"},
		},
		{
			name: "figures_missing",
			run: fakeRun{version: "6.1.193", builds: []fakeGuest{
				{analyze: "-"}, {analyze: "Bootup is not yet finished (org.freedesktop.systemd1.Manager.FinishTimestampMonotonic=0)."},
			}},
			resumed: true,
			outcomes: []string{
				"candidate 1 ok", "baseline 1 ok",
				"candidate 2 ok", "baseline 2 ok",
				"candidate 3 ok", "baseline 3 ok",
			},
		},
		{
			name: "figures_differ",
			run: fakeRun{version: "6.1.193", builds: []fakeGuest{
				{kernelMs: 900}, {}, {kernelMs: 950}, {}, {kernelMs: 920}, {},
			}},
			resumed: true,
			outcomes: []string{
				"candidate 1 ok", "baseline 1 ok",
				"candidate 2 ok", "baseline 2 ok",
				"candidate 3 ok", "baseline 3 ok",
			},
		},
		{
			name:     "candidate_build_times_out",
			run:      fakeRun{version: "6.1.193", builds: []fakeGuest{{}, {}, {takes: smokeBuildTimeout, err: context.DeadlineExceeded}}},
			red:      true,
			resumed:  true,
			outcomes: []string{"candidate 1 ok", "baseline 1 ok", "candidate 2 build_timeout"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			result := tc.run.run(t)

			assert.Equal(t, tc.outcomes, outcomes(result))
			assert.Equal(t, tc.red, result.red() != "", "verdict: %s", result.red())
			assert.Equal(t, tc.resumed, result.Resume != nil, "resume after the first candidate sample")
		})
	}
}

// TestKernelSamplerTakesItsPairsWhateverTheyTake holds that a run's length
// follows its count of pairs alone: no time of its own ends it or cuts a
// sample.
func TestKernelSamplerTakesItsPairsWhateverTheyTake(t *testing.T) {
	t.Parallel()

	for name, takes := range map[string]time.Duration{
		"on a fast host": time.Second,
		// Thirty pairs of builds that each stop just short of their timeout
		// take close to five hours.
		"on a host too slow to be of use": smokeBuildTimeout - time.Second,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			result := fakeRun{version: "6.1.193", pairs: kernelPairs, builds: slices.Repeat([]fakeGuest{{takes: takes}}, 2*kernelPairs)}.run(t)

			assert.Len(t, result.Samples, 2*kernelPairs)
			assert.Empty(t, result.red())
		})
	}
}

// TestKernelResultOfAFailedTestIsRed holds that the file never reads as a
// pass when the test that wrote it failed.
func TestKernelResultOfAFailedTestIsRed(t *testing.T) {
	t.Parallel()

	t.Run("before the first sample", func(t *testing.T) {
		t.Parallel()

		result := &kernelResult{Samples: []kernelSample{}}
		result.settle(true)

		assert.Contains(t, result.red(), "before its first sample")
	})

	t.Run("after samples that all count", func(t *testing.T) {
		t.Parallel()

		result := fakeRun{version: "6.1.193"}.run(t)
		require.Empty(t, result.red())
		result.settle(true)

		assert.Contains(t, result.red(), "outside its samples")
	})

	t.Run("a failed candidate sample keeps its own reason", func(t *testing.T) {
		t.Parallel()

		result := fakeRun{version: "6.1.193", builds: []fakeGuest{{err: errFakeBuild}}}.run(t)
		reason := result.red()
		result.settle(true)

		assert.Equal(t, reason, result.red())
	})

	t.Run("a test that passed changes nothing", func(t *testing.T) {
		t.Parallel()

		result := fakeRun{version: "6.1.193"}.run(t)
		result.settle(false)

		assert.Empty(t, result.red())
	})
}

// TestInstallKernelReportsWhatItCouldNotDo holds that a kernel that cannot be
// installed is an error for the caller to weigh, since only the candidate's
// stops a run.
func TestInstallKernelReportsWhatItCouldNotDo(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	file := filepath.Join(t.TempDir(), "vmlinux.bin")
	require.NoError(t, os.WriteFile(file, []byte("a kernel"), 0o644))

	require.NoError(t, installKernel(dataDir, "vmlinux-6.1.193_pr-3fa9c1e", file))
	installed, err := os.ReadFile(filepath.Join(dataDir, "kernels", "vmlinux-6.1.193_pr-3fa9c1e", utils.TargetArch(), artifact.KernelFileName))
	require.NoError(t, err)
	assert.Equal(t, "a kernel", string(installed))

	// A name is installed once: a second kernel never replaces the first.
	require.Error(t, installKernel(dataDir, "vmlinux-6.1.193_pr-3fa9c1e", file))
	require.Error(t, installKernel(dataDir, "vmlinux-6.1.192_72ee22d", filepath.Join(t.TempDir(), "absent")))
}

func TestKernelResultFileReplacesAnEarlierOne(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "result.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"samples": "of an earlier run"}`), 0o644))

	require.NoError(t, writeKernelResult(path, &kernelResult{Failure: "the candidate kernel cannot be used", Samples: []kernelSample{}}))

	data, err := os.ReadFile(path)
	require.NoError(t, err)

	var read kernelResult
	require.NoError(t, json.Unmarshal(data, &read))
	assert.Equal(t, "the candidate kernel cannot be used", read.Failure)
	assert.NotEmpty(t, read.red())
}
