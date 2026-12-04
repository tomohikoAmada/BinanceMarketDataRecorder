package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func shaHex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func TestEnsureFile_PinnedZeroNetworkAndVerify(t *testing.T) {
	payload := []byte("binance-s-bmdr-fixed-artifact-v1")
	sum := shaHex(payload)
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("ETag", `"etag-v1"`)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	mgr := NewManager(t.TempDir(), srv.Client(), 1, 0, nil)
	opts := EnsureOptions{
		DestRelPath:    "recorder/sbmdr/storage/s1/chunk.bmdr.zst",
		Key:            CacheKey{Source: "recorder", Market: "spot", Dataset: "raw", RevisionOrHash: sum},
		SourceURL:      srv.URL + "/chunk",
		ExpectedSHA256: sum,
		ExpectedBytes:  int64(len(payload)),
	}

	res1, err := mgr.EnsureFile(context.Background(), opts)
	if err != nil {
		t.Fatalf("first EnsureFile failed: %v", err)
	}
	if res1.CacheHit || hits.Load() != 1 {
		t.Fatalf("expected 1 network fetch on first call, cacheHit=%v hits=%d", res1.CacheHit, hits.Load())
	}

	// Second call (and offline call) must make zero network requests.
	optsOffline := opts
	optsOffline.Offline = true
	res2, err := mgr.EnsureFile(context.Background(), optsOffline)
	if err != nil {
		t.Fatalf("second offline EnsureFile failed: %v", err)
	}
	if !res2.CacheHit || hits.Load() != 1 {
		t.Fatalf("expected zero network hits on pinned reuse, cacheHit=%v hits=%d", res2.CacheHit, hits.Load())
	}

	// Tamper with cached file and confirm Inspect(verify=true) detects mismatch.
	if err := os.WriteFile(res1.LocalPath, []byte("corrupted-bytes-matching-length-!"), 0o644); err != nil {
		t.Fatalf("corrupt file: %v", err)
	}
	// Adjust only if same length, else recheck failure.
	sumInfo, err := mgr.Inspect(context.Background(), true)
	if err != nil {
		t.Fatalf("Inspect verify failed unexpectedly: %v", err)
	}
	if len(sumInfo.VerifyFailures) != 1 {
		t.Fatalf("expected 1 verify failure after tamper, got %v", sumInfo.VerifyFailures)
	}
}

func TestEnsureFile_Range206ResumeAnd200NoCorruption(t *testing.T) {
	payload := []byte(strings.Repeat("0123456789abcdef", 64))
	sum := shaHex(payload)

	// Subcase A: 206 Partial Content appends cleanly from existing .part
	var rangeCalls atomic.Int32
	srv206 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rangeCalls.Add(1)
		rng := r.Header.Get("Range")
		if rng == "" || r.Header.Get("If-Range") != `"v1"` {
			t.Fatalf("expected Range + If-Range=\"v1\", got Range=%q If-Range=%q", rng, r.Header.Get("If-Range"))
		}
		startStr := strings.TrimSuffix(strings.TrimPrefix(rng, "bytes="), "-")
		start, err := strconv.Atoi(startStr)
		if err != nil {
			t.Fatalf("bad range %q: %v", rng, err)
		}
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(payload)-1, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start:])
	}))
	defer srv206.Close()

	dirA := t.TempDir()
	mgrA := NewManager(dirA, srv206.Client(), 1, 0, nil)
	destA, _ := mgrA.PathFor("binance_vision/spot/daily/klines/test.zip")
	_ = os.MkdirAll(filepath.Dir(destA), 0o755)
	_ = os.WriteFile(destA+".part", payload[:256], 0o644)
	_ = atomicWriteFile(destA+".part.json", []byte(fmt.Sprintf(`{"source_url":"%s","etag":"\"v1\"","expected_sha256":"%s"}`, srv206.URL+"/f", sum)))

	resA, err := mgrA.EnsureFile(context.Background(), EnsureOptions{
		DestRelPath:    "binance_vision/spot/daily/klines/test.zip",
		Key:            CacheKey{Source: "vision", Market: "spot", Dataset: "klines", Symbol: "BTCUSDT", RevisionOrHash: sum},
		SourceURL:      srv206.URL + "/f",
		ExpectedSHA256: sum,
		ExpectedBytes:  int64(len(payload)),
	})
	if err != nil {
		t.Fatalf("206 resume failed: %v", err)
	}
	if !resA.Resumed || rangeCalls.Load() != 1 {
		t.Fatalf("expected resumed=true with 1 call, got resumed=%v calls=%d", resA.Resumed, rangeCalls.Load())
	}

	// Subcase B: Server ignores Range and returns 200 full body -> must overwrite, NOT append onto half .part!
	srv200 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v2"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	defer srv200.Close()

	dirB := t.TempDir()
	mgrB := NewManager(dirB, srv200.Client(), 1, 0, nil)
	destB, _ := mgrB.PathFor("binance_vision/spot/daily/klines/test200.zip")
	_ = os.MkdirAll(filepath.Dir(destB), 0o755)
	_ = os.WriteFile(destB+".part", payload[:200], 0o644)
	_ = atomicWriteFile(destB+".part.json", []byte(fmt.Sprintf(`{"source_url":"%s","etag":"\"v1\"","expected_sha256":"%s"}`, srv200.URL+"/f", sum)))

	resB, err := mgrB.EnsureFile(context.Background(), EnsureOptions{
		DestRelPath:    "binance_vision/spot/daily/klines/test200.zip",
		Key:            CacheKey{Source: "vision", Market: "spot", Dataset: "klines", Symbol: "BTCUSDT", RevisionOrHash: sum},
		SourceURL:      srv200.URL + "/f",
		ExpectedSHA256: sum,
		ExpectedBytes:  int64(len(payload)),
	})
	if err != nil {
		t.Fatalf("200 restart download failed: %v", err)
	}
	if resB.Resumed || resB.Receipt.SizeBytes != int64(len(payload)) {
		t.Fatalf("expected full overwrite without corruption, got resumed=%v size=%d", resB.Resumed, resB.Receipt.SizeBytes)
	}
}

func TestJobCoordinator_CancelAndResume(t *testing.T) {
	item1 := []byte("chunk-one-bytes")
	item2 := []byte("chunk-two-bytes")
	sum1, sum2 := shaHex(item1), shaHex(item2)

	var served2 atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/1") {
			_, _ = w.Write(item1)
			return
		}
		if served2.Add(1) == 1 {
			time.Sleep(150 * time.Millisecond)
		}
		_, _ = w.Write(item2)
	}))
	defer srv.Close()

	mgr := NewManager(t.TempDir(), srv.Client(), 1, 0, nil)
	jc := NewJobCoordinator(mgr)

	items := []JobItem{
		{ItemID: "1", DestRelPath: "recorder/sbmdr/storage/s1/1.zst", SourceURL: srv.URL + "/1", SHA256: sum1, SizeBytes: int64(len(item1)), Key: CacheKey{Source: "recorder", Market: "spot", Dataset: "raw", RevisionOrHash: sum1}},
		{ItemID: "2", DestRelPath: "recorder/sbmdr/storage/s1/2.zst", SourceURL: srv.URL + "/2", SHA256: sum2, SizeBytes: int64(len(item2)), Key: CacheKey{Source: "recorder", Market: "spot", Dataset: "raw", RevisionOrHash: sum2}},
	}
	job, err := jc.StartOrResume("test batch", items, "")
	if err != nil {
		t.Fatalf("start job: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	cancelled, err := jc.Cancel(job.JobID)
	if err != nil || cancelled.State != "cancelled" {
		t.Fatalf("cancel job unexpected: %+v err=%v", cancelled, err)
	}

	// Wait briefly for in-flight goroutine to exit, then resume.
	time.Sleep(180 * time.Millisecond)
	resumed, err := jc.StartOrResume("", nil, job.JobID)
	if err != nil {
		t.Fatalf("resume job failed: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := jc.LoadJob(resumed.JobID)
		if cur.State == "completed" {
			if cur.CompletedItems != 2 {
				t.Fatalf("expected 2 completed items, got %d", cur.CompletedItems)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("resumed job did not complete in time")
}

func TestEnsureFile_CrossManagerFlockSerializesAndReuses(t *testing.T) {
	payload := []byte("cross-manager-shared-artifact-payload")
	sum := shaHex(payload)
	var hits atomic.Int32
	var forceHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(60 * time.Millisecond)
		if r.URL.Path == "/latest.json" {
			forceHits.Add(1)
			_, _ = w.Write([]byte(`{"revision_id":"r1"}`))
			return
		}
		hits.Add(1)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	dataDir := t.TempDir()
	mgr1 := NewManager(dataDir, srv.Client(), 2, 0, nil)
	mgr2 := NewManager(dataDir, srv.Client(), 2, 0, nil)

	// Subcase A: concurrent uncached fetch across two separate Managers hits network once via flock + receipt recheck.
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, m := range []*Manager{mgr1, mgr2} {
		wg.Add(1)
		go func(mgr *Manager) {
			defer wg.Done()
			_, err := mgr.EnsureFile(context.Background(), EnsureOptions{
				DestRelPath:    "recorder/revisions/r1/manifest.json",
				Key:            CacheKey{Source: "recorder_manifest", Dataset: "manifest", RevisionOrHash: "r1"},
				SourceURL:      srv.URL + "/manifest.json",
				ExpectedSHA256: sum,
				ExpectedBytes:  int64(len(payload)),
			})
			errs <- err
		}(m)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent pinned EnsureFile failed: %v", err)
		}
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 network fetch across locked Managers, got %d", hits.Load())
	}

	// Subcase B: concurrent ForceRefresh across 4 separate Managers serializes .part -> destPath rename with zero race.
	errs2 := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		mgr := NewManager(dataDir, srv.Client(), 2, 0, nil)
		go func(m *Manager) {
			defer wg.Done()
			_, err := m.EnsureFile(context.Background(), EnsureOptions{
				DestRelPath:  "recorder/latest.json",
				Key:          CacheKey{Source: "recorder_index", Dataset: "latest"},
				SourceURL:    srv.URL + "/latest.json",
				ForceRefresh: true,
			})
			errs2 <- err
		}(mgr)
	}
	wg.Wait()
	close(errs2)
	for err := range errs2 {
		if err != nil {
			t.Fatalf("concurrent ForceRefresh EnsureFile failed: %v", err)
		}
	}
	if forceHits.Load() != 4 {
		t.Fatalf("expected 4 serialized ForceRefresh fetches, got %d", forceHits.Load())
	}

	sumInspect, err := mgr1.Inspect(context.Background(), true)
	if err != nil {
		t.Fatalf("inspect after flock tests: %v", err)
	}
	if sumInspect.TotalFiles != 2 || sumInspect.ReceiptCount != 2 || len(sumInspect.VerifyFailures) != 0 {
		t.Fatalf("unexpected inspect summary (.locks should be ignored): %+v", sumInspect)
	}
}

func TestM6Q2_FallbackPreservesPartialProgress(t *testing.T) {
	payload := []byte(strings.Repeat("abcde", 64)) // 320 bytes
	var mu sync.Mutex
	var reqURLs []string
	var reqRanges []string

	// Each slow mirror returns at most 64 bytes per chunked transfer before pausing until timeout,
	// forcing at least two primary/fallback switches while expecting Range progress to advance cleanly.
	makeSlowMirror := func(label, etag string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rg := r.Header.Get("Range")
			mu.Lock()
			reqURLs = append(reqURLs, label)
			reqRanges = append(reqRanges, rg)
			mu.Unlock()
			w.Header().Set("ETag", etag)
			start := 0
			if rg != "" {
				n, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(rg, "bytes="), "-"))
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				start = n
			}
			end := start + 80
			if end >= len(payload) {
				if start > 0 {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(payload)-1, len(payload)))
					w.WriteHeader(http.StatusPartialContent)
				} else {
					w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
				}
				_, _ = w.Write(payload[start:])
				return
			}
			if start > 0 {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(payload)-1, len(payload)))
				w.WriteHeader(http.StatusPartialContent)
			} else {
				w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			}
			_, _ = w.Write(payload[start:end])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			<-r.Context().Done()
		}))
	}

	pri := makeSlowMirror("pri", `"pri-etag"`)
	defer pri.Close()
	sec := makeSlowMirror("sec", `"sec-etag"`)
	defer sec.Close()

	mgr := NewManager(t.TempDir(), &http.Client{Timeout: 60 * time.Millisecond}, 1, 0, nil)
	opts := EnsureOptions{
		DestRelPath:    "catalog.sqlite",
		SourceURL:      pri.URL + "/f",
		FallbackURL:    sec.URL + "/f",
		ExpectedSHA256: shaHex(payload),
		ExpectedBytes:  int64(len(payload)),
	}

	// Attempt 1: pri sends 80 bytes and times out; fallback to sec resumes from 80 and sends +80 (=160) before timing out!
	if _, err := mgr.EnsureFile(context.Background(), opts); err == nil {
		t.Fatal("expected first attempt to interrupt after partial progress across both mirrors")
	}
	partPath := filepath.Join(mgr.DataDir, "catalog.sqlite.part")
	st1, err := os.Stat(partPath)
	if err != nil || st1.Size() != 160 {
		t.Fatalf("expected .part to advance to 160 bytes across pri->sec switch, got size=%v err=%v", st1, err)
	}

	// Attempt 2: MUST prefer the last active mirror (sec) first with Range: bytes=160- and advance via Range: bytes=240- to 320!
	res, err := mgr.EnsureFile(context.Background(), opts)
	if err != nil {
		t.Fatalf("expected second EnsureFile attempt to complete via Range resume, got %v", err)
	}
	if !res.Resumed || res.Receipt.SizeBytes != int64(len(payload)) || res.Receipt.SHA256 != shaHex(payload) {
		t.Fatalf("unexpected resumed result: %+v", res)
	}
	if len(reqRanges) != 4 || reqRanges[0] != "" || reqRanges[1] != "bytes=80-" || reqRanges[2] != "bytes=160-" || reqRanges[3] != "bytes=240-" {
		t.Fatalf("expected monotone Range progress across primary/fallback switches, got urls=%v ranges=%v", reqURLs, reqRanges)
	}
	if reqURLs[2] != "sec" {
		t.Fatalf("expected retry to continue directly on recorded fallback source 'sec', got order %v", reqURLs)
	}
}

func TestM6P19_StartOrResumeSnapshotHasNoRaceAndSupportsCancelResume(t *testing.T) {
	mgr := NewManager(t.TempDir(), nil, 1, 0, nil)
	jobs := NewJobCoordinator(mgr)

	// 1. 600 pre-completed items serialized immediately while worker mutates items in background (must pass -race).
	items := make([]JobItem, 600)
	for i := range items {
		items[i] = JobItem{
			ItemID:    fmt.Sprintf("item-%d", i),
			SizeBytes: 128,
			Completed: true,
		}
	}
	job, err := jobs.StartOrResume("cached fixture", items, "")
	if err != nil {
		t.Fatalf("StartOrResume cached fixture: %v", err)
	}
	for i := 0; i < 16; i++ {
		if _, err := json.Marshal(job); err != nil {
			t.Fatalf("marshal returned StartOrResume snapshot: %v", err)
		}
		time.Sleep(time.Millisecond)
	}

	// Wait until worker finishes and verify LoadJob reaches completed cleanly.
	deadline := time.Now().Add(3 * time.Second)
	for {
		loaded, lErr := jobs.LoadJob(job.JobID)
		if lErr == nil && loaded.State == "completed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected 600-item job %s to complete", job.JobID)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 2. Cancel & resume flow remains intact.
	payload := []byte("hello-job-resume")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(150 * time.Millisecond)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()
	mgr2 := NewManager(t.TempDir(), srv.Client(), 1, 0, nil)
	jobs2 := NewJobCoordinator(mgr2)
	job2, err := jobs2.StartOrResume("cancel resume test", []JobItem{{
		ItemID:      "chunk-1:raw",
		DestRelPath: "recorder/storage/s1/chunk-1.bmdr.zst",
		SourceURL:   srv.URL + "/c1",
		SHA256:      shaHex(payload),
		SizeBytes:   int64(len(payload)),
	}}, "")
	if err != nil {
		t.Fatalf("StartOrResume slow item: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	cancelled, err := jobs2.Cancel(job2.JobID)
	if err != nil || cancelled.State != "cancelled" {
		t.Fatalf("expected cancelled state, got %+v err=%v", cancelled, err)
	}
	resumed, err := jobs2.StartOrResume("", nil, job2.JobID)
	if err != nil {
		t.Fatalf("resume job: %v", err)
	}
	if _, err := json.Marshal(resumed); err != nil {
		t.Fatalf("marshal resumed snapshot: %v", err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for {
		loaded, lErr := jobs2.LoadJob(job2.JobID)
		if lErr == nil && loaded.State == "completed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected resumed job %s to complete", job2.JobID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestDoc21_ResumeReverifiesDeletedAndCorruptedFilesCompactCheckpointAndHTMLStrip(t *testing.T) {
	// 1. HTML stripping & query-string redaction in HTTPError.Error()
	httpErr := &HTTPError{
		StatusCode:  403,
		URL:         "https://export.example.com/export/snapshots/usdm/p/partition.json?token=secret123",
		BodySnippet: "<html>\r\n<head><title>403 Forbidden</title></head>\r\n<body><center><h1>403 Forbidden</h1></center><hr><center>nginx</center></body>\r\n</html>",
	}
	errStr := httpErr.Error()
	if strings.Contains(errStr, "<html") || strings.Contains(errStr, "secret123") || !strings.Contains(errStr, "403 Forbidden") {
		t.Fatalf("unexpected sanitized HTTPError: %q", errStr)
	}

	// 2. Resume re-verification: delete item 1 + receipt after cancel, corrupt item 1 same-length, verify resume re-fetches!
	p1 := []byte("real-chunk-payload-one-abcdef")
	p2 := []byte("real-chunk-payload-two-123456")
	var hits1, hits2 int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/c1":
			atomic.AddInt32(&hits1, 1)
			_, _ = w.Write(p1)
		case "/c2":
			atomic.AddInt32(&hits2, 1)
			time.Sleep(180 * time.Millisecond)
			_, _ = w.Write(p2)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	mgr := NewManager(dir, srv.Client(), 1, 0, nil)
	jobs := NewJobCoordinator(mgr)
	items := []JobItem{
		{
			ItemID:      "c1:raw",
			DestRelPath: "recorder/storage/s1/c1.bmdr.zst",
			SourceURL:   srv.URL + "/c1",
			SHA256:      shaHex(p1),
			SizeBytes:   int64(len(p1)),
		},
		{
			ItemID:      "c2:raw",
			DestRelPath: "recorder/storage/s1/c2.bmdr.zst",
			SourceURL:   srv.URL + "/c2",
			SHA256:      shaHex(p2),
			SizeBytes:   int64(len(p2)),
		},
	}
	job, err := jobs.StartOrResume("doc21 resume test", items, "")
	if err != nil {
		t.Fatalf("StartOrResume: %v", err)
	}
	// Wait until c1 finishes and c2 is in flight
	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadInt32(&hits2) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancelled, err := jobs.Cancel(job.JobID)
	if err != nil || cancelled.State != "cancelled" || cancelled.CompletedItems != 1 {
		t.Fatalf("expected cancelled 1/2, got state=%s completed=%d err=%v", cancelled.State, cancelled.CompletedItems, err)
	}

	// Delete item 1 file AND its receipt from disk before resuming!
	c1Path, _ := mgr.PathFor(items[0].DestRelPath)
	_ = os.Remove(c1Path)
	_ = os.Remove(c1Path + ".receipt.json")

	// Resume same job_id: MUST detect c1 is missing, re-download c1, AND finish c2!
	if _, err := jobs.StartOrResume("", nil, job.JobID); err != nil {
		t.Fatalf("resume after delete: %v", err)
	}
	deadline = time.Now().Add(4 * time.Second)
	for {
		loaded, lErr := jobs.LoadJobSummary(job.JobID)
		if lErr == nil && loaded.State == "completed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected resumed job to complete")
		}
		time.Sleep(15 * time.Millisecond)
	}
	if atomic.LoadInt32(&hits1) < 2 {
		t.Fatalf("expected deleted item 1 to be re-downloaded on resume, got hits1=%d", atomic.LoadInt32(&hits1))
	}
	if ok, reason := mgr.VerifyCachedFile(c1Path, shaHex(p1), int64(len(p1))); !ok {
		t.Fatalf("expected c1 intact on disk after resume, got reason=%s", reason)
	}
	c2Path, _ := mgr.PathFor(items[1].DestRelPath)
	if ok, reason := mgr.VerifyCachedFile(c2Path, shaHex(p2), int64(len(p2))); !ok {
		t.Fatalf("expected c2 intact on disk after resume, got reason=%s", reason)
	}

	// Now corrupt c1 with same-length garbage while keeping receipt, and resume again -> MUST repair c1!
	tampered := []byte(strings.Repeat("X", len(p1)))
	if err := os.WriteFile(c1Path, tampered, 0o644); err != nil {
		t.Fatalf("tamper c1: %v", err)
	}
	if _, err := jobs.StartOrResume("", nil, job.JobID); err != nil {
		t.Fatalf("resume after tamper: %v", err)
	}
	deadline = time.Now().Add(4 * time.Second)
	for {
		loaded, lErr := jobs.LoadJobSummary(job.JobID)
		if lErr == nil && loaded.State == "completed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected tamper-repair resume to complete")
		}
		time.Sleep(15 * time.Millisecond)
	}
	if ok, reason := mgr.VerifyCachedFile(c1Path, shaHex(p1), int64(len(p1))); !ok {
		t.Fatalf("expected c1 repaired after same-length corruption, got reason=%s", reason)
	}

	// 3. Compact checkpoint size test for 42,903 items (< 32 KiB checkpoint vs old 36.6 MB!)
	bigItems := make([]JobItem, 42903)
	for i := range bigItems {
		bigItems[i] = JobItem{
			ItemID:      fmt.Sprintf("chunk-%05d:raw", i),
			DestRelPath: fmt.Sprintf("recorder/storage/s1/raw/chunk-%05d.bmdr.zst", i),
			SourceURL:   fmt.Sprintf("https://example.invalid/archive/s1/raw/chunk-%05d.bmdr.zst", i),
			SizeBytes:   320000,
			Completed:   i%2 == 0,
		}
	}
	bigJob := &PrefetchJob{
		JobID:       "job-42903-compact-test",
		Description: "7d1h compact checkpoint test",
		State:       "running",
		CreatedAt:   time.Now().UTC().Format(time.RFC3339Nano),
		Items:       bigItems,
	}
	if err := jobs.SaveJob(bigJob); err != nil {
		t.Fatalf("SaveJob 42903: %v", err)
	}
	chkPath, _ := jobs.jobPath(bigJob.JobID)
	st, err := os.Stat(chkPath)
	if err != nil {
		t.Fatalf("stat compact checkpoint: %v", err)
	}
	if st.Size() >= 32*1024 {
		t.Fatalf("expected compact checkpoint < 32 KiB for 42,903 items, got %d bytes", st.Size())
	}
	sum, err := jobs.LoadJobSummary(bigJob.JobID)
	if err != nil || sum.TotalItems != 42903 || sum.CompletedItems != 21452 {
		t.Fatalf("unexpected compact summary: %+v err=%v", sum, err)
	}
}

func TestDoc22_JobSpecPersistsAcrossSessionsAndSurvivesResume(t *testing.T) {
	dir := t.TempDir()
	mgr := NewManager(dir, http.DefaultClient, 1, 0, nil)
	jc1 := NewJobCoordinator(mgr)
	spec := &JobSpec{
		Source:            "recorder",
		RevisionID:        "20261203T031016Z-1796267416191611400",
		ManifestSHA256:    "35fdf9347deb213015252d44039ce2ebf35a81f7670272b772f027604be801e6",
		Market:            "usdm",
		Symbols:           []string{"BTCUSDT"},
		RequestedStreams:  []string{"mark_price"},
		DependencyStreams: []string{},
		StartUTCNS:        "1794752640000000000",
		EndUTCNS:          "1794752700000000000",
		ClockPolicy:       "recorder_receive_utc_ns",
		DataRoot:          dir,
	}
	job, err := jc1.StartOrResumeWithSpec("mark_price slice", []JobItem{{ItemID: "noop", Completed: true}}, "", spec)
	if err != nil {
		t.Fatalf("StartOrResumeWithSpec: %v", err)
	}
	// Wait for completion
	deadline := time.Now().Add(3 * time.Second)
	for {
		s, sErr := jc1.LoadJobSummary(job.JobID)
		if sErr == nil && s.State == "completed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for spec job")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Reopen in brand-new JobCoordinator (simulating app restart / new session)
	jc2 := NewJobCoordinator(NewManager(dir, http.DefaultClient, 1, 0, nil))
	listed, err := jc2.ListJobs()
	if err != nil || len(listed) != 1 {
		t.Fatalf("ListJobs after restart: len=%d err=%v", len(listed), err)
	}
	if listed[0].Spec == nil || listed[0].Spec.RevisionID != spec.RevisionID || len(listed[0].Spec.RequestedStreams) != 1 || listed[0].Spec.RequestedStreams[0] != "mark_price" || listed[0].Spec.StartUTCNS != spec.StartUTCNS {
		t.Fatalf("persisted JobSpec lost/corrupted across restart: %+v", listed[0].Spec)
	}
}
