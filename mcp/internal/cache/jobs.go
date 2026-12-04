package cache

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// JobItem describes a single downloadable file inside a persistent prefetch job.
type JobItem struct {
	ItemID           string          `json:"item_id"`
	DestRelPath      string          `json:"dest_rel_path"`
	SourceURL        string          `json:"source_url"`
	FallbackURL      string          `json:"fallback_url,omitempty"`
	SHA256           string          `json:"sha256,omitempty"`
	SizeBytes        int64           `json:"size_bytes,omitempty"`
	Key              CacheKey        `json:"key"`
	Completed        bool            `json:"completed"`
	Error            string          `json:"error,omitempty"`
	PostWriteRelPath string          `json:"post_write_rel_path,omitempty"`
	PostWriteContent json.RawMessage `json:"post_write_content,omitempty"`
}

// JobSpec captures the immutable resolved request specification bound to a persistent prefetch job
// so cross-session reopen/indexing/research never substitutes current form state or drifts revisions.
type JobSpec struct {
	Source            string   `json:"source,omitempty"`
	RevisionID        string   `json:"revision_id,omitempty"`
	ManifestSHA256    string   `json:"manifest_sha256,omitempty"`
	Market            string   `json:"market,omitempty"`
	Symbols           []string `json:"symbols,omitempty"`
	RequestedStreams  []string `json:"requested_streams,omitempty"`
	DependencyStreams []string `json:"dependency_streams,omitempty"`
	StartUTCNS        string   `json:"start_utc_ns,omitempty"`
	EndUTCNS          string   `json:"end_utc_ns,omitempty"`
	ClockPolicy       string   `json:"clock_policy,omitempty"`
	IncludeBaseline   bool     `json:"include_baseline,omitempty"`
	DataRoot          string   `json:"data_root,omitempty"`
}

func cloneJobSpec(s *JobSpec) *JobSpec {
	if s == nil {
		return nil
	}
	cp := *s
	if s.Symbols != nil {
		cp.Symbols = append([]string(nil), s.Symbols...)
	}
	if s.RequestedStreams != nil {
		cp.RequestedStreams = append([]string(nil), s.RequestedStreams...)
	}
	if s.DependencyStreams != nil {
		cp.DependencyStreams = append([]string(nil), s.DependencyStreams...)
	}
	return &cp
}

// PrefetchJob tracks durable chunk-level/file-level bulk download progress across cancellations and restarts.
type PrefetchJob struct {
	JobID              string         `json:"job_id"`
	Description        string         `json:"description"`
	State              string         `json:"state"` // queued | running | completed | cancelled | failed
	CreatedAt          string         `json:"created_at"`
	UpdatedAt          string         `json:"updated_at"`
	TotalItems         int            `json:"total_items"`
	CompletedItems     int            `json:"completed_items"`
	TotalBytes         int64          `json:"total_bytes"`
	CompletedBytes     int64          `json:"completed_bytes"`
	Spec               *JobSpec       `json:"spec,omitempty"`
	PlanFile           string         `json:"plan_file,omitempty"`
	CompletedBitmapB64 string         `json:"completed_bitmap_b64,omitempty"`
	FailedItems        map[int]string `json:"failed_items,omitempty"`
	Items              []JobItem      `json:"items,omitempty"`
	LastError          string         `json:"last_error,omitempty"`
}

type jobPlanFile struct {
	JobID       string    `json:"job_id"`
	Description string    `json:"description"`
	CreatedAt   string    `json:"created_at"`
	Spec        *JobSpec  `json:"spec,omitempty"`
	Items       []JobItem `json:"items"`
}

type activeJobEntry struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// JobCoordinator runs at most one local sequential download worker and persists job checkpoints to jobs/.
type JobCoordinator struct {
	Mgr    *Manager
	mu     sync.Mutex
	active map[string]activeJobEntry
}

// NewJobCoordinator creates a coordinator bound to a cache Manager.
func NewJobCoordinator(mgr *Manager) *JobCoordinator {
	return &JobCoordinator{
		Mgr:    mgr,
		active: make(map[string]activeJobEntry),
	}
}

func (jc *JobCoordinator) jobPath(jobID string) (string, error) {
	clean := filepath.Base(strings.TrimSpace(jobID))
	if clean == "" || clean == "." || clean == ".." {
		return "", fmt.Errorf("invalid job_id %q", jobID)
	}
	return jc.Mgr.PathFor("jobs", clean+".json")
}

func (jc *JobCoordinator) planPath(jobID string) (string, string, error) {
	clean := filepath.Base(strings.TrimSpace(jobID))
	if clean == "" || clean == "." || clean == ".." {
		return "", "", fmt.Errorf("invalid job_id %q", jobID)
	}
	relName := clean + ".plan.json"
	full, err := jc.Mgr.PathFor("jobs", relName)
	return full, relName, err
}

func encodeCompletedBitmap(items []JobItem) (string, map[int]string) {
	if len(items) == 0 {
		return "", nil
	}
	bits := make([]byte, (len(items)+7)/8)
	var failed map[int]string
	for i, it := range items {
		if it.Completed {
			bits[i/8] |= 1 << uint(i%8)
		}
		if it.Error != "" {
			if failed == nil {
				failed = make(map[int]string)
			}
			failed[i] = it.Error
		}
	}
	return base64.StdEncoding.EncodeToString(bits), failed
}

func applyCompletedBitmap(items []JobItem, b64 string, failed map[int]string) {
	if b64 != "" {
		if bits, err := base64.StdEncoding.DecodeString(b64); err == nil {
			for i := range items {
				byteIdx := i / 8
				if byteIdx < len(bits) && (bits[byteIdx]&(1<<uint(i%8))) != 0 {
					items[i].Completed = true
				} else {
					items[i].Completed = false
				}
			}
		}
	}
	for i := range items {
		if failed != nil {
			items[i].Error = failed[i]
		} else {
			items[i].Error = ""
		}
	}
}

// SaveJob atomically persists a compact job state checkpoint under BINANCE_MCP_DATA_DIR/jobs/<job_id>.json
// while writing the immutable item plan ONCE to <job_id>.plan.json (avoiding 36 MB checkpoint write amplification).
func (jc *JobCoordinator) SaveJob(job *PrefetchJob) error {
	path, err := jc.jobPath(job.JobID)
	if err != nil {
		return err
	}
	planFull, planRel, err := jc.planPath(job.JobID)
	if err != nil {
		return err
	}
	job.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	recomputeCounts(job)

	// Write immutable plan file ONCE if it doesn't exist yet and items are populated.
	if len(job.Items) > 0 {
		if _, statErr := os.Stat(planFull); os.IsNotExist(statErr) {
			planDoc := jobPlanFile{
				JobID:       job.JobID,
				Description: job.Description,
				CreatedAt:   job.CreatedAt,
				Spec:        cloneJobSpec(job.Spec),
				Items:       job.Items,
			}
			planRaw, mErr := json.Marshal(planDoc)
			if mErr != nil {
				return mErr
			}
			if wErr := atomicWriteFile(planFull, planRaw); wErr != nil {
				return wErr
			}
		}
		job.PlanFile = planRel
	}

	b64, failed := encodeCompletedBitmap(job.Items)
	compact := PrefetchJob{
		JobID:              job.JobID,
		Description:        job.Description,
		State:              job.State,
		CreatedAt:          job.CreatedAt,
		UpdatedAt:          job.UpdatedAt,
		TotalItems:         job.TotalItems,
		CompletedItems:     job.CompletedItems,
		TotalBytes:         job.TotalBytes,
		CompletedBytes:     job.CompletedBytes,
		Spec:               cloneJobSpec(job.Spec),
		PlanFile:           job.PlanFile,
		CompletedBitmapB64: b64,
		FailedItems:        failed,
		Items:              nil, // Omitted from compact state checkpoint!
		LastError:          job.LastError,
	}
	raw, err := json.Marshal(compact)
	if err != nil {
		return err
	}
	return atomicWriteFile(path, raw)
}

// LoadJobSummary reads only the compact job state checkpoint without loading the full item plan file.
func (jc *JobCoordinator) LoadJobSummary(jobID string) (*PrefetchJob, error) {
	path, err := jc.jobPath(jobID)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var job PrefetchJob
	if err := json.Unmarshal(raw, &job); err != nil {
		return nil, err
	}
	return &job, nil
}

// LoadJob reads a persisted prefetch job record from disk, reconstructing Items from .plan.json when split.
func (jc *JobCoordinator) LoadJob(jobID string) (*PrefetchJob, error) {
	job, err := jc.LoadJobSummary(jobID)
	if err != nil {
		return nil, err
	}
	// If Items are not inline and a separate plan file exists, hydrate Items and overlay compact bitmap/failures.
	if len(job.Items) == 0 && job.TotalItems > 0 {
		planFile := job.PlanFile
		if planFile == "" {
			planFile = filepath.Base(job.JobID) + ".plan.json"
		}
		if pPath, pErr := jc.Mgr.PathFor("jobs", filepath.Base(planFile)); pErr == nil {
			if planRaw, rErr := os.ReadFile(pPath); rErr == nil {
				var planDoc jobPlanFile
				if uErr := json.Unmarshal(planRaw, &planDoc); uErr == nil {
					job.Items = planDoc.Items
					if job.Spec == nil && planDoc.Spec != nil {
						job.Spec = cloneJobSpec(planDoc.Spec)
					}
					if job.CompletedBitmapB64 != "" || job.FailedItems != nil {
						applyCompletedBitmap(job.Items, job.CompletedBitmapB64, job.FailedItems)
					}
					recomputeCounts(job)
				}
			}
		}
	}
	return job, nil
}

// ListJobs summarizes all durable prefetch jobs sorted newest-first using compact state checkpoints only.
func (jc *JobCoordinator) ListJobs() ([]*PrefetchJob, error) {
	jobsDir, err := jc.Mgr.PathFor("jobs")
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(jobsDir)
	if err != nil {
		return nil, err
	}
	var out []*PrefetchJob
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".json") || strings.HasSuffix(name, ".plan.json") || strings.Contains(name, ".tmp-") {
			continue
		}
		id := strings.TrimSuffix(name, ".json")
		if j, lErr := jc.LoadJobSummary(id); lErr == nil {
			j.Items = nil
			out = append(out, j)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt > out[j].CreatedAt })
	return out, nil
}

// verifyItemOnDisk returns true only when dest file, declared size, receipt, real SHA-256, and any
// required post-write derived artifact are all intact on disk.
func (jc *JobCoordinator) verifyItemOnDisk(item *JobItem) bool {
	if strings.TrimSpace(item.DestRelPath) == "" && strings.TrimSpace(item.SourceURL) == "" {
		return true
	}
	dest, err := jc.Mgr.PathFor(item.DestRelPath)
	if err != nil {
		return false
	}
	ok, _ := jc.Mgr.VerifyCachedFile(dest, item.SHA256, item.SizeBytes)
	if !ok {
		return false
	}
	if item.PostWriteRelPath != "" && len(item.PostWriteContent) > 0 {
		pwPath, pwErr := jc.Mgr.PathFor(item.PostWriteRelPath)
		if pwErr != nil {
			return false
		}
		if st, sErr := os.Stat(pwPath); sErr != nil || st.IsDir() {
			return false
		}
	}
	return true
}

// StartOrResume creates (if new) or resumes an interrupted/cancelled job asynchronously.
func (jc *JobCoordinator) StartOrResume(description string, items []JobItem, existingJobID string) (*PrefetchJob, error) {
	return jc.StartOrResumeWithSpec(description, items, existingJobID, nil)
}

// StartOrResumeWithSpec creates (if new) or resumes an interrupted/cancelled job asynchronously,
// persisting the immutable resolved JobSpec into both the compact checkpoint and .plan.json.
func (jc *JobCoordinator) StartOrResumeWithSpec(description string, items []JobItem, existingJobID string, spec *JobSpec) (*PrefetchJob, error) {
	var job *PrefetchJob
	isResume := existingJobID != ""
	if isResume {
		loaded, err := jc.LoadJob(existingJobID)
		if err != nil {
			return nil, fmt.Errorf("load job %s for resume: %w", existingJobID, err)
		}
		job = loaded
		if job.Spec == nil && spec != nil {
			job.Spec = cloneJobSpec(spec)
		}
	} else {
		var rnd [6]byte
		_, _ = rand.Read(rnd[:])
		id := fmt.Sprintf("job-%d-%s", time.Now().UTC().Unix(), hex.EncodeToString(rnd[:]))
		job = &PrefetchJob{
			JobID:       id,
			Description: description,
			State:       "queued",
			CreatedAt:   time.Now().UTC().Format(time.RFC3339Nano),
			Spec:        cloneJobSpec(spec),
			Items:       items,
		}
	}

	jc.mu.Lock()
	if _, already := jc.active[job.JobID]; already {
		jc.mu.Unlock()
		if snap, err := jc.LoadJobSummary(job.JobID); err == nil {
			return snap, nil
		}
		return clonePrefetchJobSummary(job), nil
	}
	// Re-verify all items marked Completed against current disk state so deleted/corrupted files are re-queued.
	if isResume {
		for i := range job.Items {
			if job.Items[i].Completed && !jc.verifyItemOnDisk(&job.Items[i]) {
				job.Items[i].Completed = false
				job.Items[i].Error = ""
			}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	jc.active[job.JobID] = activeJobEntry{cancel: cancel, done: done}
	job.State = "running"
	job.LastError = ""
	if err := jc.SaveJob(job); err != nil {
		delete(jc.active, job.JobID)
		jc.mu.Unlock()
		cancel()
		close(done)
		return nil, err
	}
	var snapshot *PrefetchJob
	if len(job.Items) <= 64 {
		snapshot = clonePrefetchJob(job)
	} else {
		snapshot = clonePrefetchJobSummary(job)
	}
	jc.mu.Unlock()

	go jc.runWorker(ctx, job, done)
	return snapshot, nil
}

func clonePrefetchJobSummary(job *PrefetchJob) *PrefetchJob {
	if job == nil {
		return nil
	}
	cp := *job
	cp.Spec = cloneJobSpec(job.Spec)
	cp.Items = nil
	cp.CompletedBitmapB64 = ""
	cp.FailedItems = nil
	return &cp
}

func clonePrefetchJob(job *PrefetchJob) *PrefetchJob {
	if job == nil {
		return nil
	}
	cp := *job
	cp.Spec = cloneJobSpec(job.Spec)
	if job.Items != nil {
		cp.Items = make([]JobItem, len(job.Items))
		copy(cp.Items, job.Items)
	}
	return &cp
}

// Cancel stops an active download job cleanly while keeping all completed files and .part progress.
func (jc *JobCoordinator) Cancel(jobID string) (*PrefetchJob, error) {
	jc.mu.Lock()
	entry, ok := jc.active[jobID]
	jc.mu.Unlock()
	if ok {
		entry.cancel()
		<-entry.done
	}
	job, err := jc.LoadJob(jobID)
	if err != nil {
		return nil, err
	}
	if job.State == "running" || job.State == "queued" {
		job.State = "cancelled"
		if sErr := jc.SaveJob(job); sErr != nil {
			return nil, fmt.Errorf("persist cancelled state for %s: %w", jobID, sErr)
		}
	}
	return job, nil
}

func (jc *JobCoordinator) runWorker(ctx context.Context, job *PrefetchJob, done chan struct{}) {
	defer func() {
		jc.mu.Lock()
		delete(jc.active, job.JobID)
		jc.mu.Unlock()
		close(done)
	}()

	lastFlush := time.Now()
	dirtyCount := 0
	flushJob := func(force bool) error {
		if force || dirtyCount >= 25 || time.Since(lastFlush) >= 250*time.Millisecond {
			err := jc.SaveJob(job)
			dirtyCount = 0
			lastFlush = time.Now()
			return err
		}
		return nil
	}

	for i := range job.Items {
		if ctx.Err() != nil {
			job.State = "cancelled"
			_ = flushJob(true)
			return
		}
		item := &job.Items[i]
		if item.Completed {
			// Double-check on-disk integrity before skipping a previously completed item.
			if jc.verifyItemOnDisk(item) {
				continue
			}
			item.Completed = false
			item.Error = ""
		}
		// Skip already locally cached & verified files without redoing network transfer.
		if dest, err := jc.Mgr.PathFor(item.DestRelPath); err == nil {
			if ok, _ := jc.Mgr.VerifyCachedFile(dest, item.SHA256, item.SizeBytes); ok {
				if item.PostWriteRelPath != "" && len(item.PostWriteContent) > 0 {
					pwPath, pwErr := jc.Mgr.PathFor(item.PostWriteRelPath)
					if pwErr != nil {
						item.Error = pwErr.Error()
						job.State = "failed"
						job.LastError = pwErr.Error()
						_ = flushJob(true)
						return
					}
					if mErr := os.MkdirAll(filepath.Dir(pwPath), 0o755); mErr != nil {
						item.Error = mErr.Error()
						job.State = "failed"
						job.LastError = mErr.Error()
						_ = flushJob(true)
						return
					}
					if wErr := atomicWriteFile(pwPath, item.PostWriteContent); wErr != nil {
						item.Error = wErr.Error()
						job.State = "failed"
						job.LastError = wErr.Error()
						_ = flushJob(true)
						return
					}
				}
				item.Completed = true
				item.Error = ""
				dirtyCount++
				if fErr := flushJob(false); fErr != nil {
					job.State = "failed"
					job.LastError = fmt.Sprintf("checkpoint save failed: %v", fErr)
					return
				}
				continue
			}
		}
		_, err := jc.Mgr.EnsureFile(ctx, EnsureOptions{
			DestRelPath:    item.DestRelPath,
			Key:            item.Key,
			SourceURL:      item.SourceURL,
			FallbackURL:    item.FallbackURL,
			ExpectedSHA256: item.SHA256,
			ExpectedBytes:  item.SizeBytes,
			ForceRefresh:   true,
		})
		if err != nil {
			if ctx.Err() != nil {
				job.State = "cancelled"
				_ = flushJob(true)
				return
			}
			item.Error = err.Error()
			job.State = "failed"
			job.LastError = err.Error()
			_ = flushJob(true)
			return
		}
		if item.PostWriteRelPath != "" && len(item.PostWriteContent) > 0 {
			pwPath, pwErr := jc.Mgr.PathFor(item.PostWriteRelPath)
			if pwErr != nil {
				item.Error = pwErr.Error()
				job.State = "failed"
				job.LastError = pwErr.Error()
				_ = flushJob(true)
				return
			}
			if mErr := os.MkdirAll(filepath.Dir(pwPath), 0o755); mErr != nil {
				item.Error = mErr.Error()
				job.State = "failed"
				job.LastError = mErr.Error()
				_ = flushJob(true)
				return
			}
			if wErr := atomicWriteFile(pwPath, item.PostWriteContent); wErr != nil {
				item.Error = wErr.Error()
				job.State = "failed"
				job.LastError = wErr.Error()
				_ = flushJob(true)
				return
			}
		}
		item.Completed = true
		item.Error = ""
		dirtyCount++
		if fErr := flushJob(false); fErr != nil {
			job.State = "failed"
			job.LastError = fmt.Sprintf("checkpoint save failed: %v", fErr)
			return
		}
	}
	job.State = "completed"
	job.LastError = ""
	if fErr := flushJob(true); fErr != nil {
		job.State = "failed"
		job.LastError = fmt.Sprintf("final checkpoint save failed: %v", fErr)
	}
}

func recomputeCounts(job *PrefetchJob) {
	job.TotalItems = len(job.Items)
	job.CompletedItems = 0
	job.TotalBytes = 0
	job.CompletedBytes = 0
	for _, it := range job.Items {
		job.TotalBytes += it.SizeBytes
		if it.Completed {
			job.CompletedItems++
			job.CompletedBytes += it.SizeBytes
		}
	}
}

// InspectSummary reports disk usage across cache roots without modifying or deleting cached data.
type InspectSummary struct {
	DataDir          string            `json:"data_dir"`
	TotalFiles       int               `json:"total_files"`
	ReceiptCount     int               `json:"receipt_count"`
	PartialFiles     int               `json:"partial_files"`
	TotalBytes       int64             `json:"total_bytes"`
	BytesByTopFolder map[string]int64  `json:"bytes_by_folder"`
	VerifyFailures   []string          `json:"verify_failures,omitempty"`
	VerifyChecked    int               `json:"verify_checked,omitempty"`
}

// Inspect scans BINANCE_MCP_DATA_DIR and optionally verifies SHA-256 of cached files when verify=true.
func (m *Manager) Inspect(ctx context.Context, verify bool) (*InspectSummary, error) {
	sum := &InspectSummary{
		DataDir:          m.DataDir,
		BytesByTopFolder: make(map[string]int64),
	}
	err := filepath.WalkDir(m.DataDir, func(path string, d fs.DirEntry, wErr error) error {
		if wErr != nil {
			return wErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() {
			if d.Name() == ".locks" {
				return filepath.SkipDir
			}
			return nil
		}
		info, iErr := d.Info()
		if iErr != nil {
			return nil
		}
		rel, rErr := filepath.Rel(m.DataDir, path)
		if rErr != nil {
			return nil
		}
		top := strings.Split(rel, string(filepath.Separator))[0]
		sz := info.Size()
		sum.TotalBytes += sz
		sum.BytesByTopFolder[top] += sz

		name := d.Name()
		if strings.HasSuffix(name, ".receipt.json") {
			sum.ReceiptCount++
			return nil
		}
		if strings.HasSuffix(name, ".part") || strings.HasSuffix(name, ".part.json") {
			sum.PartialFiles++
			return nil
		}
		sum.TotalFiles++

		if verify {
			if rawRec, rErr := os.ReadFile(ReceiptPath(path)); rErr == nil {
				sum.VerifyChecked++
				var rec Receipt
				if jErr := json.Unmarshal(rawRec, &rec); jErr != nil {
					sum.VerifyFailures = append(sum.VerifyFailures, fmt.Sprintf("%s: corrupt receipt %v", rel, jErr))
				} else if rec.SizeBytes != sz {
					sum.VerifyFailures = append(sum.VerifyFailures, fmt.Sprintf("%s: size expected %d got %d", rel, rec.SizeBytes, sz))
				} else {
					actual, _, hErr := FileSHA256(path)
					if hErr != nil {
						sum.VerifyFailures = append(sum.VerifyFailures, fmt.Sprintf("%s: %v", rel, hErr))
					} else if !strings.EqualFold(actual, rec.SHA256) {
						sum.VerifyFailures = append(sum.VerifyFailures, fmt.Sprintf("%s: sha256 expected %s got %s", rel, rec.SHA256, actual))
					}
				}
			}
		}
		return nil
	})
	return sum, err
}
