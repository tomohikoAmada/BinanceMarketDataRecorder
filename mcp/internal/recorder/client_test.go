package recorder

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
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tomohikoAmada/BinanceMarketDataMCP/internal/cache"
	"github.com/tomohikoAmada/BinanceMarketDataMCP/internal/config"
)

func shaHex(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func TestSyncPlanMaterializeAndOfflinePinned(t *testing.T) {
	catBytes := []byte("sqlite-placeholder-bytes")
	catSHA := shaHex(catBytes)
	raw1 := []byte("chunk1-zst-payload")
	raw1SHA := shaHex(raw1)
	raw2 := []byte("chunk2-zst-payload")
	raw2SHA := shaHex(raw2)
	man1 := []byte(`{"archive_manifest_schema_version":"external-archive-manifest.v1","chunk_id":"c1"}`)
	man2 := []byte(`{"archive_manifest_schema_version":"external-archive-manifest.v1","chunk_id":"c2"}`)

	partJSON, _ := json.Marshal(PartitionMetadata{
		SchemaVersion:         "partition.v1",
		Market:                "usdm",
		PartitionID:           "p1",
		State:                 "open",
		IsCold:                false,
		CreatedAtUTCNS:        1000,
		ReceiveTimeUTCRangeNS: TimeRangeNS{Min: 1000, Max: 5000},
	})
	availJSON, _ := json.Marshal(AvailabilityMetadata{
		Market:      "usdm",
		PartitionID: "p1",
		Gaps:        []map[string]any{{"gap_id": "g1"}},
	})

	chunksLines := []string{
		`{"chunk_id":"c0-base","market":"usdm","stream":"depth","state":"LOCAL_DELETED","ready":true,"storage_id":"s1","target_relative_path":"raw/c0.bmdr.zst","external_manifest_relative_path":"manifests/c0.archive-manifest.json","archive_url_path":"archive/s1/raw/c0.bmdr.zst","manifest_url_path":"archive/s1/manifests/c0.archive-manifest.json","stored_bytes":` + fmt.Sprint(len(raw1)) + `,"stored_sha256":"` + raw1SHA + `","uncompressed_bytes":100,"created_at_utc_ns":1000,"updated_at_utc_ns":1500}`,
		`{"chunk_id":"c2-win","market":"usdm","stream":"depth","state":"LOCAL_DELETED","ready":true,"storage_id":"s1","target_relative_path":"raw/c2.bmdr.zst","external_manifest_relative_path":"manifests/c2.archive-manifest.json","archive_url_path":"archive/s1/raw/c2.bmdr.zst","manifest_url_path":"archive/s1/manifests/c2.archive-manifest.json","stored_bytes":` + fmt.Sprint(len(raw2)) + `,"stored_sha256":"` + raw2SHA + `","uncompressed_bytes":200,"created_at_utc_ns":2500,"updated_at_utc_ns":3500}`,
		`{"chunk_id":"c3-pending","market":"usdm","stream":"depth","state":"ACTIVE","ready":false,"pending_reason":"active_chunk","created_at_utc_ns":3600,"updated_at_utc_ns":4000}`,
	}
	chunksBytes := []byte(strings.Join(chunksLines, "\n") + "\n")

	manifestDoc := ExportManifest{
		SchemaVersion:  "mcp-export.v1",
		RevisionID:     "rev-test-1",
		GeneratedAtUTC: "2026-11-15T10:00:00Z",
		Partitions: []PartitionManifest{
			{
				Market:      "usdm",
				PartitionID: "p1",
				Files: map[string]ArtifactRef{
					"catalog_sqlite":    {Bytes: int64(len(catBytes)), SHA256: catSHA, URLPath: "export/p1/catalog.sqlite"},
					"chunks_jsonl":      {Bytes: int64(len(chunksBytes)), SHA256: shaHex(chunksBytes), URLPath: "export/p1/chunks.jsonl"},
					"availability_json": {Bytes: int64(len(availJSON)), SHA256: shaHex(availJSON), URLPath: "export/p1/availability.json"},
					"partition_json":    {Bytes: int64(len(partJSON)), SHA256: shaHex(partJSON), URLPath: "export/p1/partition.json"},
				},
			},
		},
	}
	manifestBytes, _ := json.Marshal(manifestDoc)
	latestBytes, _ := json.Marshal(LatestIndex{
		SchemaVersion:   "mcp-export.v1",
		RevisionID:      "rev-test-1",
		GeneratedAtUTC:  "2026-11-15T10:00:00Z",
		ManifestRelPath: "revisions/rev-test-1/manifest.json",
		ManifestURLPath: "export/revisions/rev-test-1/manifest.json",
		ManifestSHA256:  shaHex(manifestBytes),
		PartitionCount:  1,
		Counts:          map[string]int{"ready": 2, "pending": 1, "gaps": 1},
	})

	routes := map[string][]byte{
		"/export/latest.json":                     latestBytes,
		"/export/revisions/rev-test-1/manifest.json": manifestBytes,
		"/export/p1/catalog.sqlite":               catBytes,
		"/export/p1/chunks.jsonl":                 chunksBytes,
		"/export/p1/availability.json":            availJSON,
		"/export/p1/partition.json":               partJSON,
		"/archive/s1/raw/c0.bmdr.zst":             raw1,
		"/archive/s1/manifests/c0.archive-manifest.json": man1,
		"/archive/s1/raw/c2.bmdr.zst":             raw2,
		"/archive/s1/manifests/c2.archive-manifest.json": man2,
	}

	var privHits, httpsHits, leakedHeader atomic.Int32
	privSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := privHits.Add(1)
		if r.Header.Get("CF-Access-Client-Id") != "" {
			leakedHeader.Add(1)
		}
		// Force fallback to HTTPS for chunks.jsonl once to exercise dual-path fallback!
		if r.URL.Path == "/export/p1/chunks.jsonl" && n > 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if body, ok := routes[r.URL.Path]; ok {
			_, _ = w.Write(body)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer privSrv.Close()

	httpsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpsHits.Add(1)
		if r.Header.Get("CF-Access-Client-Id") != "cid-test" || r.Header.Get("CF-Access-Client-Secret") != "csec-test" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if body, ok := routes[r.URL.Path]; ok {
			_, _ = w.Write(body)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer httpsSrv.Close()

	dataDir := t.TempDir()
	cfg := &config.Config{
		DataDir:            dataDir,
		RecorderPrivateURL: privSrv.URL,
		RecorderHTTPSURL:   httpsSrv.URL,
		AccessCreds:        config.AccessCredentials{ClientID: "cid-test", ClientSecret: "csec-test"},
		HTTPTimeout:        5 * time.Second,
	}
	if err := cfg.EnsureDirectories(); err != nil {
		t.Fatal(err)
	}
	hp := func(rawURL string) map[string]string {
		if strings.HasPrefix(rawURL, httpsSrv.URL) {
			return map[string]string{
				"CF-Access-Client-Id":     cfg.AccessCreds.ClientID,
				"CF-Access-Client-Secret": cfg.AccessCreds.ClientSecret,
			}
		}
		return nil
	}
	mgr := cache.NewManager(dataDir, &http.Client{Timeout: 5 * time.Second}, 2, 0, hp)
	cl := NewClient(cfg, mgr)

	snap, err := cl.SyncSnapshot(context.Background(), "", false)
	if err != nil {
		t.Fatalf("SyncSnapshot failed: %v", err)
	}
	if leakedHeader.Load() != 0 {
		t.Fatalf("CF-Access header leaked to private URL %d times", leakedHeader.Load())
	}
	if httpsHits.Load() == 0 {
		t.Fatal("expected fallback to HTTPS Access endpoint when private returned 503")
	}

	plan, err := cl.PlanQuery(snap, "usdm", []string{"depth"}, 2000, 4500, true)
	if err != nil {
		t.Fatalf("PlanQuery failed: %v", err)
	}
	// c0-base (pre-start baseline) + c2-win = 2 ready chunks, and c3-pending = 1 pending omitted, gap = 1.
	if plan.ReadyChunksMatched != 2 || plan.PendingOmittedCount != 1 || plan.GapCount != 1 {
		t.Fatalf("unexpected plan counts: %+v", plan)
	}

	// Budget guard must trigger cleanly before download when maxDownloadBytes is tiny.
	if err := cl.MaterializePlan(context.Background(), plan, false, 5); err == nil {
		t.Fatal("expected download cap error")
	}

	if err := cl.MaterializePlan(context.Background(), plan, false, 1024*1024); err != nil {
		t.Fatalf("MaterializePlan failed: %v", err)
	}

	// Offline pinned revision must hit cache with ZERO network requests.
	prevPriv := privHits.Load()
	prevHTTPS := httpsHits.Load()
	offSnap, err := cl.SyncSnapshot(context.Background(), "rev-test-1", true)
	if err != nil {
		t.Fatalf("offline SyncSnapshot failed: %v", err)
	}
	offPlan, err := cl.PlanQuery(offSnap, "usdm", []string{"depth"}, 2000, 4500, true)
	if err != nil {
		t.Fatalf("offline PlanQuery failed: %v", err)
	}
	if offPlan.AlreadyCachedChunks != 2 || offPlan.DownloadChunks != 0 {
		t.Fatalf("expected all chunks already cached offline: %+v", offPlan)
	}
	if err := cl.MaterializePlan(context.Background(), offPlan, true, 0); err != nil {
		t.Fatalf("offline MaterializePlan failed: %v", err)
	}
	if privHits.Load() != prevPriv || httpsHits.Load() != prevHTTPS {
		t.Fatalf("offline pinned flow hit network unexpectedly: priv %d->%d https %d->%d", prevPriv, privHits.Load(), prevHTTPS, httpsHits.Load())
	}
}

func TestM6APlanQueryOrderbookMultiBridgeCrossPartitionAndSymbolFilter(t *testing.T) {
	dataDir := t.TempDir()
	cfg := &config.Config{DataDir: dataDir, HTTPTimeout: 5 * time.Second}
	if err := cfg.EnsureDirectories(); err != nil {
		t.Fatal(err)
	}
	mgr := cache.NewManager(dataDir, &http.Client{Timeout: 5 * time.Second}, 1, 0, nil)
	cl := NewClient(cfg, mgr)

	p0Chunks := filepath.Join(dataDir, "p0_chunks.jsonl")
	p1Chunks := filepath.Join(dataDir, "p1_chunks.jsonl")

	// p0 (closed prior day): holds a pre-midnight BTCUSDT snapshot chunk in rest_observations
	// and a bridging diff_depth chunk, PLUS an ETHUSDT diff_depth chunk that must be filtered out.
	p0Lines := []string{
		`{"chunk_id":"snap-btc-prevday","market":"usdm","symbol":"BTCUSDT","stream":"rest_observations","state":"ARCHIVED_VERIFIED","ready":true,"storage_id":"s1","target_relative_path":"raw/snap.bmdr.zst","external_manifest_relative_path":"manifests/snap.json","archive_url_path":"a/r/snap","manifest_url_path":"a/m/snap","stored_bytes":100,"stored_sha256":"abc","uncompressed_bytes":200,"created_at_utc_ns":9500,"updated_at_utc_ns":9600,"receive_time_utc_range_ns":{"min":850,"max":900},"sequence_ranges":{"lastUpdateId":{"min":500,"max":500}}}`,
		`{"chunk_id":"diff-btc-bridge-1","market":"usdm","symbol":"BTCUSDT","stream":"diff_depth","state":"ARCHIVED_VERIFIED","ready":true,"storage_id":"s1","target_relative_path":"raw/db1.bmdr.zst","external_manifest_relative_path":"manifests/db1.json","archive_url_path":"a/r/db1","manifest_url_path":"a/m/db1","stored_bytes":100,"stored_sha256":"abc","uncompressed_bytes":200,"created_at_utc_ns":900,"updated_at_utc_ns":980,"receive_time_utc_range_ns":{"min":860,"max":990}}`,
		`{"chunk_id":"diff-eth-other","market":"usdm","symbol":"ETHUSDT","stream":"diff_depth","state":"ARCHIVED_VERIFIED","ready":true,"storage_id":"s1","target_relative_path":"raw/de1.bmdr.zst","external_manifest_relative_path":"manifests/de1.json","archive_url_path":"a/r/de1","manifest_url_path":"a/m/de1","stored_bytes":100,"stored_sha256":"abc","uncompressed_bytes":200,"created_at_utc_ns":900,"updated_at_utc_ns":980,"receive_time_utc_range_ns":{"min":860,"max":990}}`,
	}
	// p1 (open current day): holds two bridging diff_depth chunks before startNS=2000, an in-window chunk [2000, 3000),
	// a non-snapshot rest_observations chunk before startNS (without lastUpdateId), and an ACTIVE chunk with stream=null.
	p1Lines := []string{
		`{"chunk_id":"diff-btc-bridge-2","market":"usdm","symbol":"BTCUSDT","stream":"diff_depth","state":"ARCHIVED_VERIFIED","ready":true,"storage_id":"s1","target_relative_path":"raw/db2.bmdr.zst","external_manifest_relative_path":"manifests/db2.json","archive_url_path":"a/r/db2","manifest_url_path":"a/m/db2","stored_bytes":100,"stored_sha256":"abc","uncompressed_bytes":200,"created_at_utc_ns":1000,"updated_at_utc_ns":1500,"receive_time_utc_range_ns":{"min":1000,"max":1499}}`,
		`{"chunk_id":"diff-btc-bridge-3","market":"usdm","symbol":"BTCUSDT","stream":"diff_depth","state":"ARCHIVED_VERIFIED","ready":true,"storage_id":"s1","target_relative_path":"raw/db3.bmdr.zst","external_manifest_relative_path":"manifests/db3.json","archive_url_path":"a/r/db3","manifest_url_path":"a/m/db3","stored_bytes":100,"stored_sha256":"abc","uncompressed_bytes":200,"created_at_utc_ns":1500,"updated_at_utc_ns":1999,"receive_time_utc_range_ns":{"min":1500,"max":1999}}`,
		`{"chunk_id":"diff-btc-window","market":"usdm","symbol":"BTCUSDT","stream":"diff_depth","state":"ARCHIVED_VERIFIED","ready":true,"storage_id":"s1","target_relative_path":"raw/dbw.bmdr.zst","external_manifest_relative_path":"manifests/dbw.json","archive_url_path":"a/r/dbw","manifest_url_path":"a/m/dbw","stored_bytes":100,"stored_sha256":"abc","uncompressed_bytes":200,"created_at_utc_ns":2000,"updated_at_utc_ns":2900,"receive_time_utc_range_ns":{"min":2000,"max":2900}}`,
		`{"chunk_id":"active-unknown-stream","market":"usdm","stream":null,"state":"ACTIVE","ready":false,"pending_reason":"active_chunk","created_at_utc_ns":2800,"updated_at_utc_ns":2950}`,
	}
	if err := os.WriteFile(p0Chunks, []byte(strings.Join(p0Lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p1Chunks, []byte(strings.Join(p1Lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	snap := &SyncedSnapshot{
		RevisionID: "rev-m6a",
		Partitions: []LoadedPartition{
			{
				Manifest:     PartitionManifest{Market: "usdm", PartitionID: "2026-11-14"},
				Metadata:     PartitionMetadata{Market: "usdm", PartitionID: "2026-11-14", State: "closed", ReceiveTimeUTCRangeNS: TimeRangeNS{Min: 100, Max: 999}},
				Availability: AvailabilityMetadata{Market: "usdm", PartitionID: "2026-11-14", RecordedSymbols: []string{"BTCUSDT", "ETHUSDT"}},
				ChunksPath:   p0Chunks,
			},
			{
				Manifest:     PartitionManifest{Market: "usdm", PartitionID: "2026-11-15"},
				Metadata:     PartitionMetadata{Market: "usdm", PartitionID: "2026-11-15", State: "open", ReceiveTimeUTCRangeNS: TimeRangeNS{Min: 1000, Max: 3000}},
				Availability: AvailabilityMetadata{Market: "usdm", PartitionID: "2026-11-15", RecordedSymbols: []string{"BTCUSDT"}},
				ChunksPath:   p1Chunks,
			},
		},
	}

	plan, err := cl.PlanQueryWithOptions(snap, PlanOptions{
		Market:                   "usdm",
		Streams:                  []string{"diff_depth", "rest_observations"},
		Symbols:                  []string{"BTCUSDT", "DOGEUSDT"},
		StartUTCNS:               2000,
		EndUTCNS:                 3000,
		IncludePrecedingBaseline: true,
		OrderbookMode:            true,
	})
	if err != nil {
		t.Fatalf("PlanQueryWithOptions failed: %v", err)
	}

	var gotIDs []string
	for _, pc := range plan.PlannedChunks {
		gotIDs = append(gotIDs, pc.Chunk.ChunkID)
	}
	wantIDs := []string{
		"snap-btc-prevday",
		"diff-btc-bridge-1",
		"diff-btc-bridge-2",
		"diff-btc-bridge-3",
		"diff-btc-window",
	}
	if !reflect.DeepEqual(gotIDs, wantIDs) {
		t.Fatalf("planned chunk order/set mismatch:\n got=%v\nwant=%v", gotIDs, wantIDs)
	}
	if plan.PendingUnknownStreamCount != 1 || plan.PendingOmittedCount != 1 {
		t.Fatalf("expected active null-stream chunk to be tracked as pending: %+v", plan)
	}
	if !reflect.DeepEqual(plan.UnrecordedSymbols, []string{"DOGEUSDT"}) {
		t.Fatalf("expected DOGEUSDT unrecorded, got %+v", plan.UnrecordedSymbols)
	}
}

func TestM6R1PlanOverlappingSnapshotTwoPartitionWalkbackAndExchangeTime(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir, HTTPTimeout: 5 * time.Second}
	if err := cfg.EnsureDirectories(); err != nil {
		t.Fatal(err)
	}
	cl := NewClient(cfg, cache.NewManager(dir, nil, 1, 0, nil))

	makeChunk := func(id, stream string, lo, hi int64) ChunkEntry {
		sym := "BTCUSDT"
		st := "store"
		rawRel := id + ".raw"
		manRel := id + ".json"
		sha := "a"
		sz := int64(1)
		ch := ChunkEntry{
			ChunkID:                 id,
			Market:                  "um_perpetual",
			Symbol:                  &sym,
			Stream:                  stream,
			Ready:                   true,
			StorageID:               &st,
			TargetRelativePath:      &rawRel,
			ExternalManifestRelPath: &manRel,
			ArchiveURLPath:          &rawRel,
			ManifestURLPath:         &manRel,
			StoredSHA256:            &sha,
			StoredBytes:             &sz,
			CreatedAtUTCNS:          lo,
			UpdatedAtUTCNS:          hi,
			ReceiveTimeUTCRangeNS:   &TimeRangeNS{Min: lo, Max: hi},
		}
		if stream == "rest_observations" {
			ch.SequenceRanges = map[string]any{"lastUpdateId": map[string]any{"min": 100, "max": 100}}
		}
		return ch
	}
	makePart := func(id, state string, lo, hi int64, chunks []ChunkEntry) LoadedPartition {
		path := filepath.Join(dir, id+".jsonl")
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		enc := json.NewEncoder(f)
		for _, ch := range chunks {
			if err := enc.Encode(ch); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		return LoadedPartition{
			Manifest:     PartitionManifest{Market: "usdm", PartitionID: id},
			Metadata:     PartitionMetadata{State: state, ReceiveTimeUTCRangeNS: TimeRangeNS{Min: lo, Max: hi}},
			ChunksPath:   path,
			Availability: AvailabilityMetadata{RecordedSymbols: []string{"BTCUSDT"}},
		}
	}
	chunkIDs := func(plan *QueryPlan) []string {
		out := make([]string, 0, len(plan.PlannedChunks))
		for _, pc := range plan.PlannedChunks {
			out = append(out, pc.Chunk.ChunkID)
		}
		return out
	}

	// 1. Overlapping REST snapshot chunk [50, 250] across start=200 must bridge all pre-start diff_depth chunks.
	overlapPart := makePart("overlap", "open", 10, 400, []ChunkEntry{
		makeChunk("baseline_in_overlapping_rest", "rest_observations", 50, 250),
		makeChunk("bridge1", "diff_depth", 60, 110),
		makeChunk("bridge2", "diff_depth", 111, 150),
		makeChunk("bridge3", "diff_depth", 151, 199),
		makeChunk("window", "diff_depth", 200, 310),
	})
	plan1, err := cl.PlanQueryWithOptions(&SyncedSnapshot{Partitions: []LoadedPartition{overlapPart}}, PlanOptions{
		Market:                   "usdm",
		Streams:                  []string{"rest_observations", "diff_depth"},
		Symbols:                  []string{"BTCUSDT"},
		StartUTCNS:               200,
		EndUTCNS:                 300,
		IncludePrecedingBaseline: true,
		OrderbookMode:            true,
	})
	if err != nil {
		t.Fatal(err)
	}
	wantOverlap := []string{"baseline_in_overlapping_rest", "bridge1", "bridge2", "bridge3", "window"}
	if got := chunkIDs(plan1); !reflect.DeepEqual(got, wantOverlap) {
		t.Fatalf("overlapping baseline plan mismatch:\n got=%v\nwant=%v", got, wantOverlap)
	}

	// 2. Late trade whose exchange time (149ms) is before end (150ms) even though receive partition starts at 151ms.
	late := makeChunk("late_trade", "agg_trade", 151000000, 160000000)
	late.ExchangeTimeRanges = map[string]TimeRangeNS{"exchange_trade_time": {Min: 149, Max: 149}}
	laterPart := makePart("later_partition", "open", 151000000, 160000000, []ChunkEntry{late})
	plan2, err := cl.PlanQueryWithOptions(&SyncedSnapshot{Partitions: []LoadedPartition{laterPart}}, PlanOptions{
		Market:             "usdm",
		Streams:            []string{"agg_trade"},
		Symbols:            []string{"BTCUSDT"},
		StartUTCNS:         100000000,
		EndUTCNS:           150000000,
		PreferExchangeTime: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := chunkIDs(plan2); !reflect.DeepEqual(got, []string{"late_trade"}) {
		t.Fatalf("PreferExchangeTime late-trade plan mismatch: got=%v want=[late_trade]", got)
	}

	// 3. Baseline snapshot located two partitions earlier (through an intermediate bridge-only partition).
	p0 := makePart("baseline_partition", "closed", 10, 90, []ChunkEntry{
		makeChunk("old_baseline", "rest_observations", 10, 30),
		makeChunk("old_bridge", "diff_depth", 20, 90),
	})
	p1 := makePart("middle_partition", "closed", 100, 190, []ChunkEntry{
		makeChunk("middle_bridge", "diff_depth", 100, 190),
	})
	p2 := makePart("query_partition", "open", 200, 400, []ChunkEntry{
		makeChunk("new_bridge", "diff_depth", 200, 400),
	})
	plan3, err := cl.PlanQueryWithOptions(&SyncedSnapshot{Partitions: []LoadedPartition{p0, p1, p2}}, PlanOptions{
		Market:                   "usdm",
		Streams:                  []string{"diff_depth", "rest_observations"},
		Symbols:                  []string{"BTCUSDT"},
		StartUTCNS:               300,
		EndUTCNS:                 400,
		IncludePrecedingBaseline: true,
		OrderbookMode:            true,
	})
	if err != nil {
		t.Fatal(err)
	}
	wantWalk := []string{"old_baseline", "old_bridge", "middle_bridge", "new_bridge"}
	if got := chunkIDs(plan3); !reflect.DeepEqual(got, wantWalk) {
		t.Fatalf("multi-partition baseline walkback mismatch:\n got=%v\nwant=%v", got, wantWalk)
	}
}

func ptr[T any](v T) *T { return &v }

func TestM6D2_PreferExchangeTime_UnknownRetention_Hydration_And_OfflineOmit(t *testing.T) {
	dir := t.TempDir()
	var manServer *httptest.Server
	remoteManBytes := []byte(`{"raw_manifest":{"symbol":"BTCUSDT","exchange_time_ranges":{"exchange_trade_time":{"min":160,"max":170}}}}`)
	remoteRawBytes := []byte("remote-raw-payload")
	var hits atomic.Int32
	manServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/man/remote_disjoint.json":
			_, _ = w.Write(remoteManBytes)
		case "/raw/remote_disjoint.raw":
			_, _ = w.Write(remoteRawBytes)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer manServer.Close()

	cfg := &config.Config{DataDir: dir, RecorderHTTPSURL: manServer.URL}
	cl := NewClient(cfg, cache.NewManager(dir, manServer.Client(), 1, 0, nil))

	makeChunkAt := func(id string, recvLo, recvHi int64) ChunkEntry {
		return ChunkEntry{
			ChunkID:                 id,
			Market:                  "um_perpetual",
			Symbol:                  ptr("BTCUSDT"),
			Stream:                  "agg_trade",
			Ready:                   true,
			StorageID:               ptr("store"),
			TargetRelativePath:      ptr(id + ".raw"),
			ExternalManifestRelPath: ptr(id + ".json"),
			ArchiveURLPath:          ptr("/raw/" + id + ".raw"),
			ManifestURLPath:         ptr("/man/" + id + ".json"),
			StoredSHA256:            ptr(fmt.Sprintf("%x", sha256.Sum256([]byte(id)))),
			StoredBytes:             ptr(int64(len(id))),
			CreatedAtUTCNS:          recvLo,
			UpdatedAtUTCNS:          recvHi,
			ReceiveTimeUTCRangeNS:   &TimeRangeNS{Min: recvLo, Max: recvHi},
		}
	}
	makePartAt := func(pid, state string, lo, hi int64, chunks []ChunkEntry) LoadedPartition {
		p := filepath.Join(dir, pid+".chunks.jsonl")
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		enc := json.NewEncoder(f)
		for _, ch := range chunks {
			if err := enc.Encode(ch); err != nil {
				t.Fatal(err)
			}
		}
		_ = f.Close()
		return LoadedPartition{
			Manifest:     PartitionManifest{Market: "usdm", PartitionID: pid},
			Metadata:     PartitionMetadata{State: state, ReceiveTimeUTCRangeNS: TimeRangeNS{Min: lo, Max: hi}},
			ChunksPath:   p,
			Availability: AvailabilityMetadata{RecordedSymbols: []string{"BTCUSDT"}},
		}
	}

	// 1. Unknown exchange_time_ranges on receive-only chunk MUST be retained, not pruned by ReceiveTimeUTCRangeNS.
	unknownLate := makeChunkAt("unknown_late", 151_000_000, 160_000_000)

	// 2. Chunk with missing chunks.jsonl ExchangeTimeRanges, but cached local .archive-manifest.json has disjoint exchange time [155, 160].
	hydratedDisjoint := makeChunkAt("hydrated_disjoint", 151_000_000, 160_000_000)
	localManPath, _ := cl.CacheMgr.PathFor("recorder", "storage", "store", "hydrated_disjoint.json")
	_ = os.MkdirAll(filepath.Dir(localManPath), 0o755)
	_ = os.WriteFile(localManPath, []byte(`{"raw_manifest":{"symbol":"BTCUSDT","exchange_time_ranges":{"exchange_trade_time":{"min":155,"max":160}}}}`), 0o644)

	// 3. Delayed 48h receive chunk whose exchange time overlaps [100ms, 150ms) MUST NOT be skipped by 24h receive tolerance.
	const hourNS = int64(time.Hour)
	delayed48h := makeChunkAt("delayed_48h", 48*hourNS, 49*hourNS)
	delayed48h.ExchangeTimeRanges = map[string]TimeRangeNS{"exchange_trade_time": {Min: 149, Max: 149}}

	// 4. Known disjoint exchange time chunk [155, 160] is pruned deterministically.
	knownDisjoint := makeChunkAt("known_disjoint", 120_000_000, 160_000_000)
	knownDisjoint.ExchangeTimeRanges = map[string]TimeRangeNS{"exchange_trade_time": {Min: 155, Max: 160}}

	part1 := makePartAt("p_late", "open", 151_000_000, 160_000_000, []ChunkEntry{unknownLate, hydratedDisjoint, knownDisjoint})
	part2 := makePartAt("p_48h", "closed", 48*hourNS, 49*hourNS, []ChunkEntry{delayed48h})

	opts := PlanOptions{
		Market:             "usdm",
		Streams:            []string{"agg_trade"},
		Symbols:            []string{"BTCUSDT"},
		StartUTCNS:         100_000_000,
		EndUTCNS:           150_000_000,
		PreferExchangeTime: true,
	}
	plan, err := cl.PlanQueryWithOptions(&SyncedSnapshot{Partitions: []LoadedPartition{part1, part2}}, opts)
	if err != nil {
		t.Fatal(err)
	}
	gotIDs := make([]string, 0, len(plan.PlannedChunks))
	for _, pc := range plan.PlannedChunks {
		gotIDs = append(gotIDs, pc.Chunk.ChunkID)
	}
	wantIDs := []string{"delayed_48h", "unknown_late"}
	if !reflect.DeepEqual(gotIDs, wantIDs) {
		t.Fatalf("PreferExchangeTime unknown/delayed retention mismatch: got=%v want=%v", gotIDs, wantIDs)
	}
	if plan.SelectionTimeBasis != "exchange_time" || plan.UnknownExchangeRangeChunks != 1 || plan.HasExchangeTimeMetadata {
		t.Fatalf("unexpected plan metadata: basis=%q unknown=%d hasEx=%v", plan.SelectionTimeBasis, plan.UnknownExchangeRangeChunks, plan.HasExchangeTimeMetadata)
	}

	// 5. HydrateMissingManifests downloads small .archive-manifest.json and re-plan prunes remote_disjoint cleanly.
	remoteDisjoint := makeChunkAt("remote_disjoint", 151_000_000, 160_000_000)
	partRemote := makePartAt("p_remote", "open", 151_000_000, 160_000_000, []ChunkEntry{remoteDisjoint})
	planBefore, err := cl.PlanQueryWithOptions(&SyncedSnapshot{Partitions: []LoadedPartition{partRemote}}, opts)
	if err != nil || len(planBefore.PlannedChunks) != 1 {
		t.Fatalf("expected remote_disjoint conservatively retained before manifest hydration: err=%v len=%d", err, len(planBefore.PlannedChunks))
	}
	fetched, err := cl.HydrateMissingManifests(context.Background(), planBefore, false)
	if err != nil || fetched != 1 {
		t.Fatalf("expected HydrateMissingManifests to fetch 1 manifest, got fetched=%d err=%v", fetched, err)
	}
	planAfter, err := cl.PlanQueryWithOptions(&SyncedSnapshot{Partitions: []LoadedPartition{partRemote}}, opts)
	if err != nil || len(planAfter.PlannedChunks) != 0 {
		t.Fatalf("expected re-plan after manifest hydration to prune remote_disjoint, got len=%d err=%v", len(planAfter.PlannedChunks), err)
	}

	// 6. MaterializePlan in offline mode omits uncached ConservativeUnknown chunks when cached chunk is present.
	cachedRawPath, _ := cl.CacheMgr.PathFor("recorder", "storage", "store", "delayed_48h.raw")
	cachedManPath, _ := cl.CacheMgr.PathFor("recorder", "storage", "store", "delayed_48h.json")
	_ = os.MkdirAll(filepath.Dir(cachedRawPath), 0o755)
	_ = os.WriteFile(cachedRawPath, []byte("delayed_48h"), 0o644)
	_ = os.WriteFile(cachedManPath, []byte(`{}`), 0o644)
	_ = cache.WriteReceipt(cachedRawPath, cache.Receipt{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("delayed_48h"))), SizeBytes: int64(len("delayed_48h")), OfflineOK: true})
	_ = cache.WriteReceipt(cachedManPath, cache.Receipt{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("{}"))), SizeBytes: 2, OfflineOK: true})

	hitsBefore := hits.Load()
	if err := cl.MaterializePlan(context.Background(), plan, true, DefaultAutoDownloadCapBytes); err != nil {
		t.Fatalf("MaterializePlan offline with partial cached chunks failed: %v", err)
	}
	if hits.Load() != hitsBefore || plan.OmittedUnknownOfflineChunks != 1 || len(plan.PlannedChunks) != 1 || plan.PlannedChunks[0].Chunk.ChunkID != "delayed_48h" {
		t.Fatalf("unexpected offline materialization result: omitted=%d planned=%d hits=%d->%d", plan.OmittedUnknownOfflineChunks, len(plan.PlannedChunks), hitsBefore, hits.Load())
	}
}

func TestM6Q1_ScopedSyncAndDeferredCatalogIsolation(t *testing.T) {
	rawBytes := []byte("chunk-raw")
	manBytes := []byte(`{"raw_manifest":{"symbol":"BTCUSDT"}}`)
	rawSHA := shaHex(rawBytes)
	routes := map[string][]byte{
		"/archive/usdm/raw/c1": rawBytes,
		"/archive/usdm/man/c1": manBytes,
	}
	manifest := ExportManifest{RevisionID: "rev-q1", Partitions: []PartitionManifest{}}

	addPart := func(market, pid, state string, lo, hi int64, withChunk bool) {
		part := PartitionManifest{Market: market, PartitionID: pid, Files: map[string]ArtifactRef{}}
		meta, _ := json.Marshal(PartitionMetadata{
			Market: market, PartitionID: pid, State: state,
			ReceiveTimeUTCRangeNS: TimeRangeNS{Min: lo, Max: hi},
		})
		avail, _ := json.Marshal(AvailabilityMetadata{Market: market, PartitionID: pid, RecordedSymbols: []string{"BTCUSDT"}})
		var chunks []byte
		if withChunk {
			sym := "BTCUSDT"
			sid := "s1"
			sz := int64(len(rawBytes))
			rawPath := "raw/c1"
			manPath := "man/c1"
			arcURL := "archive/" + market + "/raw/c1"
			mURL := "archive/" + market + "/man/c1"
			line, _ := json.Marshal(ChunkEntry{
				ChunkID:                 pid + "-chunk",
				Market:                  "um_perpetual",
				Symbol:                  &sym,
				Stream:                  "diff_depth",
				Ready:                   true,
				StorageID:               &sid,
				TargetRelativePath:      &rawPath,
				ExternalManifestRelPath: &manPath,
				ArchiveURLPath:          &arcURL,
				ManifestURLPath:         &mURL,
				StoredBytes:             &sz,
				StoredSHA256:            &rawSHA,
				CreatedAtUTCNS:          lo,
				UpdatedAtUTCNS:          hi,
				ReceiveTimeUTCRangeNS:   &TimeRangeNS{Min: lo, Max: hi},
			})
			chunks = append(line, '\n')
			routes["/"+arcURL] = rawBytes
			routes["/"+mURL] = manBytes
		}
		for name, body := range map[string][]byte{
			"partition_json":    meta,
			"availability_json": avail,
			"chunks_jsonl":      chunks,
			"catalog_sqlite":    []byte("sqlite-" + pid),
		} {
			uPath := "/export/" + market + "/" + pid + "/" + name
			routes[uPath] = body
			part.Files[name] = ArtifactRef{Bytes: int64(len(body)), SHA256: shaHex(body), URLPath: strings.TrimPrefix(uPath, "/")}
		}
		manifest.Partitions = append(manifest.Partitions, part)
	}
	addPart("spot", "spot-open", "open", 1, 500, true)
	addPart("usdm", "usdm-old", "closed", 1, 500, true)
	addPart("usdm", "usdm-today", "open", 1000, 2000, true)
	routes["/export/revisions/rev-q1/manifest.json"], _ = json.Marshal(manifest)

	var reqPaths []string
	failOldCatalog := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqPaths = append(reqPaths, r.URL.Path)
		// Unrelated Spot partition and unrelated today USDM catalog always return 504!
		if strings.HasPrefix(r.URL.Path, "/export/spot/") ||
			strings.HasPrefix(r.URL.Path, "/export/usdm/usdm-today/catalog_sqlite") ||
			strings.HasPrefix(r.URL.Path, "/export/usdm/usdm-today/chunks_jsonl") {
			w.WriteHeader(http.StatusGatewayTimeout)
			return
		}
		if failOldCatalog && r.URL.Path == "/export/usdm/usdm-old/catalog_sqlite" {
			w.WriteHeader(http.StatusGatewayTimeout)
			return
		}
		body, ok := routes[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	cfg := &config.Config{DataDir: t.TempDir(), RecorderHTTPSURL: srv.URL, HTTPTimeout: 5 * time.Second}
	cl := NewClient(cfg, cache.NewManager(cfg.DataDir, srv.Client(), 1, 0, nil))

	// 1. Scoped USD-M sync for old window [100, 400) ignores Spot 504 AND skips today's future catalog/chunks!
	snap, err := cl.SyncSnapshotWithOptions(context.Background(), "rev-q1", false, SyncOptions{
		Market:             "usdm",
		EndUTCNS:           400,
		PreferExchangeTime: false,
	})
	if err != nil {
		t.Fatalf("scoped usdm sync should succeed despite broken spot and future today partition: %v", err)
	}
	for _, p := range reqPaths {
		if strings.HasPrefix(p, "/export/spot/") || strings.Contains(p, "catalog_sqlite") {
			t.Fatalf("unexpected request during scoped metadata sync: %s", p)
		}
	}
	plan, err := cl.PlanQueryWithOptions(snap, PlanOptions{
		Market: "usdm", Streams: []string{"diff_depth"}, Symbols: []string{"BTCUSDT"}, StartUTCNS: 100, EndUTCNS: 400,
	})
	if err != nil || plan.ReadyChunksMatched != 1 || plan.PlannedChunks[0].Chunk.ChunkID != "usdm-old-chunk" {
		t.Fatalf("expected usdm-old-chunk planned cleanly, got plan=%+v err=%v", plan, err)
	}

	// 2. Selected partition catalog failure must fail loudly naming the selected partition.
	failOldCatalog = true
	if err := cl.MaterializePlan(context.Background(), plan, false, DefaultAutoDownloadCapBytes); err == nil || !strings.Contains(err.Error(), "usdm-old") {
		t.Fatalf("expected selected partition catalog error naming usdm-old, got %v", err)
	}
	failOldCatalog = false

	// 3. Materialize fetches ONLY usdm-old catalog_sqlite (never usdm-today), then offline replay works with 0 network!
	if err := cl.MaterializePlan(context.Background(), plan, false, DefaultAutoDownloadCapBytes); err != nil {
		t.Fatalf("expected selected MaterializePlan to succeed, got %v", err)
	}
	beforeOffline := len(reqPaths)
	offSnap, err := cl.SyncSnapshotWithOptions(context.Background(), "rev-q1", true, SyncOptions{
		Market:   "usdm",
		EndUTCNS: 400,
	})
	if err != nil {
		t.Fatalf("offline scoped sync with uncached usdm-today should succeed: %v", err)
	}
	offPlan, err := cl.PlanQueryWithOptions(offSnap, PlanOptions{
		Market: "usdm", Streams: []string{"diff_depth"}, Symbols: []string{"BTCUSDT"}, StartUTCNS: 100, EndUTCNS: 400,
	})
	if err != nil || offPlan.ReadyChunksMatched != 1 {
		t.Fatalf("offline plan failed: %+v err=%v", offPlan, err)
	}
	if err := cl.MaterializePlan(context.Background(), offPlan, true, DefaultAutoDownloadCapBytes); err != nil {
		t.Fatalf("offline materialize failed: %v", err)
	}
	if len(reqPaths) != beforeOffline {
		t.Fatalf("offline flow made network requests: %v", reqPaths[beforeOffline:])
	}
}

func TestM6Q3_BaselineSnapshotAvoidsRestChunkRewindAndKeepsPreSnapshotBridge(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir}
	cl := NewClient(cfg, cache.NewManager(dir, nil, 1, 0, nil))

	writePart := func(withSeqRange bool, depth4UMax int64) SyncedSnapshot {
		var lines []string
		add := func(id, stream string, lo, hi int64, seq map[string]any) {
			ch := map[string]any{
				"chunk_id": id, "market": "um_perpetual", "symbol": "BTCUSDT", "stream": stream,
				"ready": true, "storage_id": "s1", "target_relative_path": "raw/" + id,
				"external_manifest_relative_path": "man/" + id, "archive_url_path": "raw/" + id,
				"manifest_url_path": "man/" + id, "stored_bytes": 100, "stored_sha256": "abc",
				"created_at_utc_ns": lo, "updated_at_utc_ns": hi,
				"receive_time_utc_range_ns": map[string]int64{"min": lo, "max": hi},
			}
			if seq != nil {
				ch["sequence_ranges"] = seq
			}
			raw, _ := json.Marshal(ch)
			lines = append(lines, string(raw))
		}
		// Large spanning REST chunk [1..600] containing snapshots at t=1 and t=500 (lastUpdateId=500).
		add("rest-spanning", "rest_observations", 1, 600, map[string]any{"lastUpdateId": map[string]int64{"min": 100, "max": 500}})
		for i := 0; i < 7; i++ {
			lo, hi := int64(i*100+10), int64(i*100+99)
			var seq map[string]any
			if withSeqRange {
				uMax := hi
				if i == 4 {
					uMax = depth4UMax
				}
				seq = map[string]any{"u": map[string]int64{"min": lo, "max": uMax}}
			}
			add(fmt.Sprintf("depth-%d", i), "diff_depth", lo, hi, seq)
		}
		cp := filepath.Join(dir, fmt.Sprintf("chunks_%v_%d.jsonl", withSeqRange, depth4UMax))
		_ = os.WriteFile(cp, []byte(strings.Join(lines, "\n")+"\n"), 0o600)
		return SyncedSnapshot{
			RevisionID: "q3-rev",
			Partitions: []LoadedPartition{{
				Manifest:   PartitionManifest{Market: "usdm", PartitionID: "p"},
				Metadata:   PartitionMetadata{State: "open", ReceiveTimeUTCRangeNS: TimeRangeNS{Min: 1, Max: 800}},
				ChunksPath: cp,
			}},
		}
	}

	chunkIDs := func(p *QueryPlan) []string {
		out := make([]string, 0, len(p.PlannedChunks))
		for _, pc := range p.PlannedChunks {
			out = append(out, pc.Chunk.ChunkID)
		}
		return out
	}

	// Case A: Without sequence_ranges metadata, resolved snapshot at t=500 keeps single pre-snapshot chunk depth-4 + depth-5 + depth-6, pruning depth-0..3!
	snapNoSeq := writePart(false, 0)
	planNoSeq, err := cl.PlanQueryWithOptions(&snapNoSeq, PlanOptions{
		Market: "usdm", Symbols: []string{"BTCUSDT"}, Streams: []string{"diff_depth", "rest_observations"},
		StartUTCNS: 500, EndUTCNS: 650, IncludePrecedingBaseline: true, OrderbookMode: true,
		BaselineSnapshots: map[string]OrderbookBaselineHint{
			"BTCUSDT": {ReceiveTimeUTCNS: 500, LastUpdateID: 500, SourceChunkID: "rest-spanning"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	wantNoSeq := []string{"rest-spanning", "depth-4", "depth-5", "depth-6"}
	if got := chunkIDs(planNoSeq); !reflect.DeepEqual(got, wantNoSeq) {
		t.Fatalf("expected Stage 2 unindexed plan to keep single pre-snapshot diff chunk without rewinding to depth-0: got=%v want=%v", got, wantNoSeq)
	}

	// Case B: With sequence_ranges.u metadata where depth-4 bridges snapshot UID 500 (uMax=500 >= 500) despite receive_time < 500, depth-4 IS retained!
	snapBridge := writePart(true, 500)
	planBridge, err := cl.PlanQueryWithOptions(&snapBridge, PlanOptions{
		Market: "usdm", Symbols: []string{"BTCUSDT"}, Streams: []string{"diff_depth", "rest_observations"},
		StartUTCNS: 500, EndUTCNS: 650, IncludePrecedingBaseline: true, OrderbookMode: true,
		BaselineSnapshots: map[string]OrderbookBaselineHint{
			"BTCUSDT": {ReceiveTimeUTCNS: 500, LastUpdateID: 500, SourceChunkID: "rest-spanning"},
		},
	})
	if err != nil || !reflect.DeepEqual(chunkIDs(planBridge), wantNoSeq) {
		t.Fatalf("expected bridging pre-snapshot chunk depth-4 retained: got=%v err=%v", chunkIDs(planBridge), err)
	}

	// Case C: With sequence_ranges.u metadata where depth-4 ended strictly before UID 500 (uMax=490 < 500), even depth-4 is pruned cleanly!
	snapStale := writePart(true, 490)
	planStale, err := cl.PlanQueryWithOptions(&snapStale, PlanOptions{
		Market: "usdm", Symbols: []string{"BTCUSDT"}, Streams: []string{"diff_depth", "rest_observations"},
		StartUTCNS: 500, EndUTCNS: 650, IncludePrecedingBaseline: true, OrderbookMode: true,
		BaselineSnapshots: map[string]OrderbookBaselineHint{
			"BTCUSDT": {ReceiveTimeUTCNS: 500, LastUpdateID: 500, SourceChunkID: "rest-spanning"},
		},
	})
	wantStale := []string{"rest-spanning", "depth-5", "depth-6"}
	if err != nil || !reflect.DeepEqual(chunkIDs(planStale), wantStale) {
		t.Fatalf("expected stale pre-snapshot chunk depth-4 pruned via uMax: got=%v want=%v err=%v", chunkIDs(planStale), wantStale, err)
	}
}

func TestM7A_RecomputePlanObjectMetricsWritesBackSlice(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir, HTTPTimeout: 5 * time.Second}
	cl := NewClient(cfg, cache.NewManager(dir, http.DefaultClient, 1, 0, nil))
	rawBody := []byte("raw-bytes-a5")
	rawSHA := shaHex(rawBody)
	rawRel := filepath.Join("recorder", "storage", "s1", "raw", "c1.bmdr.zst")
	manRel := filepath.Join("recorder", "storage", "s1", "manifests", "c1.json")
	rawPath, _ := cl.CacheMgr.PathFor(rawRel)
	manPath, _ := cl.CacheMgr.PathFor(manRel)
	_ = os.MkdirAll(filepath.Dir(rawPath), 0o755)
	_ = os.MkdirAll(filepath.Dir(manPath), 0o755)
	_ = os.WriteFile(rawPath, rawBody, 0o644)
	_ = os.WriteFile(manPath, []byte(`{"ok":true}`), 0o644)
	_ = cache.WriteReceipt(rawPath, cache.Receipt{SHA256: rawSHA, SizeBytes: int64(len(rawBody))})
	_ = cache.WriteReceipt(manPath, cache.Receipt{SHA256: shaHex([]byte(`{"ok":true}`)), SizeBytes: 11})

	sz := int64(len(rawBody))
	plan := &QueryPlan{
		PlannedChunks: []PlannedChunk{{
			PartitionID:       "p1",
			LocalRawPath:      rawPath,
			LocalManifestPath: manPath,
			RawCached:         false,
			ManifestCached:    false,
			Chunk:             ChunkEntry{ChunkID: "c1", StoredSHA256: &rawSHA, StoredBytes: &sz},
		}},
	}
	cl.RecomputePlanObjectMetrics(plan)
	if !plan.PlannedChunks[0].RawCached || !plan.PlannedChunks[0].ManifestCached {
		t.Fatalf("expected RecomputePlanObjectMetrics to mutate slice in place, got %+v", plan.PlannedChunks[0])
	}
	if !cl.PlanAllObjectsCached(plan) {
		t.Fatalf("expected PlanAllObjectsCached true after recompute")
	}
}

func TestDoc21_PartitionPruningBeforeHTTPSkipsOutOfWindow403AndFailsInWindow403(t *testing.T) {
	// Window requested: [1000, 2000).
	// Partition p_in covers [1000, 1999] (in-window, HTTP 200).
	// Partition p_future covers [5000, 6000] (out-of-window, returns 403 if touched!).
	// Partition p_past covers [100, 500] (out-of-window, returns 403 if touched!).
	partJSON := []byte(`{"schema_version":"partition.v1","market":"usdm","partition_id":"p_in","state":"closed","is_cold":true,"receive_time_utc_range_ns":{"min":1000,"max":1999}}`)
	availJSON := []byte(`{"market":"usdm","partition_id":"p_in","recorded_symbols":["BTCUSDT"],"recorded_streams":["agg_trade"],"gaps":[],"discontinuity_events":[],"quarantined_artifacts":[],"storage_targets":[]}`)
	chunksJSONL := []byte("")
	trueVal := true
	manifest := ExportManifest{
		SchemaVersion: "mcp-export.v1",
		RevisionID:    "rev-prune-test",
		Partitions: []PartitionManifest{
			{
				Market:                   "usdm",
				PartitionID:              "p_past",
				IsCold:                   true,
				Counts:                   map[string]int{"ready": 1, "pending": 0},
				ReceiveTimeUTCRangeNS:    &TimeRangeNS{Min: 100, Max: 500},
				ReceiveTimeRangeComplete: &trueVal,
				Files: map[string]ArtifactRef{
					"partition_json":    {URLPath: "export/snapshots/usdm/p_past/r/partition.json", SHA256: shaHex(partJSON), Bytes: int64(len(partJSON))},
					"availability_json": {URLPath: "export/snapshots/usdm/p_past/r/availability.json", SHA256: shaHex(availJSON), Bytes: int64(len(availJSON))},
					"chunks_jsonl":      {URLPath: "export/snapshots/usdm/p_past/r/chunks.jsonl", SHA256: shaHex(chunksJSONL), Bytes: 0},
					"catalog_sqlite":    {URLPath: "export/snapshots/usdm/p_past/r/catalog.sqlite", SHA256: shaHex(chunksJSONL), Bytes: 0},
				},
			},
			{
				Market:                   "usdm",
				PartitionID:              "p_in",
				IsCold:                   true,
				Counts:                   map[string]int{"ready": 1, "pending": 0},
				ReceiveTimeUTCRangeNS:    &TimeRangeNS{Min: 1000, Max: 1999},
				ReceiveTimeRangeComplete: &trueVal,
				Files: map[string]ArtifactRef{
					"partition_json":    {URLPath: "export/snapshots/usdm/p_in/r/partition.json", SHA256: shaHex(partJSON), Bytes: int64(len(partJSON))},
					"availability_json": {URLPath: "export/snapshots/usdm/p_in/r/availability.json", SHA256: shaHex(availJSON), Bytes: int64(len(availJSON))},
					"chunks_jsonl":      {URLPath: "export/snapshots/usdm/p_in/r/chunks.jsonl", SHA256: shaHex(chunksJSONL), Bytes: 0},
					"catalog_sqlite":    {URLPath: "export/snapshots/usdm/p_in/r/catalog.sqlite", SHA256: shaHex(chunksJSONL), Bytes: 0},
				},
			},
			{
				Market:                   "usdm",
				PartitionID:              "p_future",
				IsCold:                   true,
				Counts:                   map[string]int{"ready": 1, "pending": 0},
				ReceiveTimeUTCRangeNS:    &TimeRangeNS{Min: 5000, Max: 6000},
				ReceiveTimeRangeComplete: &trueVal,
				Files: map[string]ArtifactRef{
					"partition_json":    {URLPath: "export/snapshots/usdm/p_future/r/partition.json", SHA256: shaHex(partJSON), Bytes: int64(len(partJSON))},
					"availability_json": {URLPath: "export/snapshots/usdm/p_future/r/availability.json", SHA256: shaHex(availJSON), Bytes: int64(len(availJSON))},
					"chunks_jsonl":      {URLPath: "export/snapshots/usdm/p_future/r/chunks.jsonl", SHA256: shaHex(chunksJSONL), Bytes: 0},
					"catalog_sqlite":    {URLPath: "export/snapshots/usdm/p_future/r/catalog.sqlite", SHA256: shaHex(chunksJSONL), Bytes: 0},
				},
			},
		},
	}
	manBytes, _ := json.Marshal(manifest)
	latestBytes, _ := json.Marshal(LatestIndex{
		SchemaVersion:   "mcp-export.v1",
		RevisionID:      "rev-prune-test",
		ManifestRelPath: "revisions/rev-prune-test/manifest.json",
		ManifestURLPath: "export/revisions/rev-prune-test/manifest.json",
		ManifestSHA256:  shaHex(manBytes),
		PartitionCount:  3,
	})

	var outOfWindowHits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/export/latest.json":
			_, _ = w.Write(latestBytes)
		case "/export/revisions/rev-prune-test/manifest.json":
			_, _ = w.Write(manBytes)
		case "/export/snapshots/usdm/p_in/r/partition.json":
			_, _ = w.Write(partJSON)
		case "/export/snapshots/usdm/p_in/r/availability.json":
			_, _ = w.Write(availJSON)
		case "/export/snapshots/usdm/p_in/r/chunks.jsonl":
			_, _ = w.Write(chunksJSONL)
		default:
			if strings.Contains(r.URL.Path, "p_past") || strings.Contains(r.URL.Path, "p_future") {
				outOfWindowHits++
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte("<html><head><title>403 Forbidden</title></head><body>nginx</body></html>"))
				return
			}
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir, RecorderPrivateURL: srv.URL, RecorderHTTPSURL: srv.URL, HTTPTimeout: 5 * time.Second}
	cl := NewClient(cfg, cache.NewManager(dir, srv.Client(), 1, 0, nil))

	// Case 1: Query [1000, 2000) -> MUST skip p_past & p_future with ZERO HTTP requests and succeed!
	snap, err := cl.SyncSnapshotWithOptions(context.Background(), "", false, SyncOptions{
		Market:     "usdm",
		StartUTCNS: 1000,
		EndUTCNS:   2000,
	})
	if err != nil {
		t.Fatalf("expected in-window sync to succeed by skipping out-of-window 403 partitions, got %v", err)
	}
	if outOfWindowHits != 0 {
		t.Fatalf("expected 0 HTTP hits to out-of-window partitions, got %d", outOfWindowHits)
	}
	if len(snap.Partitions) != 1 || snap.Partitions[0].Manifest.PartitionID != "p_in" {
		t.Fatalf("expected only p_in loaded, got %d", len(snap.Partitions))
	}

	// Case 2: Query [5000, 6000) -> p_future IS in window, MUST hit 403 and fail with clean error (no HTML)!
	_, err = cl.SyncSnapshotWithOptions(context.Background(), "", false, SyncOptions{
		Market:     "usdm",
		StartUTCNS: 5000,
		EndUTCNS:   6000,
	})
	if err == nil {
		t.Fatalf("expected in-window 403 partition to fail")
	}
	if strings.Contains(err.Error(), "<html") {
		t.Fatalf("expected HTML stripped from error, got %q", err.Error())
	}
}

func TestDoc22_ExchangeTimeNSUnitAndSidecarManifestBytesBudget(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir, HTTPTimeout: 5 * time.Second}
	cl := NewClient(cfg, cache.NewManager(dir, http.DefaultClient, 1, 0, nil))
	bTrue := true

	// 1. Legacy unversioned partition with ms values MUST NOT be pruned before I/O!
	legacyPart := PartitionManifest{
		Market:                    "usdm",
		PartitionID:               "p-legacy-ms",
		ExchangeTimeUTCRangeNS:    &TimeRangeNS{Min: 1796255999935, Max: 1796256922271},
		ExchangeTimeRangeComplete: &bTrue,
		ExchangeTimeUnit:          "",
	}
	if cl.canPrunePartitionBeforeIO(legacyPart, SyncOptions{
		Market:             "usdm",
		StartUTCNS:         1796255999935000000,
		EndUTCNS:           1796255999935000001,
		PreferExchangeTime: true,
	}) {
		t.Fatalf("legacy ms partition without exchange_time_unit=ns must NOT be pruned")
	}

	// 2. Versioned ns partition MUST NOT prune its own first nanosecond, and MUST prune strictly outside!
	nsPart := PartitionManifest{
		Market:                    "usdm",
		PartitionID:               "p-ns",
		ExchangeTimeUTCRangeNS:    &TimeRangeNS{Min: 1796255999935000000, Max: 1796256922271000000},
		ExchangeTimeRangeComplete: &bTrue,
		ExchangeTimeUnit:          "ns",
	}
	if cl.canPrunePartitionBeforeIO(nsPart, SyncOptions{
		Market:             "usdm",
		StartUTCNS:         1796255999935000000,
		EndUTCNS:           1796255999935000001,
		PreferExchangeTime: true,
	}) {
		t.Fatalf("ns partition wrongly pruned its own first valid nanosecond!")
	}
	if !cl.canPrunePartitionBeforeIO(nsPart, SyncOptions{
		Market:             "usdm",
		StartUTCNS:         1796255999934000000,
		EndUTCNS:           1796255999935000000, // half-open end == min -> provably disjoint
		PreferExchangeTime: true,
	}) {
		t.Fatalf("expected half-open [start, min) strictly before partition to be pruned")
	}

	// 3. Real chunk d1e2bc65 (raw=634840, sidecar manifest_bytes=4519) -> total 639359 B, 0 unknown sidecars!
	rawBytes := int64(634840)
	manBytes := int64(4519)
	sha := "60ea6f77311528308de8e1c500c997cc35cbc626159e695b5ed92f9d42d76f5a"
	relRaw := "raw/d1e2bc65.bmdr.zst"
	relMan := "manifests/d1e2bc65.manifest.json"
	urlRaw := "archive/s1/" + relRaw
	urlMan := "archive/s1/" + relMan
	plan := &QueryPlan{
		RevisionID: "rev-doc22",
		Market:     "usdm",
		PlannedChunks: []PlannedChunk{
			{
				PartitionID:       "p-ns",
				StorageID:         "s1",
				LocalRawPath:      filepath.Join(dir, "recorder", "storage", "s1", relRaw),
				LocalManifestPath: filepath.Join(dir, "recorder", "storage", "s1", relMan),
				Chunk: ChunkEntry{
					ChunkID:                 "d1e2bc65-b582-4ed4-a2ab-315dca9a14c8",
					Market:                  "um_perpetual",
					Stream:                  "agg_trade",
					Ready:                   true,
					StoredBytes:             &rawBytes,
					ManifestBytes:           &manBytes,
					StoredSHA256:            &sha,
					TargetRelativePath:      &relRaw,
					ExternalManifestRelPath: &relMan,
					ArchiveURLPath:          &urlRaw,
					ManifestURLPath:         &urlMan,
				},
			},
		},
	}
	cl.RecomputePlanObjectMetrics(plan)
	if plan.EstimatedRawBytes != 634840 || plan.EstimatedManifestBytes != 4519 || plan.EstimatedDownloadBytes != 639359 {
		t.Fatalf("unexpected byte accounting: raw=%d manifest=%d total=%d", plan.EstimatedRawBytes, plan.EstimatedManifestBytes, plan.EstimatedDownloadBytes)
	}
	if plan.UnknownSizeManifestCount != 0 {
		t.Fatalf("expected 0 unknown-size manifests when manifest_bytes is known, got %d", plan.UnknownSizeManifestCount)
	}
}
