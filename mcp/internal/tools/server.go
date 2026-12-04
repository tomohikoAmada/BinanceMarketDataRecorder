package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/tomohikoAmada/BinanceMarketDataMCP/internal/binance"
	"github.com/tomohikoAmada/BinanceMarketDataMCP/internal/cache"
	"github.com/tomohikoAmada/BinanceMarketDataMCP/internal/config"
	"github.com/tomohikoAmada/BinanceMarketDataMCP/internal/recorder"
)

// Server wires Binance REST/Vision/WS and local Recorder caches into an official Go MCP server.
type Server struct {
	Cfg      *config.Config
	CacheMgr *cache.Manager
	Jobs     *cache.JobCoordinator
	Binance  *binance.Client
	Recorder *recorder.Client
	MCP      *mcp.Server
}

// NewServer constructs and registers all M5-C MCP tools.
func NewServer(cfg *config.Config, cacheMgr *cache.Manager, jobs *cache.JobCoordinator, bClient *binance.Client, rClient *recorder.Client) *Server {
	s := &Server{
		Cfg:      cfg,
		CacheMgr: cacheMgr,
		Jobs:     jobs,
		Binance:  bClient,
		Recorder: rClient,
		MCP: mcp.NewServer(&mcp.Implementation{
			Name:    "binance-data-mcp",
			Version: "v1.0.0",
		}, nil),
	}
	s.registerTools()
	return s
}

func (s *Server) registerTools() {
	mcp.AddTool(s.MCP, &mcp.Tool{
		Name:        "query_klines",
		Description: "Query Spot, USD-M, COIN-M, or Options OHLCV klines from Recorder aggTrade archives (Decimal aggregation), Binance Vision daily zip archives (with SHA-256 checksum verification), or live Binance REST.",
	}, s.handleQueryKlines)

	mcp.AddTool(s.MCP, &mcp.Tool{
		Name:        "query_orderbook",
		Description: "Reconstruct historical synchronized Spot/USD-M order books from Recorder diff_depth + depth_snapshot (strict Spot U/u vs USD-M pu rules) with top_k_depth_imbalance, or fetch a live REST depth snapshot when no historical window is given.",
	}, s.handleQueryOrderbook)

	mcp.AddTool(s.MCP, &mcp.Tool{
		Name:        "query_trades_and_liquidations",
		Description: "Query aggregate trades and USD-M liquidation (forceOrder) streams from Recorder raw chunks or Binance public REST aggTrades.",
	}, s.handleQueryTradesAndLiquidations)

	mcp.AddTool(s.MCP, &mcp.Tool{
		Name:        "query_derivatives_metrics",
		Description: "Query derivatives metrics across USD-M, COIN-M, and Options: mark price & funding rate, open interest, long/short ratios, taker buy/sell volume, basis, and Options mark/open interest.",
	}, s.handleQueryDerivativesMetrics)

	mcp.AddTool(s.MCP, &mcp.Tool{
		Name:        "query_market_overview",
		Description: "Discover Recorder partitions/streams/historical contracts (including exited listings) plus live exchangeInfo/24h ticker snapshots, or browse the complete 4-market capabilities directory (action='capabilities').",
	}, s.handleQueryMarketOverview)

	mcp.AddTool(s.MCP, &mcp.Tool{
		Name:        "manage_local_cache",
		Description: "Inspect local BINANCE_MCP_DATA_DIR usage and SHA-256 verification status, estimate Recorder download bytes, or start/list/cancel/resume persistent bounded prefetch jobs.",
	}, s.handleManageLocalCache)

	mcp.AddTool(s.MCP, &mcp.Tool{
		Name:        "query_public_endpoint",
		Description: "Invoke any allowlisted Binance public REST GET endpoint or bounded WebSocket sampler by endpoint_id across spot, usdm, coinm, and options.",
	}, s.handleQueryPublicEndpoint)
}

// ---------- 1. query_klines ----------

type QueryKlinesInput struct {
	Market           string   `json:"market" jsonschema:"Market domain: spot, usdm, coinm, or options"`
	Symbols          []string `json:"symbols,omitempty" jsonschema:"List of trading symbols, e.g. [\"BTCUSDT\", \"ETHUSDT\"]"`
	Symbol           string   `json:"symbol,omitempty" jsonschema:"Single trading symbol convenience alias"`
	Interval         string   `json:"interval,omitempty" jsonschema:"Candle interval, e.g. 1s, 1m, 5m, 15m, 1h, 4h, 1d (default 1m)"`
	StartUTCNS       string   `json:"start_utc_ns,omitempty" jsonschema:"Inclusive window start in UTC nanoseconds (decimal string)"`
	EndUTCNS         string   `json:"end_utc_ns,omitempty" jsonschema:"Exclusive window end in UTC nanoseconds (decimal string)"`
	Source           string   `json:"source,omitempty" jsonschema:"Data source preference: auto, recorder, vision, or rest (default auto)"`
	KlineType        string   `json:"kline_type,omitempty" jsonschema:"Kline type: standard, continuous, mark, index, or premium (default standard)"`
	ContractType     string   `json:"contract_type,omitempty" jsonschema:"For continuousKlines: PERPETUAL, CURRENT_QUARTER, NEXT_QUARTER"`
	RevisionID       string   `json:"revision_id,omitempty" jsonschema:"Pinned Recorder export revision ID for reproducible/offline reads"`
	Offline          bool     `json:"offline,omitempty" jsonschema:"If true, never touch the network; reuse verified local caches only"`
	Limit            int      `json:"limit,omitempty" jsonschema:"Max preview rows returned in JSON response (default 100, max 1000)"`
	MaxFetchRows     int      `json:"max_fetch_rows,omitempty" jsonschema:"Max total rows paginated across REST before spill/preview (default 5000, max 50000)"`
	Cursor           string   `json:"cursor,omitempty" jsonschema:"Pagination cursor (UTC ns start returned as next_cursor by previous call)"`
	OutputFormat     string   `json:"output_format,omitempty" jsonschema:"Spill file format: jsonl, csv, or parquet (default jsonl)"`
	SaveToFile       bool     `json:"save_to_file,omitempty" jsonschema:"Force saving full dataset to BINANCE_MCP_DATA_DIR/results"`
	MaxDownloadBytes int64    `json:"max_download_bytes,omitempty" jsonschema:"Safety cap in bytes for automatic Recorder downloads (default 256 MiB)"`
}

func (s *Server) handleQueryKlines(ctx context.Context, _ *mcp.CallToolRequest, in QueryKlinesInput) (*mcp.CallToolResult, map[string]any, error) {
	m := binance.NormalizeMarket(in.Market)
	if m == "" {
		return nil, nil, fmt.Errorf("invalid market %q; expected spot, usdm, coinm, or options", in.Market)
	}
	symbols := mergeSymbols(in.Symbols, in.Symbol)
	if len(symbols) == 0 {
		return nil, nil, fmt.Errorf("at least one symbol is required")
	}
	startNS, endNS, err := parseNSBounds(in.StartUTCNS, in.EndUTCNS)
	if err != nil {
		return nil, nil, err
	}
	restCur, curErr := decodeRESTCursor(in.Cursor)
	if curErr != nil {
		return nil, nil, fmt.Errorf("invalid cursor: %w", curErr)
	}
	if !restCur.IsStructured && restCur.EndNS == 0 && restCur.StartNS > startNS {
		startNS = restCur.StartNS
	}
	if startNS > 0 && endNS > 0 && startNS >= endNS {
		return nil, nil, fmt.Errorf("cursor (%d) is >= end_utc_ns (%d)", startNS, endNS)
	}
	interval := strings.TrimSpace(in.Interval)
	if interval == "" {
		interval = "1m"
	}
	sourcePref := strings.ToLower(strings.TrimSpace(in.Source))
	if sourcePref == "" {
		sourcePref = "auto"
	}
	switch sourcePref {
	case "auto", "recorder", "vision", "rest":
	default:
		return nil, nil, fmt.Errorf("invalid source %q; expected auto, recorder, vision, or rest", in.Source)
	}
	klineType := strings.ToLower(strings.TrimSpace(in.KlineType))
	if klineType == "" {
		klineType = "standard"
	}
	limit := clampLimit(in.Limit, s.Cfg.PreviewDefaultRows, s.Cfg.PreviewMaxRows)
	maxFetchRows := clampLimit(in.MaxFetchRows, 5000, 50000)
	outFmt := strings.ToLower(strings.TrimSpace(in.OutputFormat))
	if outFmt == "" {
		outFmt = "jsonl"
	}

	if sourcePref == "recorder" {
		if m != binance.MarketSpot && m != binance.MarketUSDM {
			return nil, nil, fmt.Errorf("Recorder mode only supports market=spot or market=usdm (got %s)", m)
		}
		if klineType != "standard" {
			return nil, nil, fmt.Errorf("Recorder mode only supports kline_type='standard' aggregated from agg_trade (got %q)", klineType)
		}
	}

	// Route 1: Recorder agg_trade Decimal aggregation when supported and available.
	var fallbackNote string
	canTryRecorder := (sourcePref == "recorder" || (sourcePref == "auto" && (m == binance.MarketSpot || m == binance.MarketUSDM) && klineType == "standard"))
	if canTryRecorder && (in.RevisionID != "" || startNS > 0 || sourcePref == "recorder") {
		snap, sErr := s.Recorder.SyncSnapshotWithOptions(ctx, in.RevisionID, in.Offline, recorder.SyncOptions{
			Market:             string(m),
			StartUTCNS:         startNS,
			EndUTCNS:           endNS,
			PreferExchangeTime: true,
		})
		if sErr == nil {
			plan, pErr := s.planAndHydrateRecorder(ctx, snap, recorder.PlanOptions{
				Market:             string(m),
				Streams:            []string{"agg_trade"},
				Symbols:            symbols,
				StartUTCNS:         startNS,
				EndUTCNS:           endNS,
				PreferExchangeTime: true,
			}, in.Offline)
			if pErr == nil && plan.ReadyChunksMatched > 0 {
				if err := s.Recorder.MaterializePlan(ctx, plan, in.Offline, in.MaxDownloadBytes); err != nil {
					if sourcePref == "recorder" {
						return nil, nil, err
					}
					fallbackNote = fmt.Sprintf("Recorder materialization skipped (%v); fell back to Binance", err)
				} else {
					wReq := s.Recorder.BuildWorkerRequest("query_klines", plan)
					wReq.Symbols = symbols
					wReq.StartUTCNS = startNS
					wReq.EndUTCNS = endNS
					wReq.Interval = interval
					wReq.Limit = limit
					wReq.OutputFormat = outFmt
					wReq.OutputFile = makeResultFilePath(s.Cfg, "klines_recorder", outFmt)
					wRes, wErr := s.Recorder.RunWorker(ctx, wReq)
					if wErr == nil {
						totalRowsF, _ := wRes["total_rows"].(float64)
						if int(totalRowsF) > 0 || sourcePref == "recorder" {
							wRes["market"] = string(m)
							wRes["data_source"] = "recorder"
							wRes["kline_type"] = klineType
							wRes["recorder_provenance"] = planSummaryMap(plan)
							wRes["coverage"] = buildRecorderCoverage(plan, symbols, nil, false, "")
							syncProvenanceCoverage(wRes)
							out, bErr := applyWorkerResponseBudget(s.Cfg, "klines", wRes, limit)
							if bErr != nil {
								return nil, nil, bErr
							}
							return nil, out, nil
						}
						fallbackNote = "Recorder matched chunks contained zero agg_trade rows for requested symbol(s)/window; fell back cleanly to Binance"
					} else if sourcePref == "recorder" {
						return nil, nil, wErr
					} else {
						fallbackNote = fmt.Sprintf("Recorder worker failed (%v); fell back cleanly", wErr)
					}
				}
			} else if sourcePref == "recorder" {
				return nil, nil, fmt.Errorf("no Recorder agg_trade chunks found for market=%s symbols=%v window=[%d,%d)", m, symbols, startNS, endNS)
			} else {
				fallbackNote = "No ready Recorder agg_trade chunks covered the requested market/window; queried Binance upstream"
			}
		} else if sourcePref == "recorder" || in.RevisionID != "" {
			return nil, nil, fmt.Errorf("Recorder sync failed: %w", sErr)
		} else {
			fallbackNote = fmt.Sprintf("Recorder unavailable (%v); queried Binance upstream", sErr)
		}
	}

	// Route 2: Binance Vision daily zip archives (historical, deterministic SHA-256 CHECKSUM).
	if sourcePref == "vision" || (sourcePref == "auto" && klineType == "standard" && m != binance.MarketOptions && startNS > 0) {
		visionDS, visionQtyUnit, visionUsePair, vSpecErr := visionDatasetForKlineType(m, klineType)
		if vSpecErr != nil {
			if sourcePref == "vision" {
				return nil, nil, vSpecErr
			}
		} else {
			days, daysTruncated, nextStartNS := datesForNSWindow(startNS, endNS, 31)
			var allRows []map[string]any
			var archives []map[string]any
			seen := make(map[string]bool)
			visionOK := len(days) > 0
			for _, sym := range symbols {
				visionSym := sym
				if visionUsePair {
					if idx := strings.Index(sym, "_"); idx > 0 {
						visionSym = sym[:idx]
					}
				}
				for _, day := range days {
					arch, vErr := s.Binance.FetchVisionArchive(ctx, binance.VisionArchiveRequest{
						Market:   m,
						Cadence:  "daily",
						Dataset:  visionDS,
						Symbol:   visionSym,
						Interval: interval,
						Period:   day,
					}, in.Offline)
					if vErr != nil {
						visionOK = false
						if sourcePref == "vision" {
							return nil, nil, vErr
						}
						fallbackNote = fmt.Sprintf("Vision %s %s %s unavailable (%v); fell back to REST", visionSym, interval, day, vErr)
						break
					}
					archives = append(archives, map[string]any{
						"symbol":    visionSym,
						"dataset":   visionDS,
						"date":      day,
						"sha256":    arch.ChecksumHex,
						"cache_hit": arch.CacheHit,
						"zip_path":  arch.ZipPath,
					})
					vRows, rErr := binance.ReadVisionKlinesZip(arch.ZipPath, m, arch.ChecksumHex, startNS/1_000_000, endNS/1_000_000)
					if rErr != nil {
						return nil, nil, rErr
					}
					for _, vr := range vRows {
						dedupKey := sym + ":" + vr.OpenTimeUTCNS
						if seen[dedupKey] {
							continue
						}
						seen[dedupKey] = true
						row := map[string]any{
							"symbol":            sym,
							"open_time_utc_ns":  vr.OpenTimeUTCNS,
							"close_time_utc_ns": vr.CloseTimeUTCNS,
							"open":              vr.Open,
							"high":              vr.High,
							"low":               vr.Low,
							"close":             vr.Close,
							"volume":            vr.Volume,
							"trade_count":       vr.TradeCount,
							"qty_unit":          visionQtyUnit,
							"kline_type":        klineType,
							"source":            "binance_vision",
							"checksum_sha256":   vr.RevisionOrHash,
						}
						if visionQtyUnit != "price_only" {
							if vr.QuoteVolume != "" {
								row["quote_volume"] = vr.QuoteVolume
							}
							if vr.BaseVolume != "" {
								row["base_volume"] = vr.BaseVolume
							}
						}
						allRows = append(allRows, row)
					}
				}
				if !visionOK {
					break
				}
			}
			if visionOK {
				payload := map[string]any{
					"market":      string(m),
					"interval":    interval,
					"kline_type":  klineType,
					"data_source": "binance_vision",
					"archives":    archives,
					"qty_unit":    visionQtyUnit,
					"has_more":    daysTruncated,
				}
				if daysTruncated && nextStartNS > 0 {
					nextStr := strconv.FormatInt(nextStartNS, 10)
					payload["next_start_utc_ns"] = nextStr
					payload["next_cursor"] = nextStr
					payload["note"] = "Window exceeded 31 days per Vision batch; pass cursor/next_start_utc_ns to continue cleanly."
				} else if fallbackNote != "" {
					payload["note"] = fallbackNote
				}
				out, bErr := applyResponseBudget(s.Cfg, "klines_vision", payload, "rows", allRows, in.SaveToFile, outFmt, limit)
				if bErr != nil {
					return nil, nil, bErr
				}
				return nil, out, nil
			}
		}
	}

	// Route 3: Binance REST API (exact homogeneous series by kline_type & market, paginated cleanly).
	endpointID, err := klineEndpointID(m, klineType)
	if err != nil {
		return nil, nil, err
	}
	capEntry, ok := binance.LookupCapability(endpointID)
	if !ok {
		return nil, nil, fmt.Errorf("missing capability %s", endpointID)
	}
	var allRows []map[string]any
	hasMore := false
	var nextCursorStr string
	var nextCursorNS int64
	const restMaxPage = 1000

	resumeSymIdx := 0
	if restCur.SymbolIndex > 0 && restCur.SymbolIndex < len(symbols) {
		resumeSymIdx = restCur.SymbolIndex
	} else if restCur.Symbol != "" {
		for idx, sName := range symbols {
			if sName == restCur.Symbol {
				resumeSymIdx = idx
				break
			}
		}
	}

	for si := resumeSymIdx; si < len(symbols); si++ {
		sym := symbols[si]
		seenSym := make(map[string]bool)
		curStartMS := int64(0)
		if startNS > 0 {
			curStartMS = startNS / 1_000_000
		}
		endMS := int64(0)
		if endNS > 0 {
			endMS = (endNS - 1) / 1_000_000
		}

		if m == binance.MarketCOINM && startNS > 0 {
			// COIN-M kline endpoints return the trailing `limit` bars up to `endTime`; paginate backward then sort ascending.
			curEndMS := endMS
			if curEndMS == 0 {
				curEndMS = time.Now().UTC().UnixMilli()
			}
			if si == resumeSymIdx && restCur.EndNS > 0 {
				if cEnd := restCur.EndNS / 1_000_000; cEnd < curEndMS {
					curEndMS = cEnd
				}
			}
			var symRows []map[string]any
			budgetHit := false
			for {
				if curEndMS < curStartMS {
					break
				}
				remaining := maxFetchRows - (len(allRows) + len(symRows))
				if remaining <= 0 {
					hasMore = true
					nextCursorNS = (curEndMS + 1) * 1_000_000
					nextCursorStr = encodeRESTCursor(restPaginationCursor{
						SymbolIndex: si,
						Symbol:      sym,
						StartNS:     curStartMS * 1_000_000,
						EndNS:       curEndMS * 1_000_000,
					})
					budgetHit = true
					break
				}
				pageLimit := restMaxPage
				if remaining < pageLimit {
					pageLimit = remaining
				}
				params := map[string]string{
					"interval":  interval,
					"limit":     strconv.Itoa(pageLimit),
					"startTime": strconv.FormatInt(curStartMS, 10),
					"endTime":   strconv.FormatInt(curEndMS, 10),
				}
				switch klineType {
				case "continuous":
					params["pair"] = sym
					ct := strings.ToUpper(strings.TrimSpace(in.ContractType))
					if ct == "" {
						ct = "PERPETUAL"
					}
					params["contractType"] = ct
				case "index":
					params["pair"] = sym
				default:
					params["symbol"] = sym
				}
				res, err := s.Binance.ExecuteCapability(ctx, capEntry, params, in.Offline)
				if err != nil {
					return nil, nil, err
				}
				parsed, pErr := parseRESTKlineArray(res.Payload, sym, m, klineType, "binance_rest")
				if pErr != nil {
					return nil, nil, fmt.Errorf("%s parse: %w", endpointID, pErr)
				}
				addedInPage := 0
				var earliestOpenMS int64
				for _, row := range parsed {
					openNSStr, _ := row["open_time_utc_ns"].(string)
					openNS, _ := strconv.ParseInt(openNSStr, 10, 64)
					if startNS > 0 && openNS < startNS {
						continue
					}
					if endNS > 0 && openNS >= endNS {
						continue
					}
					openMS := openNS / 1_000_000
					if earliestOpenMS == 0 || openMS < earliestOpenMS {
						earliestOpenMS = openMS
					}
					if seenSym[openNSStr] {
						continue
					}
					seenSym[openNSStr] = true
					symRows = append(symRows, row)
					addedInPage++
				}
				if len(parsed) < pageLimit || addedInPage == 0 || earliestOpenMS == 0 || earliestOpenMS <= curStartMS {
					break
				}
				curEndMS = earliestOpenMS - 1
			}
			sort.Slice(symRows, func(i, j int) bool {
				ti, _ := strconv.ParseInt(fmt.Sprint(symRows[i]["open_time_utc_ns"]), 10, 64)
				tj, _ := strconv.ParseInt(fmt.Sprint(symRows[j]["open_time_utc_ns"]), 10, 64)
				return ti < tj
			})
			allRows = append(allRows, symRows...)
			if budgetHit {
				break
			}
			continue
		}

		if si == resumeSymIdx && restCur.StartNS > 0 {
			if cStart := restCur.StartNS / 1_000_000; cStart > curStartMS {
				curStartMS = cStart
			}
		}
		budgetHit := false
		for {
			remaining := maxFetchRows - len(allRows)
			if remaining <= 0 {
				hasMore = true
				nextCursorNS = curStartMS * 1_000_000
				nextCursorStr = encodeRESTCursor(restPaginationCursor{
					SymbolIndex: si,
					Symbol:      sym,
					StartNS:     nextCursorNS,
				})
				budgetHit = true
				break
			}
			pageLimit := restMaxPage
			if remaining < pageLimit {
				pageLimit = remaining
			}
			if startNS == 0 && limit < pageLimit {
				pageLimit = limit
			}

			params := map[string]string{
				"interval": interval,
				"limit":    strconv.Itoa(pageLimit),
			}
			switch klineType {
			case "continuous":
				params["pair"] = sym
				ct := strings.ToUpper(strings.TrimSpace(in.ContractType))
				if ct == "" {
					ct = "PERPETUAL"
				}
				params["contractType"] = ct
			case "index":
				params["pair"] = sym
			default:
				params["symbol"] = sym
			}
			if curStartMS > 0 {
				params["startTime"] = strconv.FormatInt(curStartMS, 10)
			}
			if endMS > 0 {
				params["endTime"] = strconv.FormatInt(endMS, 10)
			}
			res, err := s.Binance.ExecuteCapability(ctx, capEntry, params, in.Offline)
			if err != nil {
				return nil, nil, err
			}
			parsed, pErr := parseRESTKlineArray(res.Payload, sym, m, klineType, "binance_rest")
			if pErr != nil {
				return nil, nil, fmt.Errorf("%s parse: %w", endpointID, pErr)
			}

			addedInPage := 0
			var lastOpenMS, lastCloseMS int64
			for _, row := range parsed {
				openNSStr, _ := row["open_time_utc_ns"].(string)
				openNS, _ := strconv.ParseInt(openNSStr, 10, 64)
				if startNS > 0 && openNS < startNS {
					continue
				}
				if endNS > 0 && openNS >= endNS {
					continue
				}
				openMS := openNS / 1_000_000
				if openMS > lastOpenMS {
					lastOpenMS = openMS
				}
				if closeNSStr, ok := row["close_time_utc_ns"].(string); ok {
					if cNS, err := strconv.ParseInt(closeNSStr, 10, 64); err == nil && cNS/1_000_000 > lastCloseMS {
						lastCloseMS = cNS / 1_000_000
					}
				}
				if seenSym[openNSStr] {
					continue
				}
				seenSym[openNSStr] = true
				allRows = append(allRows, row)
				addedInPage++
			}

			if startNS == 0 || len(parsed) < pageLimit || addedInPage == 0 || lastOpenMS == 0 {
				break
			}
			nextMS := lastCloseMS + 1
			if nextMS <= lastOpenMS {
				nextMS = lastOpenMS + 1
			}
			if endMS > 0 && nextMS > endMS {
				break
			}
			curStartMS = nextMS
		}
		if budgetHit {
			break
		}
	}

	qtyUnit := qtyUnitForMarket(m)
	if klineType == "mark" || klineType == "index" || klineType == "premium" {
		qtyUnit = "price_only"
	}
	payload := map[string]any{
		"market":      string(m),
		"interval":    interval,
		"kline_type":  klineType,
		"endpoint_id": endpointID,
		"data_source": "binance_rest",
		"qty_unit":    qtyUnit,
		"has_more":    hasMore,
	}
	if hasMore {
		if nextCursorStr != "" {
			payload["next_cursor"] = nextCursorStr
		}
		if nextCursorNS > 0 {
			nextStr := strconv.FormatInt(nextCursorNS, 10)
			if payload["next_cursor"] == nil {
				payload["next_cursor"] = nextStr
			}
			payload["next_start_utc_ns"] = nextStr
		}
	}
	if fallbackNote != "" {
		payload["note"] = fallbackNote
	}
	out, bErr := applyResponseBudget(s.Cfg, "klines_rest", payload, "rows", allRows, in.SaveToFile, outFmt, limit)
	if bErr != nil {
		return nil, nil, bErr
	}
	return nil, out, nil
}

func visionDatasetForKlineType(m binance.Market, klineType string) (dataset string, qtyUnit string, usePair bool, err error) {
	if m == binance.MarketOptions {
		return "", "", false, fmt.Errorf("Binance Vision kline archives do not support options market")
	}
	switch klineType {
	case "standard":
		return "klines", qtyUnitForMarket(m), false, nil
	case "mark":
		if m != binance.MarketUSDM && m != binance.MarketCOINM {
			return "", "", false, fmt.Errorf("Binance Vision markPriceKlines only support usdm/coinm futures (got %s)", m)
		}
		return "markPriceKlines", "price_only", false, nil
	case "index":
		if m != binance.MarketUSDM && m != binance.MarketCOINM {
			return "", "", false, fmt.Errorf("Binance Vision indexPriceKlines only support usdm/coinm futures (got %s)", m)
		}
		return "indexPriceKlines", "price_only", true, nil
	default:
		return "", "", false, fmt.Errorf("Binance Vision archives do not support kline_type=%q for source='vision'; supported Vision kline types are standard (spot/usdm/coinm) and mark/index (usdm/coinm)", klineType)
	}
}

func klineEndpointID(m binance.Market, klineType string) (string, error) {
	switch klineType {
	case "standard":
		return string(m) + ".klines", nil
	case "continuous":
		if m != binance.MarketUSDM && m != binance.MarketCOINM {
			return "", fmt.Errorf("continuousKlines not supported for market %s", m)
		}
		return string(m) + ".continuousKlines", nil
	case "mark":
		if m != binance.MarketUSDM && m != binance.MarketCOINM {
			return "", fmt.Errorf("markPriceKlines not supported for market %s", m)
		}
		return string(m) + ".markPriceKlines", nil
	case "index":
		if m != binance.MarketUSDM && m != binance.MarketCOINM {
			return "", fmt.Errorf("indexPriceKlines not supported for market %s", m)
		}
		return string(m) + ".indexPriceKlines", nil
	case "premium":
		if m != binance.MarketUSDM {
			return "", fmt.Errorf("premiumIndexKlines only registered on usdm")
		}
		return "usdm.premiumIndexKlines", nil
	default:
		return "", fmt.Errorf("unknown kline_type %q", klineType)
	}
}

func qtyUnitForMarket(m binance.Market) string {
	if m == binance.MarketCOINM {
		return "contracts"
	}
	return "base_asset"
}

// ---------- 2. query_orderbook ----------

type QueryOrderbookInput struct {
	Market           string   `json:"market" jsonschema:"Market domain: spot, usdm, coinm, or options"`
	Symbols          []string `json:"symbols,omitempty" jsonschema:"Symbols to query"`
	Symbol           string   `json:"symbol,omitempty" jsonschema:"Single symbol convenience alias"`
	Mode             string   `json:"mode,omitempty" jsonschema:"auto, reconstruct (historical Recorder only), or live_snapshot (REST depth)"`
	StartUTCNS       string   `json:"start_utc_ns,omitempty" jsonschema:"Historical window start UTC nanoseconds (triggers Recorder reconstruction)"`
	EndUTCNS         string   `json:"end_utc_ns,omitempty" jsonschema:"Historical window end UTC nanoseconds"`
	DepthLevels      int      `json:"depth_levels,omitempty" jsonschema:"Top-K bid/ask levels & imbalance depth (default 5, max 50)"`
	SampleStepMS     int      `json:"sample_step_ms,omitempty" jsonschema:"Sampling cadence in milliseconds during Recorder playback (default 1000)"`
	RevisionID       string   `json:"revision_id,omitempty" jsonschema:"Pinned Recorder export revision ID"`
	Offline          bool     `json:"offline,omitempty" jsonschema:"Offline zero-network mode"`
	Limit            int      `json:"limit,omitempty" jsonschema:"Max preview snapshots returned (default 100, max 1000)"`
	OutputFormat     string   `json:"output_format,omitempty" jsonschema:"Spill file format: jsonl or csv"`
	SaveToFile       bool     `json:"save_to_file,omitempty" jsonschema:"Force saving full output to file"`
	MaxDownloadBytes int64    `json:"max_download_bytes,omitempty" jsonschema:"Safety download cap in bytes"`
}

func (s *Server) handleQueryOrderbook(ctx context.Context, _ *mcp.CallToolRequest, in QueryOrderbookInput) (*mcp.CallToolResult, map[string]any, error) {
	m := binance.NormalizeMarket(in.Market)
	if m == "" {
		return nil, nil, fmt.Errorf("invalid market %q", in.Market)
	}
	symbols := mergeSymbols(in.Symbols, in.Symbol)
	if len(symbols) == 0 {
		return nil, nil, fmt.Errorf("at least one symbol is required")
	}
	startNS, endNS, err := parseNSBounds(in.StartUTCNS, in.EndUTCNS)
	if err != nil {
		return nil, nil, err
	}
	topK := clampLimit(in.DepthLevels, 5, 50)
	limit := clampLimit(in.Limit, s.Cfg.PreviewDefaultRows, s.Cfg.PreviewMaxRows)
	sampleStepMS := in.SampleStepMS
	if sampleStepMS <= 0 {
		sampleStepMS = 1000
	}
	outFmt := strings.ToLower(strings.TrimSpace(in.OutputFormat))
	if outFmt == "" {
		outFmt = "jsonl"
	}

	mode := strings.ToLower(strings.TrimSpace(in.Mode))
	historicalRequested := mode == "reconstruct" || startNS > 0 || endNS > 0 || in.RevisionID != ""

	// Guardrail: NEVER backfill historical orderbook requests using current live REST depth.
	if historicalRequested {
		if m != binance.MarketSpot && m != binance.MarketUSDM {
			return nil, nil, fmt.Errorf("historical orderbook reconstruction is only available on Recorder-backed spot/usdm; refusing to backfill with current live REST depth")
		}
		snap, err := s.Recorder.SyncSnapshotWithOptions(ctx, in.RevisionID, in.Offline, recorder.SyncOptions{
			Market:             string(m),
			EndUTCNS:           endNS,
			PreferExchangeTime: false,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("Recorder sync failed for historical orderbook (refusing REST backfill): %w", err)
		}

		budget := &recorder.DownloadBudget{MaxBytes: in.MaxDownloadBytes}
		if budget.MaxBytes <= 0 {
			budget.MaxBytes = recorder.DefaultAutoDownloadCapBytes
		}
		plan, _, err := s.planOrderbookWithBaselineBudget(ctx, snap, string(m), symbols, startNS, endNS, in.Offline, budget)
		if err != nil {
			return nil, nil, err
		}
		if plan.ReadyChunksMatched == 0 {
			return nil, nil, fmt.Errorf("no historical Recorder depth chunks covered market=%s window=[%d,%d); refusing to backfill with current REST depth", m, startNS, endNS)
		}
		if err := s.Recorder.MaterializePlanWithBudget(ctx, plan, in.Offline, in.MaxDownloadBytes, budget); err != nil {
			return nil, nil, err
		}
		wReq := s.Recorder.BuildWorkerRequest("query_orderbook", plan)
		wReq.Symbols = symbols
		wReq.StartUTCNS = startNS
		wReq.EndUTCNS = endNS
		wReq.DepthLevels = topK
		wReq.SampleStepMS = sampleStepMS
		wReq.Limit = limit
		wReq.OutputFormat = outFmt
		wReq.OutputFile = makeResultFilePath(s.Cfg, "orderbook_recorder", outFmt)
		wRes, err := s.Recorder.RunWorker(ctx, wReq)
		if err != nil {
			return nil, nil, err
		}
		statsMap := mapStringAny(wRes["stats"])
		unsyncReason, _ := wRes["unsynchronized_reason"].(string)
		wRes["market"] = string(m)
		wRes["data_source"] = "recorder"
		wRes["recorder_provenance"] = planSummaryMap(plan)
		wRes["coverage"] = buildRecorderCoverage(plan, symbols, statsMap, true, unsyncReason)
		syncProvenanceCoverage(wRes)
		out, bErr := applyWorkerResponseBudget(s.Cfg, "orderbook", wRes, limit)
		if bErr != nil {
			return nil, nil, bErr
		}
		return nil, out, nil
	}

	// Live snapshot mode (only when no historical window/revision was requested).
	endpointID := string(m) + ".depth"
	capEntry, ok := binance.LookupCapability(endpointID)
	if !ok {
		return nil, nil, fmt.Errorf("no depth capability for market %s", m)
	}
	var rows []map[string]any
	restLimit := "20"
	if topK > 20 {
		restLimit = "50"
	}
	for _, sym := range symbols {
		params := map[string]string{"symbol": sym, "limit": restLimit}
		res, err := s.Binance.ExecuteCapability(ctx, capEntry, params, in.Offline)
		if err != nil {
			return nil, nil, err
		}
		var body struct {
			LastUpdateID int64      `json:"lastUpdateId"`
			Bids         [][]string `json:"bids"`
			Asks         [][]string `json:"asks"`
		}
		if err := json.Unmarshal(res.Payload, &body); err != nil {
			return nil, nil, fmt.Errorf("parse %s depth: %w", sym, err)
		}
		bids := body.Bids
		if len(bids) > topK {
			bids = bids[:topK]
		}
		asks := body.Asks
		if len(asks) > topK {
			asks = asks[:topK]
		}
		imb := computeTopKImbalance(bids, asks)
		midPrice, spread := computeBestMidSpread(bids, asks)
		rows = append(rows, map[string]any{
			"symbol":                                   sym,
			"market":                                   string(m),
			"snapshot_fetched_utc":                     res.FetchedAt,
			"update_id":                                strconv.FormatInt(body.LastUpdateID, 10),
			"mid_price":                                midPrice,
			"spread":                                   spread,
			fmt.Sprintf("top_%d_depth_imbalance", topK): imb,
			"bids":                                     bids,
			"asks":                                     asks,
			"state":                                    "LIVE_REST_SNAPSHOT",
			"source":                                   "binance_rest",
		})
	}
	payload := map[string]any{
		"market":               string(m),
		"data_source":          "binance_rest",
		"imbalance_definition": fmt.Sprintf("top_%d_depth_imbalance = (sum_bid_qty - sum_ask_qty) / (sum_bid_qty + sum_ask_qty); NOT order-flow imbalance (OFI)", topK),
	}
	out, bErr := applyResponseBudget(s.Cfg, "orderbook_live", payload, "rows", rows, in.SaveToFile, outFmt, limit)
	if bErr != nil {
		return nil, nil, bErr
	}
	return nil, out, nil
}

func parseRatDecimal(raw string) (*big.Rat, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, false
	}
	r, ok := new(big.Rat).SetString(s)
	return r, ok
}

func formatRatTrimmed(r *big.Rat, scale int) string {
	if r == nil {
		return "0"
	}
	s := r.FloatString(scale)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(s, "0")
		s = strings.TrimRight(s, ".")
	}
	if s == "" || s == "-0" {
		return "0"
	}
	return s
}

func computeBestMidSpread(bids, asks [][]string) (any, any) {
	if len(bids) == 0 || len(asks) == 0 || len(bids[0]) < 1 || len(asks[0]) < 1 {
		return nil, nil
	}
	bestBid, okB := parseRatDecimal(bids[0][0])
	bestAsk, okA := parseRatDecimal(asks[0][0])
	if !okB || !okA {
		return nil, nil
	}
	spread := new(big.Rat).Sub(bestAsk, bestBid)
	mid := new(big.Rat).Add(bestBid, bestAsk)
	mid.Quo(mid, big.NewRat(2, 1))
	return formatRatTrimmed(mid, 18), formatRatTrimmed(spread, 18)
}

func computeTopKImbalance(bids, asks [][]string) string {
	bidSum := new(big.Rat)
	askSum := new(big.Rat)
	for _, lvl := range bids {
		if len(lvl) >= 2 {
			if q, ok := parseRatDecimal(lvl[1]); ok {
				bidSum.Add(bidSum, q)
			}
		}
	}
	for _, lvl := range asks {
		if len(lvl) >= 2 {
			if q, ok := parseRatDecimal(lvl[1]); ok {
				askSum.Add(askSum, q)
			}
		}
	}
	denom := new(big.Rat).Add(bidSum, askSum)
	if denom.Sign() <= 0 {
		return "0"
	}
	diff := new(big.Rat).Sub(bidSum, askSum)
	ratio := new(big.Rat).Quo(diff, denom)
	return formatRatTrimmed(ratio, 12)
}

// ---------- 3. query_trades_and_liquidations ----------

type QueryTradesLiquidationsInput struct {
	Market           string   `json:"market" jsonschema:"Market domain: spot, usdm, coinm, or options"`
	Symbols          []string `json:"symbols,omitempty" jsonschema:"Symbols list"`
	Symbol           string   `json:"symbol,omitempty" jsonschema:"Single symbol convenience alias"`
	RecordKind       string   `json:"record_kind,omitempty" jsonschema:"all, trades, or liquidations (default all)"`
	StartUTCNS       string   `json:"start_utc_ns,omitempty" jsonschema:"Window start in UTC nanoseconds"`
	EndUTCNS         string   `json:"end_utc_ns,omitempty" jsonschema:"Window end in UTC nanoseconds"`
	Source           string   `json:"source,omitempty" jsonschema:"auto, recorder, or rest"`
	RevisionID       string   `json:"revision_id,omitempty" jsonschema:"Pinned Recorder export revision ID"`
	Offline          bool     `json:"offline,omitempty" jsonschema:"Offline zero-network mode"`
	Limit            int      `json:"limit,omitempty" jsonschema:"Max preview rows (default 100, max 1000)"`
	MaxFetchRows     int      `json:"max_fetch_rows,omitempty" jsonschema:"Max total REST rows paginated before spill/preview (default 5000, max 50000)"`
	Cursor           string   `json:"cursor,omitempty" jsonschema:"Pagination cursor (UTC ns start returned as next_cursor by previous REST call)"`
	OutputFormat     string   `json:"output_format,omitempty" jsonschema:"jsonl, csv, or parquet"`
	SaveToFile       bool     `json:"save_to_file,omitempty" jsonschema:"Save full dataset to file"`
	MaxDownloadBytes int64    `json:"max_download_bytes,omitempty" jsonschema:"Safety download cap in bytes"`
}

func (s *Server) handleQueryTradesAndLiquidations(ctx context.Context, _ *mcp.CallToolRequest, in QueryTradesLiquidationsInput) (*mcp.CallToolResult, map[string]any, error) {
	m := binance.NormalizeMarket(in.Market)
	if m == "" {
		return nil, nil, fmt.Errorf("invalid market %q", in.Market)
	}
	symbols := mergeSymbols(in.Symbols, in.Symbol)
	if len(symbols) == 0 {
		return nil, nil, fmt.Errorf("at least one symbol is required")
	}
	startNS, endNS, err := parseNSBounds(in.StartUTCNS, in.EndUTCNS)
	if err != nil {
		return nil, nil, err
	}
	restCur, curErr := decodeRESTCursor(in.Cursor)
	if curErr != nil {
		return nil, nil, fmt.Errorf("invalid cursor: %w", curErr)
	}
	if !restCur.IsStructured && restCur.EndNS == 0 && restCur.StartNS > startNS {
		startNS = restCur.StartNS
	}
	if startNS > 0 && endNS > 0 && startNS >= endNS {
		return nil, nil, fmt.Errorf("cursor (%d) is >= end_utc_ns (%d)", startNS, endNS)
	}
	kind := strings.ToLower(strings.TrimSpace(in.RecordKind))
	if kind == "" {
		kind = "all"
	}
	switch kind {
	case "all", "trades", "liquidations":
	default:
		return nil, nil, fmt.Errorf("invalid record_kind %q; expected all, trades, or liquidations", in.RecordKind)
	}
	if m == binance.MarketSpot && kind == "liquidations" {
		return nil, map[string]any{
			"market":             "spot",
			"liquidation_status": "not_applicable_for_spot",
			"total_rows":         0,
			"rows":               []any{},
			"note":               "Spot market does not have forced liquidation (forceOrder) events.",
		}, nil
	}

	limit := clampLimit(in.Limit, s.Cfg.PreviewDefaultRows, s.Cfg.PreviewMaxRows)
	maxFetchRows := clampLimit(in.MaxFetchRows, 5000, 50000)
	outFmt := strings.ToLower(strings.TrimSpace(in.OutputFormat))
	if outFmt == "" {
		outFmt = "jsonl"
	}
	sourcePref := strings.ToLower(strings.TrimSpace(in.Source))
	if sourcePref == "" {
		sourcePref = "auto"
	}
	switch sourcePref {
	case "auto", "recorder", "rest":
	default:
		return nil, nil, fmt.Errorf("invalid source %q; expected auto, recorder, or rest", in.Source)
	}
	if sourcePref == "recorder" && m != binance.MarketSpot && m != binance.MarketUSDM {
		return nil, nil, fmt.Errorf("Recorder mode only supports market=spot or market=usdm (got %s)", m)
	}

	canRecorder := (sourcePref == "recorder" || (sourcePref == "auto" && (m == binance.MarketSpot || m == binance.MarketUSDM)))
	if canRecorder && (in.RevisionID != "" || startNS > 0 || kind == "liquidations" || sourcePref == "recorder") {
		snap, sErr := s.Recorder.SyncSnapshotWithOptions(ctx, in.RevisionID, in.Offline, recorder.SyncOptions{
			Market:             string(m),
			StartUTCNS:         startNS,
			EndUTCNS:           endNS,
			PreferExchangeTime: true,
		})
		if sErr == nil {
			streams := []string{"agg_trade"}
			if kind == "liquidations" {
				streams = []string{"liquidation"}
			} else if kind == "all" && m == binance.MarketUSDM {
				streams = []string{"agg_trade", "liquidation"}
			}
			plan, pErr := s.planAndHydrateRecorder(ctx, snap, recorder.PlanOptions{
				Market:             string(m),
				Streams:            streams,
				Symbols:            symbols,
				StartUTCNS:         startNS,
				EndUTCNS:           endNS,
				PreferExchangeTime: true,
			}, in.Offline)
			if pErr == nil && plan.ReadyChunksMatched > 0 {
				if err := s.Recorder.MaterializePlan(ctx, plan, in.Offline, in.MaxDownloadBytes); err != nil {
					if sourcePref == "recorder" {
						return nil, nil, err
					}
				} else {
					wReq := s.Recorder.BuildWorkerRequest("query_trades_and_liquidations", plan)
					wReq.Symbols = symbols
					wReq.StartUTCNS = startNS
					wReq.EndUTCNS = endNS
					wReq.RecordKind = kind
					wReq.Limit = limit
					wReq.OutputFormat = outFmt
					wReq.OutputFile = makeResultFilePath(s.Cfg, "trades_liq_recorder", outFmt)
					wRes, wErr := s.Recorder.RunWorker(ctx, wReq)
					if wErr == nil {
						wRes["market"] = string(m)
						wRes["data_source"] = "recorder"
						wRes["recorder_provenance"] = planSummaryMap(plan)
						wRes["coverage"] = buildRecorderCoverage(plan, symbols, nil, false, "")
						syncProvenanceCoverage(wRes)
						out, bErr := applyWorkerResponseBudget(s.Cfg, "trades_liq", wRes, limit)
						if bErr != nil {
							return nil, nil, bErr
						}
						return nil, out, nil
					} else if sourcePref == "recorder" {
						return nil, nil, wErr
					}
				}
			} else if sourcePref == "recorder" {
				return nil, nil, fmt.Errorf("no ready Recorder chunks for streams=%v symbols=%v in window [%d,%d)", streams, symbols, startNS, endNS)
			}
		} else if sourcePref == "recorder" || in.RevisionID != "" {
			return nil, nil, sErr
		}
	}

	if kind == "liquidations" {
		return nil, map[string]any{
			"market":             string(m),
			"data_source":        "unavailable_without_recorder_or_ws",
			"liquidation_status": "historical_forceOrder_rest_unavailable_try_recorder_or_ws_forceOrder",
			"note":               "Binance deprecated public historical REST allForceOrders; use Recorder liquidation chunks or query_public_endpoint(usdm.ws.forceOrder / coinm.ws.forceOrder).",
			"total_rows":         0,
			"rows":               []any{},
		}, nil
	}

	if m == binance.MarketOptions && (startNS > 0 || endNS > 0) {
		return nil, nil, fmt.Errorf("options.trades (/eapi/v1/trades) only returns recent trades and does not support historical start_utc_ns/end_utc_ns windows; omit time bounds for live recent trades")
	}

	endpointID := string(m) + ".aggTrades"
	if m == binance.MarketOptions {
		endpointID = "options.trades"
	}
	capEntry, ok := binance.LookupCapability(endpointID)
	if !ok {
		return nil, nil, fmt.Errorf("missing capability %s", endpointID)
	}

	var allRows []map[string]any
	hasMore := false
	var nextCursorStr string
	var nextCursorNS int64
	const restMaxPage = 1000
	optionsLimitCap := 500

	resumeSymIdx := 0
	if restCur.SymbolIndex > 0 && restCur.SymbolIndex < len(symbols) {
		resumeSymIdx = restCur.SymbolIndex
	} else if restCur.Symbol != "" {
		for idx, sName := range symbols {
			if sName == restCur.Symbol {
				resumeSymIdx = idx
				break
			}
		}
	}

	for si := resumeSymIdx; si < len(symbols); si++ {
		sym := symbols[si]
		seenIDs := make(map[string]bool)
		var nextFromID int64
		curStartMS := int64(0)
		if startNS > 0 {
			curStartMS = startNS / 1_000_000
		}
		if si == resumeSymIdx {
			if restCur.FromID > 0 {
				nextFromID = restCur.FromID
			}
			if restCur.StartNS > 0 && restCur.StartNS/1_000_000 > curStartMS {
				curStartMS = restCur.StartNS / 1_000_000
			}
		}
		endMS := int64(0)
		if endNS > 0 {
			endMS = (endNS - 1) / 1_000_000
		}
		budgetHit := false

		for {
			remaining := maxFetchRows - len(allRows)
			if remaining <= 0 {
				hasMore = true
				if curStartMS > 0 {
					nextCursorNS = curStartMS * 1_000_000
				}
				nextCursorStr = encodeRESTCursor(restPaginationCursor{
					SymbolIndex: si,
					Symbol:      sym,
					FromID:      nextFromID,
					StartNS:     nextCursorNS,
				})
				budgetHit = true
				break
			}
			pageLimit := restMaxPage
			if m == binance.MarketOptions && pageLimit > optionsLimitCap {
				pageLimit = optionsLimitCap
			}
			if remaining < pageLimit {
				pageLimit = remaining
			}
			if startNS == 0 && limit < pageLimit {
				pageLimit = limit
			}

			params := map[string]string{"symbol": sym, "limit": strconv.Itoa(pageLimit)}
			if m != binance.MarketOptions {
				if nextFromID > 0 {
					params["fromId"] = strconv.FormatInt(nextFromID, 10)
				} else {
					if curStartMS > 0 {
						params["startTime"] = strconv.FormatInt(curStartMS, 10)
					}
					if endMS > 0 {
						params["endTime"] = strconv.FormatInt(endMS, 10)
					}
				}
			}
			res, err := s.Binance.ExecuteCapability(ctx, capEntry, params, in.Offline)
			if err != nil {
				return nil, nil, err
			}
			var items []map[string]any
			if err := json.Unmarshal(res.Payload, &items); err != nil {
				return nil, nil, fmt.Errorf("parse %s response: %w", endpointID, err)
			}

			addedInPage := 0
			hitWindowEnd := false
			var lastMS, lastID int64
			for _, it := range items {
				tsMS, _ := toInt64Any(it["T"])
				if tsMS == 0 {
					tsMS, _ = toInt64Any(it["time"])
				}
				tsNS := tsMS * 1_000_000
				if endNS > 0 && tsNS >= endNS {
					hitWindowEnd = true
					continue
				}
				if startNS > 0 && tsNS < startNS {
					continue
				}
				aggID, hasID := toInt64Any(it["a"])
				if !hasID {
					aggID, hasID = toInt64Any(it["id"])
				}
				if hasID {
					idKey := sym + ":" + strconv.FormatInt(aggID, 10)
					if seenIDs[idKey] {
						continue
					}
					seenIDs[idKey] = true
					if aggID > lastID {
						lastID = aggID
					}
				}
				if tsMS > lastMS {
					lastMS = tsMS
				}
				row := map[string]any{
					"record_type":    "trade",
					"symbol":         sym,
					"trade_utc_ns":   strconv.FormatInt(tsNS, 10),
					"price":          formatScalar(it["p"]),
					"quantity":       formatScalar(it["q"]),
					"buyer_is_maker": it["m"],
					"qty_unit":       qtyUnitForMarket(m),
					"source":         "binance_rest",
				}
				if hasID {
					row["agg_trade_id"] = aggID
				}
				if it["price"] != nil && row["price"] == "" {
					row["price"] = formatScalar(it["price"])
				}
				if it["qty"] != nil && row["quantity"] == "" {
					row["quantity"] = formatScalar(it["qty"])
				}
				allRows = append(allRows, row)
				addedInPage++
			}

			if m == binance.MarketOptions || (startNS == 0 && nextFromID == 0) || hitWindowEnd || len(items) < pageLimit || (addedInPage == 0 && lastID == 0 && lastMS == 0) {
				break
			}
			if lastID > 0 {
				nextFromID = lastID + 1
				if lastMS > curStartMS {
					curStartMS = lastMS
				}
			} else if lastMS > curStartMS {
				curStartMS = lastMS + 1
			} else {
				break
			}
		}
		if budgetHit {
			break
		}
	}

	liqStatus := "not_applicable_for_spot"
	if m != binance.MarketSpot {
		liqStatus = "not_returned_in_rest_aggTrades_use_recorder_or_ws_forceOrder"
	}
	payload := map[string]any{
		"market":             string(m),
		"data_source":        "binance_rest",
		"endpoint_id":        endpointID,
		"liquidation_status": liqStatus,
		"has_more":           hasMore,
	}
	if hasMore {
		if nextCursorStr != "" {
			payload["next_cursor"] = nextCursorStr
		}
		if nextCursorNS > 0 {
			nextStr := strconv.FormatInt(nextCursorNS, 10)
			if payload["next_cursor"] == nil {
				payload["next_cursor"] = nextStr
			}
			payload["next_start_utc_ns"] = nextStr
		}
	}
	out, bErr := applyResponseBudget(s.Cfg, "trades_rest", payload, "rows", allRows, in.SaveToFile, outFmt, limit)
	if bErr != nil {
		return nil, nil, bErr
	}
	return nil, out, nil
}

// ---------- 4. query_derivatives_metrics ----------

type QueryDerivativesInput struct {
	Market           string   `json:"market" jsonschema:"Derivatives market: usdm, coinm, or options"`
	Symbols          []string `json:"symbols,omitempty" jsonschema:"Symbols list"`
	Symbol           string   `json:"symbol,omitempty" jsonschema:"Single symbol convenience alias"`
	Metric           string   `json:"metric,omitempty" jsonschema:"all, mark_price_funding, open_interest, open_interest_hist, top_long_short_account, top_long_short_position, global_long_short, taker_buy_sell_vol, contract_specs, basis, funding_history, options_mark, options_open_interest"`
	Period           string   `json:"period,omitempty" jsonschema:"Period for statistics: 5m, 15m, 30m, 1h, 2h, 4h, 6h, 12h, 1d (default 5m)"`
	Pair             string   `json:"pair,omitempty" jsonschema:"Pair (e.g. BTCUSD for COIN-M statistics/basis)"`
	ContractType     string   `json:"contract_type,omitempty" jsonschema:"PERPETUAL, CURRENT_QUARTER, NEXT_QUARTER"`
	UnderlyingAsset  string   `json:"underlying_asset,omitempty" jsonschema:"For options_open_interest, e.g. BTC"`
	Expiration       string   `json:"expiration,omitempty" jsonschema:"For options_open_interest YYMMDD, e.g. 261225"`
	StartUTCNS       string   `json:"start_utc_ns,omitempty" jsonschema:"Window start in UTC nanoseconds"`
	EndUTCNS         string   `json:"end_utc_ns,omitempty" jsonschema:"Window end in UTC nanoseconds"`
	Source           string   `json:"source,omitempty" jsonschema:"auto, recorder, or rest"`
	RevisionID       string   `json:"revision_id,omitempty" jsonschema:"Pinned Recorder export revision ID"`
	Offline          bool     `json:"offline,omitempty" jsonschema:"Offline zero-network mode"`
	Limit            int      `json:"limit,omitempty" jsonschema:"Max preview rows (default 100, max 1000)"`
	MaxFetchRows     int      `json:"max_fetch_rows,omitempty" jsonschema:"Max total REST rows paginated before spill/preview (default 5000, max 50000)"`
	Cursor           string   `json:"cursor,omitempty" jsonschema:"Pagination cursor returned as next_cursor by previous REST call"`
	OutputFormat     string   `json:"output_format,omitempty" jsonschema:"jsonl or csv"`
	SaveToFile       bool     `json:"save_to_file,omitempty" jsonschema:"Save full dataset to file"`
	MaxDownloadBytes int64    `json:"max_download_bytes,omitempty" jsonschema:"Safety download cap in bytes"`
}

func (s *Server) handleQueryDerivativesMetrics(ctx context.Context, _ *mcp.CallToolRequest, in QueryDerivativesInput) (*mcp.CallToolResult, map[string]any, error) {
	m := binance.NormalizeMarket(in.Market)
	if m == binance.MarketSpot || m == "" {
		return nil, nil, fmt.Errorf("derivatives metrics require market=usdm, coinm, or options (got %q)", in.Market)
	}
	symbols := mergeSymbols(in.Symbols, in.Symbol)
	startNS, endNS, err := parseNSBounds(in.StartUTCNS, in.EndUTCNS)
	if err != nil {
		return nil, nil, err
	}
	restCur, curErr := decodeRESTCursor(in.Cursor)
	if curErr != nil {
		return nil, nil, fmt.Errorf("invalid cursor: %w", curErr)
	}
	if !restCur.IsStructured && restCur.EndNS == 0 && restCur.StartNS > startNS {
		startNS = restCur.StartNS
	}
	if startNS > 0 && endNS > 0 && startNS >= endNS {
		return nil, nil, fmt.Errorf("cursor (%d) is >= end_utc_ns (%d)", startNS, endNS)
	}
	metric := strings.ToLower(strings.TrimSpace(in.Metric))
	if metric == "" {
		if m == binance.MarketOptions {
			metric = "options_mark"
		} else {
			metric = "mark_price_funding"
		}
	}
	period := strings.TrimSpace(in.Period)
	if period == "" {
		period = "5m"
	}
	limit := clampLimit(in.Limit, s.Cfg.PreviewDefaultRows, s.Cfg.PreviewMaxRows)
	maxFetchRows := clampLimit(in.MaxFetchRows, 5000, 50000)
	outFmt := strings.ToLower(strings.TrimSpace(in.OutputFormat))
	if outFmt == "" {
		outFmt = "jsonl"
	}
	sourcePref := strings.ToLower(strings.TrimSpace(in.Source))
	if sourcePref == "" {
		sourcePref = "auto"
	}
	switch sourcePref {
	case "auto", "recorder", "rest":
	default:
		return nil, nil, fmt.Errorf("invalid source %q; expected auto, recorder, or rest", in.Source)
	}

	recorderSupportedMetric := isRecorderSupportedMetric(metric)
	if sourcePref == "recorder" {
		if m != binance.MarketUSDM {
			return nil, nil, fmt.Errorf("Recorder derivatives metrics only support market=usdm (got %s)", m)
		}
		if !recorderSupportedMetric {
			return nil, nil, fmt.Errorf("Recorder only stores usdm mark_price and rest_observations (mark_price_funding, open_interest, open_interest_hist, top_long_short_account, top_long_short_position, global_long_short, taker_buy_sell_vol, contract_specs); metric %q requires source='rest' or 'auto'", metric)
		}
		if strings.TrimSpace(in.Period) != "" && period != "5m" && metric != "mark_price_funding" && metric != "contract_specs" {
			return nil, nil, fmt.Errorf("Recorder derivatives metrics do not resample custom period=%q; omit period or use source='rest'", period)
		}
	}

	// Route 1: Recorder USD-M historical mark_price & rest_observations metrics.
	if (sourcePref == "recorder" || (sourcePref == "auto" && m == binance.MarketUSDM && recorderSupportedMetric)) && (in.RevisionID != "" || startNS > 0 || sourcePref == "recorder") {
		snap, sErr := s.Recorder.SyncSnapshotWithOptions(ctx, in.RevisionID, in.Offline, recorder.SyncOptions{
			Market:             "usdm",
			StartUTCNS:         startNS,
			EndUTCNS:           endNS,
			PreferExchangeTime: true,
		})
		if sErr == nil {
			plan, pErr := s.planAndHydrateRecorder(ctx, snap, recorder.PlanOptions{
				Market:             "usdm",
				Streams:            []string{"mark_price", "rest_observations"},
				Symbols:            symbols,
				StartUTCNS:         startNS,
				EndUTCNS:           endNS,
				PreferExchangeTime: true,
			}, in.Offline)
			if pErr == nil && plan.ReadyChunksMatched > 0 {
				if err := s.Recorder.MaterializePlan(ctx, plan, in.Offline, in.MaxDownloadBytes); err == nil {
					wReq := s.Recorder.BuildWorkerRequest("query_derivatives_metrics", plan)
					wReq.Symbols = symbols
					wReq.Metric = metric
					wReq.StartUTCNS = startNS
					wReq.EndUTCNS = endNS
					wReq.Limit = limit
					wReq.OutputFormat = outFmt
					wReq.OutputFile = makeResultFilePath(s.Cfg, "deriv_recorder", outFmt)
					wRes, wErr := s.Recorder.RunWorker(ctx, wReq)
					if wErr == nil {
						tr, _ := wRes["total_rows"].(float64)
						if int(tr) > 0 || (metric == "contract_specs" && len(mapStringAny(wRes["contract_specs"])) > 0) || sourcePref == "recorder" {
							wRes["market"] = string(m)
							wRes["metric"] = metric
							wRes["data_source"] = "recorder"
							wRes["recorder_provenance"] = planSummaryMap(plan)
							wRes["coverage"] = buildRecorderCoverage(plan, symbols, nil, false, "")
							syncProvenanceCoverage(wRes)
							out, bErr := applyWorkerResponseBudget(s.Cfg, "deriv", wRes, limit)
							if bErr != nil {
								return nil, nil, bErr
							}
							return nil, out, nil
						}
					} else if sourcePref == "recorder" {
						return nil, nil, wErr
					}
				} else if sourcePref == "recorder" {
					return nil, nil, err
				}
			} else if sourcePref == "recorder" {
				return nil, nil, fmt.Errorf("no ready Recorder usdm mark_price/rest_observations chunks in window")
			}
		} else if sourcePref == "recorder" || in.RevisionID != "" {
			return nil, nil, sErr
		}
	}

	// Route 2: Binance REST API across usdm, coinm, options.
	derivSpec, err := resolveDerivativesREST(m, metric, period, in, symbols, startNS, endNS)
	if err != nil {
		return nil, nil, err
	}
	capEntry, ok := binance.LookupCapability(derivSpec.endpointID)
	if !ok {
		return nil, nil, fmt.Errorf("missing capability %s", derivSpec.endpointID)
	}

	targets := symbols
	if len(targets) == 0 {
		if restCur.IsStructured && restCur.SymbolIndex > 0 && restCur.Symbol != "" && !in.Offline {
			if exCap, ok := binance.LookupCapability(string(m) + ".exchangeInfo"); ok {
				if exRes, exErr := s.Binance.ExecuteCapability(ctx, exCap, map[string]string{}, false); exErr == nil {
					var exDoc struct {
						Symbols []struct {
							Symbol string `json:"symbol"`
						} `json:"symbols"`
					}
					if json.Unmarshal(exRes.Payload, &exDoc) == nil && len(exDoc.Symbols) > 0 {
						targets = append(targets, "")
						for _, sInfo := range exDoc.Symbols {
							if uSym := strings.ToUpper(strings.TrimSpace(sInfo.Symbol)); uSym != "" {
								targets = append(targets, uSym)
							}
						}
					}
				}
			}
		}
		if len(targets) == 0 {
			targets = []string{""}
		}
	}
	resumeSymIdx := 0
	if restCur.SymbolIndex > 0 && restCur.SymbolIndex < len(targets) {
		resumeSymIdx = restCur.SymbolIndex
	} else if restCur.Symbol != "" {
		for idx, sName := range targets {
			if sName == restCur.Symbol {
				resumeSymIdx = idx
				break
			}
		}
	}

	var rows []map[string]any
	hasMore := false
	var nextCursorStr string
	var nextCursorNS int64
	var truncatedReason string

	seenGlobal := make(map[string]bool)
	seenSymsByMS := make(map[int64][]string)
	seedSeenAtMS := func(ms int64, syms []string) {
		if ms <= 0 {
			return
		}
		for _, sName := range syms {
			u := strings.ToUpper(strings.TrimSpace(sName))
			if u != "" {
				key := u + ":" + strconv.FormatInt(ms, 10)
				if !seenGlobal[key] {
					seenGlobal[key] = true
					seenSymsByMS[ms] = append(seenSymsByMS[ms], u)
				}
			}
		}
	}
	if restCur.StartNS > 0 && len(restCur.SeenAtStart) > 0 {
		seedSeenAtMS(restCur.StartNS/1_000_000, restCur.SeenAtStart)
	}
	expandedFromMS := restCur.ExpandedFromMS
	seenAtSwitch := append([]string(nil), restCur.SeenAtSwitch...)
	if expandedFromMS > 0 && len(seenAtSwitch) > 0 {
		seedSeenAtMS(expandedFromMS, seenAtSwitch)
	}
	expandedAllSymbols := len(targets) > 1 && len(symbols) == 0

	for si := resumeSymIdx; si < len(targets); si++ {
		sym := targets[si]
		if !derivSpec.paginated {
			params := derivSpec.paramsBuilder(sym, 0, limit)
			res, err := s.Binance.ExecuteCapability(ctx, capEntry, params, in.Offline)
			if err != nil {
				return nil, nil, err
			}
			var arr []map[string]any
			if err := json.Unmarshal(res.Payload, &arr); err == nil {
				for _, item := range arr {
					item["_query_symbol"] = sym
					item["source"] = "binance_rest"
					rows = append(rows, item)
				}
				continue
			}
			var obj map[string]any
			if err := json.Unmarshal(res.Payload, &obj); err == nil {
				obj["_query_symbol"] = sym
				obj["source"] = "binance_rest"
				rows = append(rows, obj)
			}
			continue
		}

		curStartMS := int64(0)
		if startNS > 0 {
			curStartMS = startNS / 1_000_000
		}
		if expandedAllSymbols && expandedFromMS > curStartMS {
			curStartMS = expandedFromMS
		}
		if si == resumeSymIdx && restCur.StartNS > 0 && restCur.StartNS/1_000_000 > curStartMS {
			curStartMS = restCur.StartNS / 1_000_000
		}
		endMS := int64(0)
		if endNS > 0 {
			endMS = (endNS - 1) / 1_000_000
		}
		budgetHit := false

		for {
			remaining := maxFetchRows - len(rows)
			if remaining <= 0 {
				hasMore = true
				if curStartMS > 0 {
					nextCursorNS = curStartMS * 1_000_000
				}
				nextCursorStr = encodeRESTCursor(restPaginationCursor{
					SymbolIndex:    si,
					Symbol:         sym,
					StartNS:        nextCursorNS,
					SeenAtStart:    seenSymsByMS[curStartMS],
					ExpandedFromMS: expandedFromMS,
					SeenAtSwitch:   seenAtSwitch,
				})
				budgetHit = true
				break
			}
			pageLimit := derivSpec.pageCap
			if remaining < pageLimit {
				pageLimit = remaining
			}
			params := derivSpec.paramsBuilder(sym, curStartMS, pageLimit)
			res, err := s.Binance.ExecuteCapability(ctx, capEntry, params, in.Offline)
			if err != nil {
				return nil, nil, err
			}
			var arr []map[string]any
			if err := json.Unmarshal(res.Payload, &arr); err != nil {
				var obj map[string]any
				if err2 := json.Unmarshal(res.Payload, &obj); err2 == nil {
					obj["_query_symbol"] = sym
					obj["source"] = "binance_rest"
					rows = append(rows, obj)
					break
				}
				return nil, nil, fmt.Errorf("parse %s response: %w", derivSpec.endpointID, err)
			}

			addedInPage := 0
			hitWindowEnd := false
			var lastMS int64
			for _, item := range arr {
				tsMS, hasTS := toInt64Any(item[derivSpec.tsField])
				if !hasTS {
					tsMS, hasTS = toInt64Any(item["timestamp"])
				}
				if !hasTS {
					tsMS, hasTS = toInt64Any(item["fundingTime"])
				}
				if !hasTS {
					tsMS, hasTS = toInt64Any(item["time"])
				}
				if hasTS {
					tsNS := tsMS * 1_000_000
					if startNS > 0 && tsNS < startNS {
						continue
					}
					if endNS > 0 && tsNS >= endNS {
						hitWindowEnd = true
						continue
					}
					if tsMS > lastMS {
						lastMS = tsMS
					}
					respSym := strings.ToUpper(strings.TrimSpace(formatScalar(item["symbol"])))
					if respSym == "" {
						respSym = strings.ToUpper(strings.TrimSpace(formatScalar(item["pair"])))
					}
					if respSym == "" {
						respSym = sym
					}
					dedupKey := respSym + ":" + strconv.FormatInt(tsMS, 10)
					if seenGlobal[dedupKey] {
						continue
					}
					seenGlobal[dedupKey] = true
					seenSymsByMS[tsMS] = append(seenSymsByMS[tsMS], respSym)
				}
				item["_query_symbol"] = sym
				item["source"] = "binance_rest"
				rows = append(rows, item)
				addedInPage++
			}

			if len(arr) < pageLimit || hitWindowEnd || lastMS == 0 || (endMS > 0 && lastMS >= endMS) {
				break
			}
			isMarketWideFunding := sym == "" && derivSpec.endpointID == string(m)+".fundingRate"
			if isMarketWideFunding {
				if lastMS > curStartMS {
					curStartMS = lastMS
					continue
				}
				if !expandedAllSymbols && !in.Offline {
					expandedAllSymbols = true
					expandedFromMS = curStartMS
					seenAtSwitch = append([]string(nil), seenSymsByMS[curStartMS]...)
					if exCap, ok := binance.LookupCapability(string(m) + ".exchangeInfo"); ok {
						if exRes, exErr := s.Binance.ExecuteCapability(ctx, exCap, map[string]string{}, false); exErr == nil {
							var exDoc struct {
								Symbols []struct {
									Symbol string `json:"symbol"`
								} `json:"symbols"`
							}
							if json.Unmarshal(exRes.Payload, &exDoc) == nil && len(exDoc.Symbols) > 0 {
								for _, sInfo := range exDoc.Symbols {
									uSym := strings.ToUpper(strings.TrimSpace(sInfo.Symbol))
									if uSym != "" {
										targets = append(targets, uSym)
									}
								}
								break
							}
						}
					}
				}
				if addedInPage == 0 {
					hasMore = true
					truncatedReason = "same_timestamp_page_saturated"
					break
				}
			} else if lastMS < curStartMS && addedInPage == 0 {
				break
			}
			curStartMS = lastMS + 1
		}
		if budgetHit {
			break
		}
	}

	payload := map[string]any{
		"market":      string(m),
		"metric":      metric,
		"endpoint_id": derivSpec.endpointID,
		"data_source": "binance_rest",
		"qty_unit":    capEntry.QtyUnit,
		"has_more":    hasMore,
	}
	if expandedAllSymbols {
		payload["note"] = "Market-wide pagination fallback expanded active symbols from exchangeInfo starting at transition timestamp; delisted/exited symbols are not covered unless queried explicitly via symbol/symbols."
	}
	if truncatedReason != "" {
		payload["truncated_reason"] = truncatedReason
	}
	if hasMore {
		if nextCursorStr != "" {
			payload["next_cursor"] = nextCursorStr
		}
		if nextCursorNS > 0 {
			nextStr := strconv.FormatInt(nextCursorNS, 10)
			if payload["next_cursor"] == nil {
				payload["next_cursor"] = nextStr
			}
			payload["next_start_utc_ns"] = nextStr
		}
	}
	out, bErr := applyResponseBudget(s.Cfg, "deriv_rest", payload, "rows", rows, in.SaveToFile, outFmt, limit)
	if bErr != nil {
		return nil, nil, bErr
	}
	return nil, out, nil
}

type derivativesRESTSpec struct {
	endpointID    string
	pageCap       int
	paginated     bool
	tsField       string
	paramsBuilder func(sym string, curStartMS int64, pageLimit int) map[string]string
}

var allowedFuturesPeriods = map[string]bool{
	"5m": true, "15m": true, "30m": true, "1h": true, "2h": true, "4h": true, "6h": true, "12h": true, "1d": true,
}

func resolveDerivativesREST(m binance.Market, metric, period string, in QueryDerivativesInput, symbols []string, startNS, endNS int64) (derivativesRESTSpec, error) {
	derivePair := func(sym string) string {
		if strings.TrimSpace(in.Pair) != "" {
			return strings.ToUpper(strings.TrimSpace(in.Pair))
		}
		if idx := strings.Index(sym, "_"); idx > 0 {
			return sym[:idx]
		}
		return sym
	}
	ct := strings.ToUpper(strings.TrimSpace(in.ContractType))
	if ct == "" {
		ct = "PERPETUAL"
	}

	validatePeriod := func() error {
		if !allowedFuturesPeriods[period] {
			return fmt.Errorf("invalid period %q; allowed values: 5m, 15m, 30m, 1h, 2h, 4h, 6h, 12h, 1d", period)
		}
		return nil
	}

	hasHistWindow := startNS > 0 || endNS > 0

	addWindow := func(p map[string]string, curStartMS int64, pageLimit int) {
		if curStartMS > 0 {
			p["startTime"] = strconv.FormatInt(curStartMS, 10)
		} else if startNS > 0 {
			p["startTime"] = strconv.FormatInt(startNS/1_000_000, 10)
		}
		if endNS > 0 {
			p["endTime"] = strconv.FormatInt((endNS-1)/1_000_000, 10)
		}
		if pageLimit > 0 {
			p["limit"] = strconv.Itoa(pageLimit)
		}
	}

	if m == binance.MarketOptions {
		switch metric {
		case "options_mark", "mark_price_funding", "all":
			if hasHistWindow {
				return derivativesRESTSpec{}, fmt.Errorf("options.mark (/eapi/v1/mark) only returns current live mark/Greeks and does not support historical start_utc_ns/end_utc_ns queries")
			}
			return derivativesRESTSpec{
				endpointID: "options.mark",
				paramsBuilder: func(sym string, _ int64, _ int) map[string]string {
					if sym != "" {
						return map[string]string{"symbol": sym}
					}
					return map[string]string{}
				},
			}, nil
		case "options_open_interest", "open_interest":
			if hasHistWindow {
				return derivativesRESTSpec{}, fmt.Errorf("options.openInterest (/eapi/v1/openInterest) only returns current live open interest and does not support historical start_utc_ns/end_utc_ns queries")
			}
			if strings.TrimSpace(in.UnderlyingAsset) == "" || strings.TrimSpace(in.Expiration) == "" {
				return derivativesRESTSpec{}, fmt.Errorf("options openInterest requires underlying_asset (e.g. BTC) and expiration (e.g. 261225)")
			}
			return derivativesRESTSpec{
				endpointID: "options.openInterest",
				paramsBuilder: func(_ string, _ int64, _ int) map[string]string {
					return map[string]string{
						"underlyingAsset": strings.ToUpper(strings.TrimSpace(in.UnderlyingAsset)),
						"expiration":      strings.TrimSpace(in.Expiration),
					}
				},
			}, nil
		default:
			return derivativesRESTSpec{}, fmt.Errorf("unsupported options metric %q", metric)
		}
	}

	// usdm & coinm
	switch metric {
	case "mark_price_funding", "all":
		if hasHistWindow {
			return derivativesRESTSpec{}, fmt.Errorf("%s.premiumIndex only returns current snapshot mark/funding and does not support historical start_utc_ns/end_utc_ns queries; use source='recorder' for recorded history, metric='funding_history' for historical funding, or query_klines(kline_type='mark'/'index'/'premium')", m)
		}
		return derivativesRESTSpec{
			endpointID: string(m) + ".premiumIndex",
			paramsBuilder: func(sym string, _ int64, _ int) map[string]string {
				if sym != "" {
					return map[string]string{"symbol": sym}
				}
				return map[string]string{}
			},
		}, nil
	case "funding_history":
		return derivativesRESTSpec{
			endpointID: string(m) + ".fundingRate",
			pageCap:    1000,
			paginated:  true,
			tsField:    "fundingTime",
			paramsBuilder: func(sym string, curStartMS int64, pageLimit int) map[string]string {
				p := map[string]string{}
				if sym != "" {
					p["symbol"] = sym
				}
				addWindow(p, curStartMS, pageLimit)
				return p
			},
		}, nil
	case "open_interest":
		if hasHistWindow {
			return derivativesRESTSpec{}, fmt.Errorf("%s.openInterest only returns current open interest without historical timestamps and cannot serve start_utc_ns/end_utc_ns; use metric='open_interest_hist' (30d REST rolling / Vision metrics) or source='recorder'", m)
		}
		if len(symbols) == 0 {
			return derivativesRESTSpec{}, fmt.Errorf("open_interest requires symbol")
		}
		return derivativesRESTSpec{
			endpointID: string(m) + ".openInterest",
			paramsBuilder: func(sym string, _ int64, _ int) map[string]string {
				return map[string]string{"symbol": sym}
			},
		}, nil
	case "open_interest_hist":
		if err := validatePeriod(); err != nil {
			return derivativesRESTSpec{}, err
		}
		if m == binance.MarketCOINM && derivePair(strings.Join(symbols, "")) == "" {
			return derivativesRESTSpec{}, fmt.Errorf("coinm open_interest_hist requires pair or symbol")
		}
		return derivativesRESTSpec{
			endpointID: string(m) + ".openInterestHist",
			pageCap:    500,
			paginated:  true,
			tsField:    "timestamp",
			paramsBuilder: func(sym string, curStartMS int64, pageLimit int) map[string]string {
				p := map[string]string{"period": period}
				if m == binance.MarketCOINM {
					p["pair"] = derivePair(sym)
					p["contractType"] = ct
				} else {
					p["symbol"] = sym
				}
				addWindow(p, curStartMS, pageLimit)
				return p
			},
		}, nil
	case "top_long_short_account":
		if err := validatePeriod(); err != nil {
			return derivativesRESTSpec{}, err
		}
		if m == binance.MarketCOINM && derivePair(strings.Join(symbols, "")) == "" {
			return derivativesRESTSpec{}, fmt.Errorf("coinm top_long_short_account requires pair or symbol")
		}
		return derivativesRESTSpec{
			endpointID: string(m) + ".topLongShortAccountRatio",
			pageCap:    500,
			paginated:  true,
			tsField:    "timestamp",
			paramsBuilder: func(sym string, curStartMS int64, pageLimit int) map[string]string {
				p := map[string]string{"period": period}
				if m == binance.MarketCOINM {
					p["pair"] = derivePair(sym)
				} else {
					p["symbol"] = sym
				}
				addWindow(p, curStartMS, pageLimit)
				return p
			},
		}, nil
	case "top_long_short_position":
		if err := validatePeriod(); err != nil {
			return derivativesRESTSpec{}, err
		}
		if m == binance.MarketCOINM && derivePair(strings.Join(symbols, "")) == "" {
			return derivativesRESTSpec{}, fmt.Errorf("coinm top_long_short_position requires pair or symbol")
		}
		return derivativesRESTSpec{
			endpointID: string(m) + ".topLongShortPositionRatio",
			pageCap:    500,
			paginated:  true,
			tsField:    "timestamp",
			paramsBuilder: func(sym string, curStartMS int64, pageLimit int) map[string]string {
				p := map[string]string{"period": period}
				if m == binance.MarketCOINM {
					p["pair"] = derivePair(sym)
				} else {
					p["symbol"] = sym
				}
				addWindow(p, curStartMS, pageLimit)
				return p
			},
		}, nil
	case "global_long_short":
		if err := validatePeriod(); err != nil {
			return derivativesRESTSpec{}, err
		}
		if m == binance.MarketCOINM && derivePair(strings.Join(symbols, "")) == "" {
			return derivativesRESTSpec{}, fmt.Errorf("coinm global_long_short requires pair or symbol")
		}
		return derivativesRESTSpec{
			endpointID: string(m) + ".globalLongShortAccountRatio",
			pageCap:    500,
			paginated:  true,
			tsField:    "timestamp",
			paramsBuilder: func(sym string, curStartMS int64, pageLimit int) map[string]string {
				p := map[string]string{"period": period}
				if m == binance.MarketCOINM {
					p["pair"] = derivePair(sym)
				} else {
					p["symbol"] = sym
				}
				addWindow(p, curStartMS, pageLimit)
				return p
			},
		}, nil
	case "taker_buy_sell_vol":
		if err := validatePeriod(); err != nil {
			return derivativesRESTSpec{}, err
		}
		if m == binance.MarketCOINM {
			if derivePair(strings.Join(symbols, "")) == "" {
				return derivativesRESTSpec{}, fmt.Errorf("coinm taker_buy_sell_vol requires pair or symbol")
			}
			return derivativesRESTSpec{
				endpointID: "coinm.takerBuySellVol",
				pageCap:    500,
				paginated:  true,
				tsField:    "timestamp",
				paramsBuilder: func(sym string, curStartMS int64, pageLimit int) map[string]string {
					p := map[string]string{"pair": derivePair(sym), "contractType": ct, "period": period}
					addWindow(p, curStartMS, pageLimit)
					return p
				},
			}, nil
		}
		return derivativesRESTSpec{
			endpointID: "usdm.takerlongshortRatio",
			pageCap:    500,
			paginated:  true,
			tsField:    "timestamp",
			paramsBuilder: func(sym string, curStartMS int64, pageLimit int) map[string]string {
				p := map[string]string{"symbol": sym, "period": period}
				addWindow(p, curStartMS, pageLimit)
				return p
			},
		}, nil
	case "basis":
		if err := validatePeriod(); err != nil {
			return derivativesRESTSpec{}, err
		}
		if derivePair(strings.Join(symbols, "")) == "" {
			return derivativesRESTSpec{}, fmt.Errorf("basis requires pair or symbol")
		}
		return derivativesRESTSpec{
			endpointID: string(m) + ".basis",
			pageCap:    500,
			paginated:  true,
			tsField:    "timestamp",
			paramsBuilder: func(sym string, curStartMS int64, pageLimit int) map[string]string {
				p := map[string]string{"pair": derivePair(sym), "contractType": ct, "period": period}
				addWindow(p, curStartMS, pageLimit)
				return p
			},
		}, nil
	default:
		return derivativesRESTSpec{}, fmt.Errorf("unknown metric %q", metric)
	}
}

// ---------- 5. query_market_overview ----------

type QueryMarketOverviewInput struct {
	Action          string   `json:"action,omitempty" jsonschema:"overview (default) or capabilities"`
	Market          string   `json:"market,omitempty" jsonschema:"spot, usdm, coinm, options, or all"`
	Symbols         []string `json:"symbols,omitempty" jsonschema:"Optional symbol filter"`
	Symbol          string   `json:"symbol,omitempty" jsonschema:"Single symbol filter"`
	Search          string   `json:"search,omitempty" jsonschema:"Keyword filter when action='capabilities'"`
	IncludeRecorder *bool    `json:"include_recorder,omitempty" jsonschema:"Include Recorder index & contract spec discovery (default true)"`
	IncludeLiveREST *bool    `json:"include_live_rest,omitempty" jsonschema:"Include live REST exchangeInfo / 24hr ticker (default true)"`
	RevisionID      string   `json:"revision_id,omitempty" jsonschema:"Pinned Recorder export revision ID"`
	Offline         bool     `json:"offline,omitempty" jsonschema:"Offline zero-network mode"`
}

func (s *Server) handleQueryMarketOverview(ctx context.Context, _ *mcp.CallToolRequest, in QueryMarketOverviewInput) (*mcp.CallToolResult, map[string]any, error) {
	action := strings.ToLower(strings.TrimSpace(in.Action))
	if action == "" {
		action = "overview"
	}
	if action == "capabilities" {
		caps := binance.Capabilities(in.Market, in.Search)
		return nil, map[string]any{
			"action":       "capabilities",
			"count":        len(caps),
			"capabilities": caps,
		}, nil
	}

	m := binance.NormalizeMarket(in.Market)
	if m == "" && strings.ToLower(strings.TrimSpace(in.Market)) == "" {
		m = binance.MarketUSDM
	}
	includeRecorder := in.IncludeRecorder == nil || *in.IncludeRecorder
	includeLiveREST := in.IncludeLiveREST == nil || *in.IncludeLiveREST
	symbols := mergeSymbols(in.Symbols, in.Symbol)
	out := map[string]any{
		"action": "overview",
		"market": in.Market,
	}

	if includeRecorder && (in.RevisionID != "" || m == binance.MarketSpot || m == binance.MarketUSDM || strings.ToLower(strings.TrimSpace(in.Market)) == "all") {
		if snap, sErr := s.Recorder.SyncSnapshotWithOptions(ctx, in.RevisionID, in.Offline, recorder.SyncOptions{
			Market: string(m),
		}); sErr == nil {
			var partsSummary []map[string]any
			recSymSet := make(map[string]bool)
			recStreamSet := make(map[string]bool)
			for _, p := range snap.Partitions {
				if m != "" && string(m) != p.Manifest.Market {
					continue
				}
				pSymSet := make(map[string]bool)
				pStreamSet := make(map[string]bool)
				for _, sName := range p.Availability.RecordedSymbols {
					if u := strings.ToUpper(strings.TrimSpace(sName)); u != "" && u != "__GLOBAL__" {
						pSymSet[u] = true
						recSymSet[u] = true
					}
				}
				for _, st := range p.Availability.RecordedStreams {
					if trimmed := strings.TrimSpace(st); trimmed != "" {
						pStreamSet[trimmed] = true
						recStreamSet[trimmed] = true
					}
				}
				if len(pSymSet) == 0 || len(pStreamSet) == 0 {
					if chunks, cErr := recorder.ReadChunksJSONL(p.ChunksPath); cErr == nil {
						for _, ch := range chunks {
							if sName := ch.SymbolName(); sName != "" && sName != "__GLOBAL__" {
								pSymSet[sName] = true
								recSymSet[sName] = true
							}
							if ch.Stream != "" {
								pStreamSet[ch.Stream] = true
								recStreamSet[ch.Stream] = true
							}
						}
					}
				}
				var pSyms, pStreams []string
				for k := range pSymSet {
					pSyms = append(pSyms, k)
				}
				for k := range pStreamSet {
					pStreams = append(pStreams, k)
				}
				sort.Strings(pSyms)
				sort.Strings(pStreams)
				partsSummary = append(partsSummary, map[string]any{
					"market":           p.Manifest.Market,
					"partition_id":     p.Manifest.PartitionID,
					"state":            p.Metadata.State,
					"is_cold":          p.Metadata.IsCold,
					"min_utc_ns":       strconv.FormatInt(p.Metadata.ReceiveTimeUTCRangeNS.Min, 10),
					"max_utc_ns":       strconv.FormatInt(p.Metadata.ReceiveTimeUTCRangeNS.Max, 10),
					"recorded_symbols": pSyms,
					"recorded_streams": pStreams,
					"counts":           p.Manifest.Counts,
					"gaps_count":       len(p.Availability.Gaps),
					"discontinuities":  len(p.Availability.DiscontinuityEvents),
				})
			}
			var recordedSymbols, recordedStreams []string
			for k := range recSymSet {
				recordedSymbols = append(recordedSymbols, k)
			}
			for k := range recStreamSet {
				recordedStreams = append(recordedStreams, k)
			}
			if len(recordedSymbols) == 0 {
				if symPlan, spErr := s.Recorder.PlanQuery(snap, string(m), nil, 0, 0, false); spErr == nil && len(symPlan.RecordedSymbols) > 0 {
					recordedSymbols = symPlan.RecordedSymbols
				}
			}
			sort.Strings(recordedSymbols)
			sort.Strings(recordedStreams)
			recOverview := map[string]any{
				"revision_id":      snap.RevisionID,
				"generated_at_utc": snap.GeneratedAtUTC,
				"recorded_symbols": recordedSymbols,
				"recorded_streams": recordedStreams,
				"partitions":       partsSummary,
				"raw_access": map[string]any{
					"tool":                 "manage_local_cache",
					"actions":              []string{"estimate", "prefetch", "jobs"},
					"source":               "recorder",
					"selection_time_basis": "receive_time_utc",
					"note":                 "Use manage_local_cache(action='estimate'/'prefetch', source='recorder', market=...) to download full raw chunks (.raw.bmdr.zst) and archive manifests with SHA-256 verification (including book_ticker, full rest_observations fields, and exited symbol history). Omit streams/symbols to match all published ready chunks in that market/window.",
				},
			}

			// Inspect local/lightweight rest_observations chunks if already cached OR bounded (<= 64 MiB) to surface historical/exited symbols!
			targetM := string(m)
			if targetM == "" {
				targetM = "usdm"
			}
			if plan, pErr := s.Recorder.PlanQuery(snap, targetM, []string{"rest_observations"}, 0, 0, false); pErr == nil && plan.ReadyChunksMatched > 0 {
				// Slice to first + last rest_observations chunks BEFORE MaterializePlan to avoid downloading up to 64 MiB.
				if len(plan.PlannedChunks) > 2 {
					plan.PlannedChunks = []recorder.PlannedChunk{plan.PlannedChunks[0], plan.PlannedChunks[len(plan.PlannedChunks)-1]}
					s.Recorder.RecomputePlanObjectMetrics(plan)
				}
				if plan.EstimatedDownloadBytes <= 64*1024*1024 || in.Offline {
					if matErr := s.Recorder.MaterializePlan(ctx, plan, in.Offline, 64*1024*1024); matErr == nil {
						wReq := s.Recorder.BuildWorkerRequest("inspect_overview", plan)
						wReq.Symbols = symbols
						if wRes, wErr := s.Recorder.RunWorker(ctx, wReq); wErr == nil {
							recOverview["historical_contract_specs_count"] = len(mapStringAny(wRes["contract_specs"]))
							recOverview["historical_contract_specs_sample"] = trimMapKeys(mapStringAny(wRes["contract_specs"]), 30)
						}
					}
				} else {
					recOverview["rest_observations_plan"] = planSummaryMap(plan)
				}
			}
			out["recorder"] = recOverview
		} else {
			out["recorder_error"] = sErr.Error()
		}
	}

	if includeLiveREST && !in.Offline && m != "" {
		exCap, ok := binance.LookupCapability(string(m) + ".exchangeInfo")
		if ok {
			exParams := map[string]string{}
			if len(symbols) == 1 && (m == binance.MarketSpot) {
				exParams["symbol"] = symbols[0]
			}
			if res, err := s.Binance.ExecuteCapability(ctx, exCap, exParams, false); err == nil {
				out["live_exchange_info"] = summarizeExchangeInfo(res.Payload, m, symbols)
			} else {
				out["live_exchange_info_error"] = err.Error()
			}
		}
		if len(symbols) > 0 {
			tickID := string(m) + ".ticker.24hr"
			if m == binance.MarketOptions {
				tickID = "options.ticker"
			}
			if tCap, ok := binance.LookupCapability(tickID); ok {
				var tickers []any
				for _, sym := range symbols {
					if res, err := s.Binance.ExecuteCapability(ctx, tCap, map[string]string{"symbol": sym}, false); err == nil {
						var parsed any
						_ = json.Unmarshal(res.Payload, &parsed)
						tickers = append(tickers, parsed)
					}
				}
				if len(tickers) > 0 {
					out["live_tickers"] = tickers
				}
			}
		}
	}

	return nil, out, nil
}

func mapStringAny(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func trimMapKeys(src map[string]any, maxKeys int) map[string]any {
	if len(src) <= maxKeys {
		return src
	}
	keys := make([]string, 0, len(src))
	for k := range src {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make(map[string]any, maxKeys)
	for _, k := range keys[:maxKeys] {
		out[k] = src[k]
	}
	return out
}

func summarizeExchangeInfo(raw json.RawMessage, m binance.Market, filter []string) map[string]any {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil
	}
	listKey := "symbols"
	if m == binance.MarketOptions {
		listKey = "optionSymbols"
	}
	rawList, _ := doc[listKey].([]any)
	want := make(map[string]bool, len(filter))
	for _, s := range filter {
		want[s] = true
	}
	var active []map[string]any
	for _, item := range rawList {
		obj, ok := item.(map[string]any)
		if !ok {
			continue
		}
		sym, _ := obj["symbol"].(string)
		if len(want) > 0 && !want[sym] {
			continue
		}
		active = append(active, map[string]any{
			"symbol":       sym,
			"status":       obj["status"],
			"contractType": obj["contractType"],
			"baseAsset":    obj["baseAsset"],
			"quoteAsset":   obj["quoteAsset"],
			"underlying":   obj["underlying"],
		})
		if len(want) == 0 && len(active) >= 25 {
			break
		}
	}
	return map[string]any{
		"total_listed_count": len(rawList),
		"sample":             active,
	}
}

// ---------- 6. manage_local_cache ----------

type ManageCacheInput struct {
	Action          string   `json:"action" jsonschema:"inspect (default), estimate, prefetch, jobs, cancel, or resume"`
	Verify          bool     `json:"verify,omitempty" jsonschema:"When action='inspect', verify SHA-256 checksums of cached files"`
	Source          string   `json:"source,omitempty" jsonschema:"Cache source for estimate/prefetch: recorder (default) or binance_vision"`
	Market          string   `json:"market,omitempty" jsonschema:"spot, usdm (for recorder); spot, usdm, coinm, or options (for binance_vision)"`
	Streams         []string `json:"streams,omitempty" jsonschema:"Recorder stream names, e.g. [\"agg_trade\", \"diff_depth\", \"rest_observations\"]"`
	Symbols         []string `json:"symbols,omitempty" jsonschema:"Symbols list for Recorder filtering or Binance Vision archives"`
	Symbol          string   `json:"symbol,omitempty" jsonschema:"Single symbol convenience alias"`
	Dataset         string   `json:"dataset,omitempty" jsonschema:"Binance Vision dataset name (e.g. klines, aggTrades, trades, bookDepth, metrics, BVOLIndex)"`
	Cadence         string   `json:"cadence,omitempty" jsonschema:"Binance Vision cadence: daily (default) or monthly"`
	Interval        string   `json:"interval,omitempty" jsonschema:"Binance Vision kline interval (e.g. 1m, 1h)"`
	Period          string   `json:"period,omitempty" jsonschema:"Single Binance Vision period YYYY-MM-DD (daily) or YYYY-MM (monthly)"`
	StartUTCNS      string   `json:"start_utc_ns,omitempty" jsonschema:"Window start in UTC nanoseconds"`
	EndUTCNS        string   `json:"end_utc_ns,omitempty" jsonschema:"Window end in UTC nanoseconds"`
	IncludeBaseline bool     `json:"include_baseline,omitempty" jsonschema:"When true for Recorder estimate/prefetch, include preceding baseline snapshots/diff chain before start_utc_ns"`
	RevisionID      string   `json:"revision_id,omitempty" jsonschema:"Pinned Recorder revision ID"`
	Offline         bool     `json:"offline,omitempty" jsonschema:"Offline zero-network mode"`
	JobID           string   `json:"job_id,omitempty" jsonschema:"Prefetch job_id for jobs/cancel/resume"`
	IncludeItems    bool     `json:"include_items,omitempty" jsonschema:"When true for action='jobs', include full job items array (spilled if > 64 KiB)"`
	Description     string   `json:"description,omitempty" jsonschema:"Human label for prefetch job"`
}

func summarizeJob(job *cache.PrefetchJob, includeItems bool) map[string]any {
	if job == nil {
		return nil
	}
	m := map[string]any{
		"job_id":          job.JobID,
		"description":     job.Description,
		"state":           job.State,
		"created_at":      job.CreatedAt,
		"updated_at":      job.UpdatedAt,
		"total_items":     job.TotalItems,
		"completed_items": job.CompletedItems,
		"total_bytes":     job.TotalBytes,
		"completed_bytes": job.CompletedBytes,
	}
	if job.Spec != nil {
		m["spec"] = job.Spec
		if job.Spec.RevisionID != "" {
			m["revision_id"] = job.Spec.RevisionID
		}
	}
	if job.LastError != "" {
		m["last_error"] = job.LastError
	}
	if includeItems {
		m["items"] = job.Items
	}
	return m
}

func budgetedJobSummary(cfg *config.Config, job *cache.PrefetchJob) (map[string]any, bool) {
	if job == nil {
		return nil, false
	}
	budget := cfg.ResponseBudgetBytes
	if budget <= 0 {
		budget = 64 * 1024
	}
	if len(job.Items) > 0 && len(job.Items) <= 64 {
		full := summarizeJob(job, true)
		if raw, err := json.Marshal(full); err == nil && len(raw) <= budget-1024 {
			return full, false
		}
	}
	return summarizeJob(job, false), true
}

func summarizeJobList(jobs []*cache.PrefetchJob, includeItems bool) []map[string]any {
	out := make([]map[string]any, 0, len(jobs))
	for _, j := range jobs {
		out = append(out, summarizeJob(j, includeItems))
	}
	return out
}

func (s *Server) handleManageLocalCache(ctx context.Context, _ *mcp.CallToolRequest, in ManageCacheInput) (*mcp.CallToolResult, map[string]any, error) {
	action := strings.ToLower(strings.TrimSpace(in.Action))
	if action == "" {
		action = "inspect"
	}

	switch action {
	case "inspect":
		summary, err := s.CacheMgr.Inspect(ctx, in.Verify)
		if err != nil {
			return nil, nil, err
		}
		jobs, _ := s.Jobs.ListJobs()
		jobSummaries := summarizeJobList(jobs, false)
		out := map[string]any{
			"action":  "inspect",
			"summary": summary,
		}
		latestPath := filepath.Join(s.Cfg.DataDir, "recorder", "latest.json")
		if raw, rErr := os.ReadFile(latestPath); rErr == nil {
			var latest recorder.LatestIndex
			if json.Unmarshal(raw, &latest) == nil {
				out["cached_latest_recorder_revision"] = latest.RevisionID
				out["cached_latest_generated_at"] = latest.GeneratedAtUTC
			}
		}
		budgeted, bErr := applyResponseBudget(s.Cfg, "cache_inspect_jobs", out, "jobs", jobSummaries, false, "jsonl", 20)
		if bErr != nil {
			return nil, nil, bErr
		}
		return nil, budgeted, nil

	case "jobs":
		if in.JobID != "" {
			if !in.IncludeItems {
				job, err := s.Jobs.LoadJobSummary(in.JobID)
				if err != nil {
					return nil, nil, err
				}
				if job.TotalItems > 0 && job.TotalItems <= 64 {
					if full, lErr := s.Jobs.LoadJob(in.JobID); lErr == nil {
						jobMap, omitted := budgetedJobSummary(s.Cfg, full)
						return nil, map[string]any{
							"action":        "jobs",
							"job":           jobMap,
							"items_omitted": omitted,
							"items_count":   full.TotalItems,
						}, nil
					}
				}
				return nil, map[string]any{
					"action":        "jobs",
					"job":           summarizeJob(job, false),
					"items_omitted": true,
					"items_count":   job.TotalItems,
				}, nil
			}
			job, err := s.Jobs.LoadJob(in.JobID)
			if err != nil {
				return nil, nil, err
			}
			itemRows := make([]map[string]any, 0, len(job.Items))
			for _, it := range job.Items {
				itemRows = append(itemRows, map[string]any{
					"key":           it.Key,
					"dest_rel_path": it.DestRelPath,
					"source_url":    it.SourceURL,
					"sha256":        it.SHA256,
					"size_bytes":    it.SizeBytes,
					"completed":     it.Completed,
					"error":         it.Error,
				})
			}
			payload := map[string]any{
				"action": "jobs",
				"job":    summarizeJob(job, false),
			}
			budgeted, bErr := applyResponseBudget(s.Cfg, "cache_job_items", payload, "items", itemRows, false, "jsonl", 50)
			if bErr != nil {
				return nil, nil, bErr
			}
			return nil, budgeted, nil
		}
		jobs, err := s.Jobs.ListJobs()
		if err != nil {
			return nil, nil, err
		}
		jobSummaries := summarizeJobList(jobs, false)
		budgeted, bErr := applyResponseBudget(s.Cfg, "cache_jobs", map[string]any{"action": "jobs"}, "jobs", jobSummaries, false, "jsonl", 50)
		if bErr != nil {
			return nil, nil, bErr
		}
		return nil, budgeted, nil

	case "cancel":
		if in.JobID == "" {
			return nil, nil, fmt.Errorf("job_id is required for action=cancel")
		}
		job, err := s.Jobs.Cancel(in.JobID)
		if err != nil {
			return nil, nil, err
		}
		return nil, map[string]any{
			"action":        "cancel",
			"job":           summarizeJob(job, false),
			"items_omitted": true,
			"items_count":   job.TotalItems,
		}, nil

	case "resume":
		if in.JobID == "" {
			return nil, nil, fmt.Errorf("job_id is required for action=resume")
		}
		existing, err := s.Jobs.LoadJob(in.JobID)
		if err != nil {
			return nil, nil, err
		}
		job, err := s.Jobs.StartOrResume(existing.Description, existing.Items, in.JobID)
		if err != nil {
			return nil, nil, err
		}
		return nil, map[string]any{
			"action":        "resume",
			"job":           summarizeJob(job, false),
			"items_omitted": true,
			"items_count":   job.TotalItems,
		}, nil

	case "estimate", "prefetch":
		sourcePref := strings.ToLower(strings.TrimSpace(in.Source))
		if sourcePref == "" && strings.TrimSpace(in.Dataset) != "" {
			sourcePref = "binance_vision"
		}
		if sourcePref == "" {
			sourcePref = "recorder"
		}
		startNS, endNS, err := parseNSBounds(in.StartUTCNS, in.EndUTCNS)
		if err != nil {
			return nil, nil, err
		}
		symbols := mergeSymbols(in.Symbols, in.Symbol)

		if sourcePref == "binance_vision" {
			m := binance.NormalizeMarket(in.Market)
			if m == "" {
				return nil, nil, fmt.Errorf("Binance Vision estimate/prefetch requires market=spot, usdm, coinm, or options (got %q)", in.Market)
			}
			if len(symbols) == 0 {
				return nil, nil, fmt.Errorf("Binance Vision estimate/prefetch requires at least one symbol")
			}
			cadence := strings.ToLower(strings.TrimSpace(in.Cadence))
			if cadence == "" {
				cadence = "daily"
			}
			dataset := strings.TrimSpace(in.Dataset)
			if dataset == "" {
				dataset = "klines"
			}
			var periods []string
			var truncated bool
			var nextStartNS int64
			if strings.TrimSpace(in.Period) != "" {
				periods = []string{strings.TrimSpace(in.Period)}
			} else if startNS > 0 {
				if cadence == "monthly" {
					periods, truncated, nextStartNS = monthsForNSWindow(startNS, endNS, 24)
				} else {
					periods, truncated, nextStartNS = datesForNSWindow(startNS, endNS, 31)
				}
			} else {
				return nil, nil, fmt.Errorf("Binance Vision estimate/prefetch requires period or start_utc_ns")
			}

			var reqs []binance.VisionArchiveRequest
			for _, sym := range symbols {
				for _, per := range periods {
					req := binance.VisionArchiveRequest{
						Market:   m,
						Cadence:  cadence,
						Dataset:  dataset,
						Symbol:   sym,
						Interval: strings.TrimSpace(in.Interval),
						Period:   per,
					}
					if _, vErr := binance.VisionRelativePath(req); vErr != nil {
						return nil, nil, vErr
					}
					reqs = append(reqs, req)
				}
			}

			if action == "estimate" {
				var planned []map[string]any
				cachedCount := 0
				for _, req := range reqs {
					relSub, cached, shaHex, _, lErr := s.Binance.InspectVisionArchiveLocal(req)
					if lErr != nil {
						return nil, nil, lErr
					}
					if cached {
						cachedCount++
					}
					entry := map[string]any{
						"symbol":   req.Symbol,
						"period":   req.Period,
						"rel_sub":  relSub,
						"cached":   cached,
					}
					if shaHex != "" {
						entry["sha256"] = shaHex
					}
					planned = append(planned, entry)
				}
				est := map[string]any{
					"action":           "estimate",
					"source":           "binance_vision",
					"market":           string(m),
					"dataset":          dataset,
					"cadence":          cadence,
					"archives_planned": len(reqs),
					"already_cached":   cachedCount,
					"download_needed":  len(reqs) - cachedCount,
					"archives":         planned,
					"has_more":         truncated,
				}
				if truncated && nextStartNS > 0 {
					est["next_start_utc_ns"] = strconv.FormatInt(nextStartNS, 10)
				}
				return nil, est, nil
			}

			if in.Offline {
				return nil, nil, fmt.Errorf("cannot start network prefetch when offline=true")
			}
			var items []cache.JobItem
			for _, req := range reqs {
				it, bErr := s.Binance.BuildVisionPrefetchJobItem(ctx, req)
				if bErr != nil {
					return nil, nil, bErr
				}
				items = append(items, it)
			}
			desc := strings.TrimSpace(in.Description)
			if desc == "" {
				desc = fmt.Sprintf("prefetch vision %s/%s/%s symbols=%v (%d archives)", m, cadence, dataset, symbols, len(items))
			}
			job, err := s.Jobs.StartOrResume(desc, items, in.JobID)
			if err != nil {
				return nil, nil, err
			}
			jobMap, omitted := budgetedJobSummary(s.Cfg, job)
			resMap := map[string]any{
				"action":           "prefetch",
				"source":           "binance_vision",
				"archives_planned": len(items),
				"has_more":         truncated,
				"job":              jobMap,
				"items_omitted":    omitted,
				"items_count":      job.TotalItems,
			}
			if truncated && nextStartNS > 0 {
				resMap["next_start_utc_ns"] = strconv.FormatInt(nextStartNS, 10)
			}
			return nil, resMap, nil
		}

		m := binance.NormalizeMarket(in.Market)
		if m != binance.MarketSpot && m != binance.MarketUSDM {
			return nil, nil, fmt.Errorf("Recorder estimate/prefetch requires market=spot or market=usdm (got %q)", in.Market)
		}
		hasDiffDepth := len(in.Streams) == 0
		var nonDepthStreams []string
		for _, st := range in.Streams {
			trimmed := strings.TrimSpace(st)
			if trimmed == "" {
				continue
			}
			if trimmed == "diff_depth" {
				hasDiffDepth = true
			} else if trimmed != "rest_observations" {
				nonDepthStreams = append(nonDepthStreams, trimmed)
			}
		}
		snap, err := s.Recorder.SyncSnapshotWithOptions(ctx, in.RevisionID, in.Offline, recorder.SyncOptions{
			Market:                   string(m),
			StartUTCNS:               startNS,
			EndUTCNS:                 endNS,
			PreferExchangeTime:       false,
			IncludePrecedingBaseline: in.IncludeBaseline && hasDiffDepth,
		})
		if err != nil {
			return nil, nil, err
		}
		var plan *recorder.QueryPlan
		if in.IncludeBaseline && hasDiffDepth {
			allowProbe := action == "prefetch" && !in.Offline
			obPlan, _, obErr := s.resolveOrderbookPlan(ctx, snap, string(m), symbols, startNS, endNS, in.Offline || !allowProbe, allowProbe, nil)
			if obErr != nil {
				return nil, nil, obErr
			}
			plan = obPlan
			if len(in.Streams) == 0 || len(nonDepthStreams) > 0 {
				var targetStreams []string
				if len(in.Streams) > 0 {
					targetStreams = nonDepthStreams
				} else {
					// When streams is omitted ("all"), union orderbook warmup+window plan with target-window non-depth streams.
					targetStreams = []string{"agg_trade", "book_ticker", "liquidation", "mark_price", "rest_observations"}
				}
				extraPlan, eErr := s.Recorder.PlanQueryWithOptions(snap, recorder.PlanOptions{
					Market:                   string(m),
					Streams:                  targetStreams,
					Symbols:                  symbols,
					StartUTCNS:               startNS,
					EndUTCNS:                 endNS,
					IncludePrecedingBaseline: false,
				})
				if eErr != nil {
					return nil, nil, eErr
				}
				plan = recorder.MergeQueryPlans(obPlan, extraPlan, s.Recorder)
				plan.RequestedStartUTCNS = startNS
				plan.RequestedEndUTCNS = endNS
				plan.WarmupConfirmed = obPlan.WarmupConfirmed
				plan.BaselineStatus = obPlan.BaselineStatus
				plan.BaselineSnapshots = obPlan.BaselineSnapshots
				plan.MissingProbeChunks = obPlan.MissingProbeChunks
				plan.EstimatedProbeDownloadBytes = obPlan.EstimatedProbeDownloadBytes
			}
		} else {
			plan, err = s.Recorder.PlanQueryWithOptions(snap, recorder.PlanOptions{
				Market:                   string(m),
				Streams:                  in.Streams,
				Symbols:                  symbols,
				StartUTCNS:               startNS,
				EndUTCNS:                 endNS,
				IncludePrecedingBaseline: in.IncludeBaseline,
			})
			if err != nil {
				return nil, nil, err
			}
			plan.RequestedStartUTCNS = startNS
			plan.RequestedEndUTCNS = endNS
		}
		warmupIncluded := in.IncludeBaseline && (!hasDiffDepth || plan.WarmupConfirmed)
		warmupConfirmed := in.IncludeBaseline && (!hasDiffDepth || plan.WarmupConfirmed)
		var warmupNote string
		if hasDiffDepth && startNS > 0 && !in.IncludeBaseline {
			warmupNote = "Target window raw chunks only; offline query_orderbook over this window also requires preceding rest_observations depth_snapshot and diff_depth bridge chain (set include_baseline=true with streams=['diff_depth','rest_observations'], or raise max_download_bytes on query_orderbook)."
		} else if hasDiffDepth && in.IncludeBaseline && plan.BaselineStatus == "needs_inspection" {
			warmupNote = fmt.Sprintf("Orderbook baseline requires inspecting %d uncached rest_observations probe chunk(s) (~%.2f MiB); warmup is NOT confirmed yet until probe objects are prefetched or inspected.", len(plan.MissingProbeChunks), float64(plan.EstimatedProbeDownloadBytes)/(1024*1024))
		} else if hasDiffDepth && in.IncludeBaseline && !plan.WarmupConfirmed {
			warmupNote = "No verified pre-start depth_snapshot baseline was found in rest_observations for this window; offline orderbook reconstruction may lack a starting baseline."
		}
		if action == "estimate" {
			out := map[string]any{
				"action":               "estimate",
				"source":               "recorder",
				"selection_time_basis": plan.SelectionTimeBasis,
				"warmup_included":      warmupIncluded,
				"warmup_confirmed":     warmupConfirmed,
				"note":                 "Recorder raw chunk estimate/prefetch selects chunks by receive_time_utc metadata; omitting streams/symbols includes all ready streams/symbols in the partition.",
				"estimate":             planSummaryMap(plan),
			}
			if warmupNote != "" {
				out["warmup_note"] = warmupNote
			}
			return nil, out, nil
		}
		if in.Offline {
			return nil, nil, fmt.Errorf("cannot start network prefetch when offline=true")
		}
		items := s.Recorder.BuildPrefetchJobItems(plan)
		desc := strings.TrimSpace(in.Description)
		if desc == "" {
			desc = fmt.Sprintf("prefetch %s rev=%s streams=%v", m, plan.RevisionID, in.Streams)
		}
		var manifestSHA string
		if snap != nil && snap.ManifestPath != "" {
			if sha, _, hErr := cache.FileSHA256(snap.ManifestPath); hErr == nil {
				manifestSHA = sha
			}
		}
		var depStreams []string
		reqSet := make(map[string]bool, len(in.Streams))
		for _, rs := range in.Streams {
			reqSet[strings.ToLower(strings.TrimSpace(rs))] = true
		}
		for _, ps := range plan.Streams {
			if !reqSet[strings.ToLower(strings.TrimSpace(ps))] {
				depStreams = append(depStreams, ps)
			}
		}
		var startStr, endStr string
		if startNS > 0 {
			startStr = strconv.FormatInt(startNS, 10)
		}
		if endNS > 0 {
			endStr = strconv.FormatInt(endNS, 10)
		}
		jobSpec := &cache.JobSpec{
			Source:            "recorder",
			RevisionID:        plan.RevisionID,
			ManifestSHA256:    manifestSHA,
			Market:            string(m),
			Symbols:           append([]string(nil), symbols...),
			RequestedStreams:  append([]string(nil), in.Streams...),
			DependencyStreams: depStreams,
			StartUTCNS:        startStr,
			EndUTCNS:          endStr,
			ClockPolicy:       "recorder_receive_utc_ns",
			IncludeBaseline:   in.IncludeBaseline,
			DataRoot:          s.Cfg.DataDir,
		}
		job, err := s.Jobs.StartOrResumeWithSpec(desc, items, in.JobID, jobSpec)
		if err != nil {
			return nil, nil, err
		}
		jobMap, omitted := budgetedJobSummary(s.Cfg, job)
		out := map[string]any{
			"action":               "prefetch",
			"source":               "recorder",
			"selection_time_basis": plan.SelectionTimeBasis,
			"warmup_included":      warmupIncluded,
			"warmup_confirmed":     warmupConfirmed,
			"note":                 "Recorder raw chunk estimate/prefetch selects chunks by receive_time_utc metadata.",
			"estimate":             planSummaryMap(plan),
			"job":                  jobMap,
			"items_omitted":        omitted,
			"items_count":          job.TotalItems,
		}
		if warmupNote != "" {
			out["warmup_note"] = warmupNote
		}
		return nil, out, nil

	default:
		return nil, nil, fmt.Errorf("unknown manage_local_cache action %q", in.Action)
	}
}

func monthsForNSWindow(startNS, endNS int64, maxMonths int) (months []string, truncated bool, nextStartNS int64) {
	if startNS <= 0 {
		return nil, false, 0
	}
	if endNS <= startNS {
		endNS = startNS + int64(24*time.Hour)
	}
	if maxMonths <= 0 {
		maxMonths = 24
	}
	st := time.Unix(0, startNS).UTC()
	en := time.Unix(0, endNS-1).UTC()
	cur := time.Date(st.Year(), st.Month(), 1, 0, 0, 0, 0, time.UTC)
	endMonth := time.Date(en.Year(), en.Month(), 1, 0, 0, 0, 0, time.UTC)
	for !cur.After(endMonth) {
		if len(months) >= maxMonths {
			return months, true, cur.UnixNano()
		}
		months = append(months, cur.Format("2006-01"))
		cur = cur.AddDate(0, 1, 0)
	}
	return months, false, 0
}

// ---------- 7. query_public_endpoint ----------

type QueryPublicEndpointInput struct {
	EndpointID   string            `json:"endpoint_id" jsonschema:"Allowlisted capability endpoint_id from query_market_overview(action='capabilities')"`
	Params       map[string]string `json:"params,omitempty" jsonschema:"Query parameters (symbol, interval, period, duration_seconds, max_events, etc.)"`
	Offline      bool              `json:"offline,omitempty" jsonschema:"Offline zero-network mode (serves TTL cache when present)"`
	SaveToFile   bool              `json:"save_to_file,omitempty" jsonschema:"Save response payload to BINANCE_MCP_DATA_DIR/results"`
	OutputFormat string            `json:"output_format,omitempty" jsonschema:"json or jsonl"`
}

func (s *Server) handleQueryPublicEndpoint(ctx context.Context, _ *mcp.CallToolRequest, in QueryPublicEndpointInput) (*mcp.CallToolResult, map[string]any, error) {
	capEntry, ok := binance.LookupCapability(strings.TrimSpace(in.EndpointID))
	if !ok {
		return nil, nil, fmt.Errorf("endpoint_id %q is not in the allowlisted Binance capabilities directory; use query_market_overview(action='capabilities') to discover valid endpoints", in.EndpointID)
	}
	res, err := s.Binance.ExecuteCapability(ctx, capEntry, in.Params, in.Offline)
	if err != nil {
		return nil, nil, err
	}

	budget := s.Cfg.ResponseBudgetBytes
	if budget <= 0 {
		budget = 64 * 1024
	}
	out := map[string]any{
		"endpoint_id":     res.EndpointID,
		"market":          string(capEntry.Market),
		"transport":       capEntry.Transport,
		"url":             res.URL,
		"status_code":     res.StatusCode,
		"from_cache":      res.FromCache,
		"fetched_at_utc":  res.FetchedAt,
		"qty_unit":        capEntry.QtyUnit,
		"time_unit":       capEntry.TimeUnit,
		"payload":         json.RawMessage(res.Payload),
	}
	encoded, _ := json.Marshal(out)
	if in.SaveToFile || len(encoded) > budget-512 {
		ext := "json"
		if strings.ToLower(in.OutputFormat) == "jsonl" {
			ext = "jsonl"
		}
		outPath := makeResultFilePath(s.Cfg, strings.ReplaceAll(capEntry.EndpointID, ".", "_"), ext)
		if wErr := os.MkdirAll(filepath.Dir(outPath), 0o755); wErr != nil {
			return nil, nil, fmt.Errorf("create result dir for %s: %w", outPath, wErr)
		}
		if wErr := os.WriteFile(outPath, res.Payload, 0o644); wErr != nil {
			return nil, nil, fmt.Errorf("write result file %s: %w", outPath, wErr)
		}
		out["result_file"] = outPath
		if len(encoded) > budget-512 {
			// Replace huge array/object payload with concise preview so JSON stays well under 64 KiB.
			var arr []any
			if json.Unmarshal(res.Payload, &arr) == nil {
				n := len(arr)
				if n > 20 {
					n = 20
				}
				for n > 0 {
					out["payload"] = arr[:n]
					out["total_items"] = len(arr)
					out["returned_items"] = n
					out["truncated"] = true
					if b, err := json.Marshal(out); err == nil && len(b) <= budget-512 {
						break
					}
					n = n / 2
				}
			} else {
				delete(out, "payload")
				out["truncated"] = true
				out["payload_bytes"] = len(res.Payload)
				out["note"] = "Payload exceeded 64 KiB budget; full payload saved to result_file."
			}
		}
	}
	return nil, out, nil
}

func (s *Server) planOrderbookWithBaseline(
	ctx context.Context,
	snap *recorder.SyncedSnapshot,
	market string,
	symbols []string,
	startNS int64,
	endNS int64,
	offline bool,
	maxDownloadBytes int64,
) (*recorder.QueryPlan, int64, error) {
	var budget *recorder.DownloadBudget
	if !offline && maxDownloadBytes > 0 {
		budget = &recorder.DownloadBudget{MaxBytes: maxDownloadBytes}
	} else if !offline {
		budget = &recorder.DownloadBudget{MaxBytes: recorder.DefaultAutoDownloadCapBytes}
	}
	return s.planOrderbookWithBaselineBudget(ctx, snap, market, symbols, startNS, endNS, offline, budget)
}

func (s *Server) planOrderbookWithBaselineBudget(
	ctx context.Context,
	snap *recorder.SyncedSnapshot,
	market string,
	symbols []string,
	startNS int64,
	endNS int64,
	offline bool,
	budget *recorder.DownloadBudget,
) (*recorder.QueryPlan, int64, error) {
	return s.resolveOrderbookPlan(ctx, snap, market, symbols, startNS, endNS, offline, true, budget)
}

func (s *Server) resolveOrderbookPlan(
	ctx context.Context,
	snap *recorder.SyncedSnapshot,
	market string,
	symbols []string,
	startNS int64,
	endNS int64,
	offline bool,
	allowNetworkProbe bool,
	budget *recorder.DownloadBudget,
) (*recorder.QueryPlan, int64, error) {
	planStart := startNS
	foundBeforeBySym := make(map[string]bool, len(symbols))
	baselineHints := make(map[string]recorder.OrderbookBaselineHint, len(symbols))
	probeIncomplete := false
	var missingProbeChunks []string
	var estimatedProbeBytes int64
	seenProbeChunk := make(map[string]bool)

	recordMissingProbe := func(p *recorder.QueryPlan) {
		if p == nil {
			return
		}
		probeIncomplete = true
		estimatedProbeBytes += p.EstimatedDownloadBytes
		for _, pc := range p.PlannedChunks {
			if (!pc.RawCached || !pc.ManifestCached) && !seenProbeChunk[pc.Chunk.ChunkID] {
				seenProbeChunk[pc.Chunk.ChunkID] = true
				missingProbeChunks = append(missingProbeChunks, pc.Chunk.ChunkID)
			}
		}
	}

	parseInspectBeforeMap := func(inspectRes map[string]any) {
		recordHint := func(symKey string, ts int64, uid int64, chunkID string) {
			if ts <= 0 {
				return
			}
			norm := strings.ToUpper(strings.TrimSpace(symKey))
			if norm == "" {
				norm = "*"
			} else {
				foundBeforeBySym[norm] = true
			}
			prev, exists := baselineHints[norm]
			if !exists || ts > prev.ReceiveTimeUTCNS || (ts == prev.ReceiveTimeUTCNS && uid > prev.LastUpdateID) {
				baselineHints[norm] = recorder.OrderbookBaselineHint{
					ReceiveTimeUTCNS: ts,
					LastUpdateID:     uid,
					SourceChunkID:    chunkID,
				}
			}
			if planStart == 0 || ts < planStart {
				planStart = ts
			}
		}

		if richMap := mapStringAny(inspectRes["latest_before_start_snapshots"]); len(richMap) > 0 {
			wanted := symbols
			if len(wanted) == 0 {
				for k := range richMap {
					wanted = append(wanted, k)
				}
			}
			for _, sym := range wanted {
				entry := mapStringAny(richMap[sym])
				if len(entry) == 0 {
					continue
				}
				rawTS, _ := entry["receive_time_utc_ns"].(string)
				ts, err := recorder.ParseNSString(rawTS)
				if err != nil || ts <= 0 {
					continue
				}
				var uid int64
				switch v := entry["last_update_id"].(type) {
				case string:
					uid, _ = recorder.ParseNSString(v)
				case json.Number:
					uid, _ = v.Int64()
				case float64:
					uid = int64(v)
				case int64:
					uid = v
				case int:
					uid = int64(v)
				}
				cid, _ := entry["source_chunk_id"].(string)
				recordHint(sym, ts, uid, cid)
			}
		}

		applyTS := func(sym string, rawVal any) {
			rawStr, ok := rawVal.(string)
			if !ok || strings.TrimSpace(rawStr) == "" {
				return
			}
			if beforeNS, pErr := recorder.ParseNSString(rawStr); pErr == nil && beforeNS > 0 {
				norm := strings.ToUpper(strings.TrimSpace(sym))
				if norm == "" {
					norm = "*"
				}
				if _, exists := baselineHints[norm]; !exists {
					recordHint(sym, beforeNS, 0, "")
				} else if norm != "*" {
					foundBeforeBySym[norm] = true
				}
			}
		}
		if beforeMap := mapStringAny(inspectRes["latest_before_start_ns"]); len(beforeMap) > 0 {
			if len(symbols) > 0 {
				for _, sym := range symbols {
					if val, exists := beforeMap[sym]; exists {
						applyTS(sym, val)
					}
				}
			} else {
				for k, val := range beforeMap {
					applyTS(k, val)
				}
			}
		} else if rawBefore, ok := inspectRes["latest_before_start_ns"].(string); ok && rawBefore != "" {
			applyTS("", rawBefore)
		}
	}

	missingSnapSymbols := func() []string {
		if len(symbols) == 0 {
			return nil
		}
		var missing []string
		for _, sym := range symbols {
			if !foundBeforeBySym[sym] {
				missing = append(missing, sym)
			}
		}
		return missing
	}

	snapPlan, sPlanErr := s.Recorder.PlanQueryWithOptions(snap, recorder.PlanOptions{
		Market:                   market,
		Streams:                  []string{"rest_observations"},
		Symbols:                  symbols,
		StartUTCNS:               startNS,
		EndUTCNS:                 endNS,
		IncludePrecedingBaseline: true,
		OrderbookMode:            true,
	})
	if sPlanErr != nil {
		return nil, planStart, fmt.Errorf("plan orderbook baseline snapshots: %w", sPlanErr)
	}

	inspectCandidatePlan := func(p *recorder.QueryPlan, targetSyms []string) (bool, error) {
		if p == nil || p.ReadyChunksMatched == 0 {
			return false, nil
		}
		p.RequestedStartUTCNS = startNS
		p.RequestedEndUTCNS = endNS
		p.RequestedSymbols = symbols
		canInspectOffline := s.Recorder.PlanAllObjectsCached(p)
		if !allowNetworkProbe && !canInspectOffline {
			// Estimate mode must inspect cached REST chunks only and NEVER pull uncached files over HTTP.
			// Try partial offline subset if at least one candidate chunk & its catalog are cached.
			var cachedOnly []recorder.PlannedChunk
			for _, pc := range p.PlannedChunks {
				if pc.RawCached && pc.ManifestCached {
					cachedOnly = append(cachedOnly, pc)
				}
			}
			recordMissingProbe(p)
			if len(cachedOnly) == 0 {
				return false, nil
			}
			subPlan := *p
			subPlan.PlannedChunks = cachedOnly
			s.Recorder.RecomputePlanObjectMetrics(&subPlan)
			if subPlan.MissingCatalogCount > 0 {
				return false, nil
			}
			p = &subPlan
		} else {
			if matErr := s.Recorder.MaterializePlanWithBudget(ctx, p, offline, 0, budget); matErr != nil {
				return false, matErr
			}
		}
		inspectReq := s.Recorder.BuildWorkerRequest("inspect_orderbook_snapshots", p)
		inspectReq.Symbols = targetSyms
		inspectReq.StartUTCNS = startNS
		inspectReq.EndUTCNS = endNS
		inspectRes, iErr := s.Recorder.RunWorker(ctx, inspectReq)
		if iErr != nil {
			return false, fmt.Errorf("inspect orderbook snapshots: %w", iErr)
		}
		parseInspectBeforeMap(inspectRes)
		return true, nil
	}

	chunkPlanEarliestMin := func(p *recorder.QueryPlan) int64 {
		var minNS int64
		if p != nil {
			for _, pc := range p.PlannedChunks {
				cMin, _, hasRange := pc.Chunk.EffectiveTimeRangeNS(false)
				if !hasRange || cMin <= 0 {
					cMin = pc.Chunk.CreatedAtUTCNS
				}
				if cMin > 0 && (minNS == 0 || cMin < minNS) {
					minNS = cMin
				}
			}
		}
		if minNS == 0 && p != nil {
			for _, sp := range p.SelectedPartitions {
				pMin := sp.Metadata.ReceiveTimeUTCRangeNS.Min
				if pMin > 0 && (minNS == 0 || pMin < minNS) {
					minNS = pMin
				}
			}
		}
		return minNS
	}

	if snapPlan != nil && snapPlan.ReadyChunksMatched > 0 {
		if _, err := inspectCandidatePlan(snapPlan, symbols); err != nil {
			return nil, planStart, err
		}

		earliestInspectedMin := chunkPlanEarliestMin(snapPlan)
		for missing := missingSnapSymbols(); len(missing) > 0 && earliestInspectedMin > 0; missing = missingSnapSymbols() {
			olderPlan, oErr := s.Recorder.PlanQueryWithOptions(snap, recorder.PlanOptions{
				Market:                   market,
				Streams:                  []string{"rest_observations"},
				Symbols:                  missing,
				StartUTCNS:               earliestInspectedMin,
				EndUTCNS:                 earliestInspectedMin,
				IncludePrecedingBaseline: true,
				OrderbookMode:            true,
			})
			if oErr != nil {
				return nil, planStart, fmt.Errorf("plan earlier orderbook snapshots: %w", oErr)
			}
			if olderPlan == nil || olderPlan.ReadyChunksMatched == 0 {
				break
			}
			nextEarliestMin := chunkPlanEarliestMin(olderPlan)
			if _, err := inspectCandidatePlan(olderPlan, missing); err != nil {
				return nil, planStart, err
			}
			if nextEarliestMin == 0 || nextEarliestMin >= earliestInspectedMin {
				break
			}
			earliestInspectedMin = nextEarliestMin
		}
	}

	stage2Opts := recorder.PlanOptions{
		Market:                   market,
		Streams:                  []string{"diff_depth", "rest_observations"},
		Symbols:                  symbols,
		StartUTCNS:               startNS,
		EndUTCNS:                 endNS,
		IncludePrecedingBaseline: true,
		OrderbookMode:            true,
		IncludeExchangeInfo:      true,
		BaselineSnapshots:        baselineHints,
	}
	plan, err := s.Recorder.PlanQueryWithOptions(snap, stage2Opts)
	if err != nil {
		return nil, planStart, err
	}
	if allowNetworkProbe && !offline && len(baselineHints) > 0 {
		if fetched, hErr := s.Recorder.HydrateOrderbookBridgeManifests(ctx, plan, false, budget); hErr != nil {
			return nil, planStart, hErr
		} else if fetched > 0 {
			plan, err = s.Recorder.PlanQueryWithOptions(snap, stage2Opts)
			if err != nil {
				return nil, planStart, err
			}
		}
	}

	plan.RequestedStartUTCNS = startNS
	plan.RequestedEndUTCNS = endNS
	if len(baselineHints) > 0 {
		plan.BaselineSnapshots = baselineHints
	}
	allSymsFound := len(baselineHints) > 0
	if len(symbols) > 0 {
		for _, sym := range symbols {
			if _, ok := baselineHints[strings.ToUpper(sym)]; !ok {
				if _, okStar := baselineHints["*"]; !okStar {
					allSymsFound = false
					break
				}
			}
		}
	}
	if probeIncomplete {
		plan.BaselineStatus = "needs_inspection"
		plan.WarmupConfirmed = false
		plan.MissingProbeChunks = missingProbeChunks
		plan.EstimatedProbeDownloadBytes = estimatedProbeBytes
	} else if allSymsFound {
		plan.BaselineStatus = "resolved"
		plan.WarmupConfirmed = true
	} else {
		plan.BaselineStatus = "none"
		plan.WarmupConfirmed = false
	}
	return plan, planStart, nil
}

func (s *Server) planAndHydrateRecorder(ctx context.Context, snap *recorder.SyncedSnapshot, opts recorder.PlanOptions, offline bool) (*recorder.QueryPlan, error) {
	plan, err := s.Recorder.PlanQueryWithOptions(snap, opts)
	if err != nil || offline || plan.UnknownExchangeRangeChunks == 0 {
		return plan, err
	}
	if fetched, hErr := s.Recorder.HydrateMissingManifests(ctx, plan, false); hErr == nil && fetched > 0 {
		return s.Recorder.PlanQueryWithOptions(snap, opts)
	}
	return plan, nil
}

func isRecorderSupportedMetric(metric string) bool {
	switch metric {
	case "", "all", "mark_price_funding", "open_interest",
		"open_interest_hist", "open_interest_statistics_5m",
		"top_long_short_account", "top_long_short_account_ratio", "top_long_short_account_ratio_5m",
		"top_long_short_position", "top_long_short_position_ratio", "top_long_short_position_ratio_5m",
		"global_long_short", "global_long_short_ratio", "global_long_short_account_ratio", "global_long_short_ratio_5m",
		"taker_buy_sell_vol", "taker_buy_sell_volume", "taker_buy_sell_ratio", "taker_buy_sell_volume_5m",
		"contract_specs":
		return true
	default:
		return false
	}
}
