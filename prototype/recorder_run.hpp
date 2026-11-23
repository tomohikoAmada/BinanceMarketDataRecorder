// Local C1 recorder entry point. Network fixtures expose the Binance payloads on loopback.
static_assert(std::atomic<bool>::is_always_lock_free);
std::atomic<bool> interrupted{false};

void interrupt(int) { interrupted.store(true, std::memory_order_relaxed); }

std::int64_t peak_rss() {
    struct rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage) != 0)
        throw std::runtime_error("getrusage failed");
#ifdef __APPLE__
    return usage.ru_maxrss;
#else
    return usage.ru_maxrss * 1024;
#endif
}

class AttemptWindow {
    std::deque<std::pair<steady_clock::time_point, unsigned>> attempts_;
    std::size_t limit_, used_ = 0;
    seconds period_;

  public:
    AttemptWindow(std::size_t limit, seconds period) : limit_(limit), period_(period) {}
    steady_clock::time_point ready_at(steady_clock::time_point now, unsigned weight = 1) {
        while (!attempts_.empty() && attempts_.front().first + period_ <= now) {
            used_ -= attempts_.front().second;
            attempts_.pop_front();
        }
        return used_ + weight <= limit_ ? now : attempts_.front().first + period_;
    }
    void charge(steady_clock::time_point now, unsigned weight = 1) {
        if (weight) {
            attempts_.emplace_back(now, weight);
            used_ += weight;
        }
    }
};

void status_line(const Json& event) { std::fprintf(stderr, "%s\n", event.dump().c_str()); }

seconds cooldown_delay(const RestResult& result) {
    std::uint64_t requested = 0;
    const auto* end = result.retry_after.data() + result.retry_after.size();
    const auto parsed = std::from_chars(result.retry_after.data(), end, requested);
    if (parsed.ec == std::errc::result_out_of_range || requested > 86400)
        throw std::overflow_error("REST Retry-After exceeds one day; operator restart required");
    if (parsed.ec != std::errc{} || parsed.ptr != end) {
        const auto date = curl_getdate(result.retry_after.c_str(), nullptr);
        const auto now = std::time(nullptr);
        if (date > now && date - now > 86400)
            throw std::overflow_error("REST Retry-After exceeds one day; operator restart required");
        requested = date > now ? static_cast<std::uint64_t>(date - now)
                              : (result.status == 418 ? 3600 : 300);
    }
    return seconds(std::max<std::uint64_t>(1, requested));
}

void run_core_rest(const std::string& port, Handoff& queue, const std::optional<std::string>& ca,
                   const std::string& run, std::stop_token stop, DepthRequests& depth, bool usdm,
                   milliseconds period, const CaptureConfig* config = nullptr) {
    struct Poll { RestSource source; steady_clock::time_point due; milliseconds period; };
    const auto start = steady_clock::now();
    const auto symbols = config ? config->symbols : std::vector<std::string>{"BTCUSDT"};
    std::vector<Poll> polls;
    auto directory = directory_source(usdm);
    if (config) directory.parameters = usdm ? Json::object() : Json{{"symbols", config->symbols}};
    polls.push_back({directory, config ? start + hours(24) : start, duration_cast<milliseconds>(hours(24))});
    const auto sources = periodic_sources();
    if (usdm) {
        std::size_t index = 0;
        for (const auto& symbol : symbols) for (auto source : sources) {
            source.parameters["symbol"] = symbol;
            polls.push_back({source, start + period * (++index) / (symbols.size()*sources.size()+1), period});
        }
    }
    std::vector<std::uint64_t> completed(symbols.size(), 0);
    std::vector<steady_clock::time_point> retry(symbols.size(), start);
    std::vector<unsigned> snapshot_failures(symbols.size(), 0);
    unsigned consecutive_snapshots = 0;
    constexpr unsigned max_consecutive_snapshots = 4;
    auto cooldown = start;
    auto epochs = [&] {
        std::vector<std::uint64_t> result;
        for (const auto& symbol : symbols) result.push_back(depth.for_symbol(symbol).epoch.load());
        return result;
    };
    AttemptWindow requests(100, seconds(60)), weights(usdm ? 1200 : 2000, seconds(60)),
                  statistics(800, seconds(300));
    const auto multi = make_rest_multi();
    if (config) {
        // The preflight directory request already consumed this market's IP budget.
        requests.charge(start);
        weights.charge(start, directory.weight);
    }
    while (!stop.stop_requested()) {
        const auto observed = epochs();
        auto next = std::min_element(polls.begin(), polls.end(), [](const auto& a, const auto& b) { return a.due < b.due; });
        std::size_t selected = symbols.size();
        for (std::size_t i = 0; i < symbols.size(); ++i)
            if (observed[i] != completed[i] && (selected == symbols.size() || retry[i] < retry[selected])) selected = i;
        const auto now = steady_clock::now();
        bool take_snapshot = selected != symbols.size();
        if (take_snapshot && next != polls.end() && next->due <= now &&
            consecutive_snapshots >= max_consecutive_snapshots && retry[selected] > now) {
            take_snapshot = false;
        } else if (take_snapshot && next != polls.end() && next->due <= now &&
                   consecutive_snapshots >= max_consecutive_snapshots) {
            take_snapshot = false;
        }
        if (take_snapshot)
            ++consecutive_snapshots;
        else
            consecutive_snapshots = 0;
        auto source = take_snapshot ? depth_source(usdm) : next->source;
        const auto epoch = take_snapshot ? observed[selected] : 0;
        if (take_snapshot) source.parameters["symbol"] = symbols[selected];
        auto due = std::max({take_snapshot ? retry[selected] : next->due, cooldown,
                             requests.ready_at(now), weights.ready_at(now, source.weight)});
        if (source.statistics)
            due = std::max(due, statistics.ready_at(now));
        depth.wake.until(stop, due, [&] { return epochs() != observed; });
        if (stop.stop_requested())
            break;
        if (epochs() != observed)
            continue;
        if (!queue.rest_admissible()) {
            depth.wake.until(stop, steady_clock::now() + milliseconds(100));
            continue;
        }
        const auto dispatch = steady_clock::now();
        requests.charge(dispatch);
        weights.charge(dispatch, source.weight);
        if (source.statistics)
            statistics.charge(dispatch);
        status_line(Json{{"event", "REST_DISPATCH"}, {"source", source.stream},
                         {"snapshot_epoch", take_snapshot ? epoch : 0}, {"weight", source.weight}});
        RestResult result{0, false, {}, {}};
        try {
            result = receive_rest(multi.get(), port, queue, ca, true, run, &source, usdm,
                                  take_snapshot ? epoch : 0, nullptr,
                                  config != nullptr);
        } catch (const IngressOverload&) { throw; }
          catch (const std::runtime_error& error) {
            status_line(Json{{"event", "REST_TRANSPORT_FAILURE"}, {"source", source.stream}, {"error", error.what()}});
        }
        if (result.status == 418 || result.status == 429) {
            const auto delay = cooldown_delay(result);
            cooldown = steady_clock::now() + delay;
            status_line(Json{{"event", "REST_COOLDOWN"}, {"status", result.status}, {"retry_after_seconds", delay.count()}});
        }
        if (!result.transfer_error.empty())
            status_line(Json{{"event", "REST_TRANSPORT_FAILURE"}, {"source", source.stream},
                             {"status", result.status}, {"error", result.transfer_error}});
        if (take_snapshot) {
            if (result.valid && !result.dropped) {
                completed[selected] = epoch;
                snapshot_failures[selected] = 0;
                retry[selected] = steady_clock::now() + seconds(1);
            } else {
                const auto shift = std::min<unsigned>(snapshot_failures[selected], 6U);
                const auto delay_sec = std::min<std::int64_t>(60, 1LL << shift);
                ++snapshot_failures[selected];
                retry[selected] = steady_clock::now() + seconds(delay_sec);
            }
        } else {
            // A valid old/empty bucket is retained once. No catch-up or old-bucket retries.
            next->due += next->period;
            if (next->due <= steady_clock::now())
                next->due = steady_clock::now() + next->period;
        }
    }
}

int record(int argc, char** argv) {
    const bool partitioned =
        argc == 9 && std::string_view(argv[2]) == "--public" &&
        std::string_view(argv[8]) == "--partitioned-root";
    const bool public_capture =
        (argc >= 6 && argc <= 9) && std::string_view(argv[2]) == "--public";
    const bool core = public_capture || argc == 11 || argc == 12 || argc == 13;
    const std::string market = core ? (public_capture ? (argc >= 7 ? argv[6] : "spot") : argv[10]) : "spot";
    if (market != "spot" && market != "usdm")
        throw std::runtime_error("market must be spot or usdm");
    const bool usdm = market == "usdm";
    const auto config = (public_capture && (argc == 8 || argc == 9)) ||
                                (!public_capture && argc >= 12)
                            ? std::optional<CaptureConfig>(CaptureConfig::load(
                                  public_capture ? argv[7] : argv[11], usdm))
                            : std::nullopt;
    const auto test_queue_records = !public_capture && argc == 13 ? std::stoull(argv[12]) : 0;
    if (!public_capture && argc != 7 && argc != 9 && argc != 10 && argc != 11 && argc != 12 && argc != 13) {
        throw std::runtime_error(
            "usage: sbmdr-c0 record WS_PORT HTTP_PORT WS_COUNT OUTPUT_DIR REST_INTERVAL_MS "
            "[ROTATE_MS ROTATE_BYTES [TEST_PAUSE_MS [spot|usdm [CONFIG [TEST_QUEUE_RECORDS]]]]] | "
            "record --public OUTPUT_DIR WS_COUNT CA_FILE [spot|usdm [CONFIG [--partitioned-root]]]");
    }
    const std::string ws_port = public_capture ? "" : argv[2], http_port = public_capture ? "" : argv[3];
    const auto ws_count = std::stoull(argv[4]);
    const fs::path root(public_capture ? argv[3] : argv[5]);
    const auto ca = public_capture ? std::optional<std::string>(argv[5]) : std::nullopt;
    const auto rest_period = public_capture ? milliseconds(300000) : milliseconds(std::stoll(argv[6]));
    const auto rotation = public_capture
                              ? milliseconds(900000)
                              : (argc >= 9 ? milliseconds(std::stoll(argv[7]))
                                           : milliseconds(900000));
    const auto rotation_bytes =
        public_capture ? 16ULL * 1024 * 1024
                       : (argc >= 9 ? std::stoull(argv[8])
                                    : 128ULL * 1024 * 1024);
    const auto test_pause = !public_capture && argc >= 10 ? milliseconds(std::stoll(argv[9])) : milliseconds(0);
    if (test_pause.count() < 0 || test_pause > seconds(5))
        throw std::runtime_error("test pause must be between zero and five seconds");
    if (ws_count == 0 || rest_period.count() <= 0 || rotation.count() <= 0 ||
        rotation_bytes < 1024 * 1024) {
        throw std::runtime_error("invalid recorder limits");
    }
    if (public_capture) {
        const auto home = fs::path(std::getenv("HOME") ? std::getenv("HOME") : "");
#ifdef __APPLE__
        const auto interactive = home / "Library/Application Support/BinanceMarketDataRecorder";
#else
        const auto interactive = home / ".local/share/BinanceMarketDataRecorder";
#endif
        const auto destination = fs::weakly_canonical(root);
        const auto internal = fs::weakly_canonical(interactive);
        const auto system = fs::path("/var/lib/binance-market-data-recorder");
        const auto reserved_subtree = [](const fs::path& relative) {
            return !relative.empty() && *relative.begin() == "S-BMDR";
        };
        const auto inside = [&](const fs::path& base) {
            const auto relative = destination.lexically_relative(base);
            return reserved_subtree(relative);
        };
        bool allowed = home.is_absolute() && inside(internal);
#ifndef __APPLE__
        allowed = allowed || inside(system);
#else
        (void)system;
#endif
        if (!allowed)
            throw std::runtime_error("public capture requires a dedicated internal S-BMDR data root");
        fs::create_directories(root);
        if (fs::space(root).available < 15ULL * 1024 * 1024 * 1024)
            throw std::runtime_error("public capture requires at least 15 GiB available at startup");
    }
    if (partitioned) {
        fs::create_directories(root / "state");
        fs::create_directories(root / "partitions");
    } else {
        for (auto directory : {"state", "data/active", "data/sealed", "data/manifests"})
            fs::create_directories(root / directory);
    }
    std::unique_ptr<FILE, decltype(&fclose)> lock(fopen((root / "state/c1.lock").c_str(), "a"), fclose);
    if (!lock || flock(fileno(lock.get()), LOCK_EX | LOCK_NB) != 0)
        throw std::runtime_error("recorder root is already locked");
    if (!partitioned) {
        if (!fs::is_empty(root / "data/active"))
            throw std::runtime_error("active recovery is required before reuse of this recorder root");
        for (const auto* directory : {"data/sealed", "data/manifests"}) {
            for (const auto& entry : fs::directory_iterator(root / directory)) {
                if (entry.path().extension() == ".partial")
                    throw std::runtime_error("seal recovery is required before reuse of this recorder root");
            }
        }
    }
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK)
        throw std::runtime_error("curl global initialization failed");
    struct CurlCleanup {
        ~CurlCleanup() { curl_global_cleanup(); }
    } cleanup;
    std::signal(SIGINT, interrupt);
    std::signal(SIGTERM, interrupt);
    const auto run_id = "c1-" + uuid_text(uuid_bytes());
    const auto start = steady_clock::now();
    const auto cpu_start = std::clock();
    const auto allocation_start = allocations.load();
    const auto allocated_start = allocated_bytes.load();
    const auto queue_record_limit =
        test_queue_records ? test_queue_records : (config ? configured_queue_records : queue_records);
    Handoff queue(queue_record_limit,
                  config && test_queue_records == 0 ? configured_queue_limit : queue_limit);
    DepthRequests depth_requests;
    if (config) {
        depth_requests.initialize(*config);
        auto directory = directory_source(usdm);
        directory.parameters = usdm ? Json::object() : Json{{"symbols", config->symbols}};
        auto multi = make_rest_multi();
        receive_rest(multi.get(), http_port, queue, ca, true, run_id, &directory, usdm, 0, &*config, true);
    }
    std::stop_source stop;
    std::atomic<unsigned> overloads{0};
    std::size_t records = 0;
    auto writer = std::async(std::launch::async, [&] {
        try {
            RecorderStorage storage(root, run_id, rotation, rotation_bytes,
                                    config ? milliseconds(5000) : milliseconds(900),
                                    core ? &depth_requests : nullptr,
                                    config.has_value(), partitioned);
            std::vector<Message> batch;
            batch.reserve(32);
            auto next_status = start + seconds(5);
            auto next_sources = start + seconds(60);
            auto previous_status = start;
            auto previous_cpu = cpu_start;
            double max_status_cpu = 0;
            bool disk_stop = false;
            std::int64_t pause_start = 0, pause_finish = 0, pause_drained = 0;
            // Test-only stall starts after a short warmup so fixtures can establish
            // their initial REST bridge before the writer is paused.
            constexpr std::size_t test_pause_warmup_records = 32;
            while (queue.take(batch)) {
                // Drain ingress between seals; a market-wide rotation must not monopolize the writer.
                storage.tick(queue.snapshot().first == 0);
                for (auto& message : batch) {
                    storage.append(message);
                    ++records;
                }
                storage.tick(false);
                if (!public_capture && test_pause.count() && !pause_start &&
                    records >= test_pause_warmup_records) {
                    pause_start = ns<steady_clock>();
                    std::this_thread::sleep_for(test_pause);
                    pause_finish = ns<steady_clock>();
                }
                if (pause_finish && !pause_drained && queue.snapshot().first == 0)
                    pause_drained = ns<steady_clock>();
                batch.clear();
                const auto now = steady_clock::now();
                if (now >= next_status) {
                    if (public_capture && !disk_stop &&
                        fs::space(root).available <= 13ULL * 1024 * 1024 * 1024) {
                        disk_stop = true;
                        stop.request_stop();
                    }
                    const auto [queued_records, queued_bytes] = queue.snapshot();
                    const auto seal = storage.seal_status();
                    const auto part = storage.partition_status();
                    const auto cpu = std::clock();
                    const double percent = 100.0 * (cpu - previous_cpu) / CLOCKS_PER_SEC /
                                           duration<double>(now - previous_status).count();
                    max_status_cpu = std::max(max_status_cpu, percent);
                    status_line(
                        Json{{"records", records},
                             {"queued_records", queued_records},
                             {"queued_payload_bytes", queued_bytes},
                             {"sealed", storage.sealed_count.load()},
                             {"rss_bytes", peak_rss()},
                             {"cpu_percent", percent},
                             {"max_durability_ns", storage.max_durability_ns.load()},
                             {"writer_sync_ms", storage.take_sync_ms()},
                             {"writer_seal_ms", storage.take_seal_ms()},
                             {"seal_queue_depth", seal["queue_depth"]},
                             {"seal_queue_peak", seal["queue_peak"]},
                             {"seal_enqueue_wait_ns_total", seal["enqueue_wait_ns_total"]},
                             {"seal_enqueue_wait_max_ns", seal["enqueue_wait_max_ns"]},
                             {"seal_pending_raw_bytes", seal["pending_raw_bytes"]},
                             {"catalog_wait_ns_total", seal["catalog_wait_ns_total"]},
                             {"catalog_wait_max_ns", seal["catalog_wait_max_ns"]},
                             {"partition_rotations", part["rotations"]},
                             {"partition_rotation_pause_ns_total", part["rotation_pause_ns_total"]},
                             {"partition_rotation_pause_max_ns", part["rotation_pause_max_ns"]},
                             {"dropped_total", queue.dropped_total()},
                             {"elapsed_seconds", duration<double>(now - start).count()},
                             {"cpu_seconds", static_cast<double>(cpu - cpu_start) / CLOCKS_PER_SEC}});
                    if (config && now >= next_sources) {
                        status_line(Json{{"event", "SOURCE_STATUS"}, {"sources", storage.source_status()}});
                        next_sources = now + seconds(60);
                    }
                    previous_status = now;
                    previous_cpu = cpu;
                    next_status = now + seconds(5);
                }
            }
            const auto affected = overloads.load();
            if (affected & 1U)
                storage.mark_overload(false, public_capture, usdm ? "um_perpetual" : "spot", config.has_value());
            if (affected & 2U)
                storage.mark_overload(true, public_capture, usdm ? "um_perpetual" : "spot", config.has_value());
            for (const auto& drop : queue.take_all_drops())
                storage.record_tail_drop(drop);
            const auto seal = storage.seal_status();
            const auto part = storage.partition_status();
            storage.finish();
            const auto final_part = storage.partition_status();
            Json result{{"records", records},
                        {"test_pause_start_monotonic_ns", pause_start},
                        {"test_pause_finish_monotonic_ns", pause_finish},
                        {"test_pause_backlog_drain_ns",
                         pause_drained ? Json(pause_drained - pause_finish) : Json(nullptr)},
                        {"sealed", storage.sealed_count.load()},
                        {"rotations", storage.rotations},
                        {"partition_rotations", final_part["rotations"]},
                        {"partition_rotation_pause_ns_total", final_part["rotation_pause_ns_total"]},
                        {"partition_rotation_pause_max_ns", final_part["rotation_pause_max_ns"]},
                        {"max_durability_ns", storage.max_durability_ns.load()},
                        {"max_receive_to_append_ns", storage.max_append_ns},
                        {"receive_to_append_p99_ms", storage.append_p99_ms()},
                        {"max_status_cpu_percent", max_status_cpu},
                        {"seal_queue_depth", seal["queue_depth"]},
                        {"seal_queue_peak", seal["queue_peak"]},
                        {"seal_enqueue_wait_ns_total", seal["enqueue_wait_ns_total"]},
                        {"seal_enqueue_wait_max_ns", seal["enqueue_wait_max_ns"]},
                        {"seal_pending_raw_bytes", seal["pending_raw_bytes"]},
                        {"catalog_wait_ns_total", seal["catalog_wait_ns_total"]},
                        {"catalog_wait_max_ns", seal["catalog_wait_max_ns"]},
                        {"dropped_total", queue.dropped_total()},
                        {"ws_dropped_total", queue.dropped_ws.load()},
                        {"rest_dropped_total", queue.dropped_rest.load()},
                        {"stop_reason", disk_stop ? "DISK_EMERGENCY_STOP" : "INPUT_COMPLETE"}};
#ifdef SBMDR_DIAGNOSTICS
            result["diagnostics_last_chunk_per_source"] = storage.diagnostics;
#endif
            return result;
        } catch (...) {
            stop.request_stop();
            queue.close();
            throw;
        }
    });
    const auto token = stop.get_token();
    auto launch_ws = [&](std::string target) { return std::async(std::launch::async, [&, target] {
        try {
            std::size_t accepted = 0;
            unsigned generation = 0, consecutive = 0;
            const std::string group =
                !config ? std::string{} : !usdm ? "spot-public"
                : target.starts_with("/market") ? "usdm-market"
                                                 : "usdm-public";
            RecorderWake wake;
            AttemptWindow budget(config && usdm ? 90 : 180, seconds(300));
            while (accepted < ws_count && !token.stop_requested()) {
                wake.until(token, budget.ready_at(steady_clock::now()));
                if (token.stop_requested())
                    break;
                budget.charge(steady_clock::now());
                const auto before = accepted;
                try {
                    receive_ws(ws_port, ws_count - accepted, queue, token, ca, &accepted, generation, usdm, config ? &*config : nullptr, target);
                    break;
                } catch (const WsRenewal&) {
                    if (token.stop_requested())
                        break;
                    consecutive = 0;
                    ++generation;
                    status_line(Json{{"event", "WS_RECONNECT"},
                                     {"reason", "23h_renewal"},
                                     {"group", group},
                                     {"generation", generation},
                                     {"accepted", accepted},
                                     {"elapsed_seconds",
                                      duration<double>(steady_clock::now() - start)
                                          .count()}});
                    continue;
                } catch (const boost::system::system_error& error) {
                    if (token.stop_requested())
                        break;
                    if (error.code().category() == asio::error::get_ssl_category() &&
                        ERR_GET_REASON(error.code().value()) == SSL_R_CERTIFICATE_VERIFY_FAILED)
                        throw;
                    consecutive = before == accepted ? std::min(consecutive + 1, 5U) : 1;
                    ++generation;
                    const auto delay =
                        milliseconds(250 * (1U << (consecutive - 1)) +
                                     (std::hash<std::string>{}(run_id) + generation * 37) % 150);
                    status_line(Json{{"event", "WS_RECONNECT"},
                                     {"reason", "transport_failure"},
                                     {"group", group},
                                     {"generation", generation},
                                     {"accepted", accepted},
                                     {"elapsed_seconds",
                                      duration<double>(steady_clock::now() - start)
                                          .count()},
                                     {"error", error.code().message()}});
                    wake.until(token, steady_clock::now() + delay);
                }
            }
        } catch (const IngressOverload&) {
            overloads.fetch_or(1U);
            stop.request_stop();
            throw;
        } catch (...) {
            stop.request_stop();
            throw;
        }
    });
    };
    auto ws = launch_ws(config ? config->target(usdm, false) : "");
    std::optional<std::future<void>> ws_market;
    if (config && usdm) ws_market.emplace(launch_ws(config->target(true, true)));
    auto rest = std::async(std::launch::async, [&] {
        try {
            if (core) {
                run_core_rest(http_port, queue, ca, run_id, token, depth_requests, usdm, rest_period, config ? &*config : nullptr);
                return;
            }
            RecorderWake wake;
            auto due = steady_clock::now();
            unsigned failures = 0;
            AttemptWindow budget(100, seconds(60));
            const auto multi = make_rest_multi();
            while (!token.stop_requested()) {
                wake.until(token, std::max(due, budget.ready_at(steady_clock::now())));
                if (token.stop_requested())
                    break;
                if (!queue.rest_admissible()) {
                    due = steady_clock::now() + milliseconds(100);
                    continue;
                }
                const auto dispatch = steady_clock::now();
                budget.charge(dispatch);
                try {
                    const auto result = receive_rest(multi.get(), http_port, queue, ca, true, run_id);
                    if (result.status == 418 || result.status == 429) {
                        std::uint64_t requested = 0;
                        const auto* end = result.retry_after.data() + result.retry_after.size();
                        const auto parsed = std::from_chars(result.retry_after.data(), end, requested);
                        if (parsed.ec == std::errc::result_out_of_range || requested > 86400)
                            throw std::overflow_error(
                                "REST Retry-After exceeds one day; operator restart required");
                        if (parsed.ec != std::errc{} || parsed.ptr != end) {
                            const auto date = curl_getdate(result.retry_after.c_str(), nullptr);
                            const auto now = std::time(nullptr);
                            if (date > now && date - now > 86400)
                                throw std::overflow_error(
                                    "REST Retry-After exceeds one day; operator restart required");
                            requested = date > now ? static_cast<std::uint64_t>(date - now)
                                                   : (result.status == 418 ? 3600 : 300);
                        }
                        const auto delay = seconds(std::max<std::uint64_t>(1, requested));
                        due = steady_clock::now() +
                              std::max(rest_period, duration_cast<milliseconds>(delay));
                        status_line(Json{{"event", "REST_COOLDOWN"},
                                         {"status", result.status},
                                         {"retry_after_seconds", delay.count()}});
                        if (!result.transfer_error.empty())
                            status_line(Json{{"event", "REST_TRANSPORT_FAILURE"},
                                             {"status", result.status},
                                             {"error", result.transfer_error}});
                        failures = 0;
                    } else {
                        failures = result.valid ? 0 : failures + 1;
                        due = failures && failures <= 3
                                  ? steady_clock::now() + seconds(1U << (failures - 1))
                                  : std::max(steady_clock::now(), dispatch + rest_period);
                        if (failures > 3)
                            failures = 0;
                    }
                } catch (const IngressOverload&) {
                    overloads.fetch_or(2U);
                    throw;
                } catch (const std::overflow_error&) {
                    throw;
                } catch (const std::runtime_error& error) {
                    ++failures;
                    due = steady_clock::now() +
                          (failures <= 3 ? duration_cast<milliseconds>(seconds(1U << (failures - 1)))
                                         : rest_period);
                    if (failures > 3)
                        failures = 0;
                    status_line(Json{{"event", "REST_TRANSPORT_FAILURE"}, {"error", error.what()}});
                }
            }
        } catch (...) {
            stop.request_stop();
            throw;
        }
    });
    while (!interrupted.load(std::memory_order_relaxed) && !token.stop_requested() &&
           ws.wait_for(milliseconds(50)) != std::future_status::ready &&
           (!ws_market || ws_market->wait_for(milliseconds(0)) != std::future_status::ready)) {
    }
    stop.request_stop();
    std::exception_ptr failure;
    for (auto* network : {&ws, &rest}) {
        try {
            network->get();
        } catch (...) {
            if (!failure)
                failure = std::current_exception();
        }
    }
    if (ws_market) {
        try { ws_market->get(); } catch (...) { if (!failure) failure = std::current_exception(); }
    }
    queue.close();
    auto report = writer.get();
    if (failure)
        std::rethrow_exception(failure);
    report["peak_queue_payload_bytes"] = queue.peak_bytes;
    report["peak_queue_records"] = queue.peak_records;
    report["wall_seconds"] = duration<double>(steady_clock::now() - start).count();
    report["cpu_seconds"] = static_cast<double>(std::clock() - cpu_start) / CLOCKS_PER_SEC;
    report["peak_rss_bytes"] = peak_rss();
    report["allocation_counter_enabled"] = allocation_counter_enabled;
    report["new_calls"] =
        allocation_counter_enabled ? Json(allocations.load() - allocation_start) : Json(nullptr);
    report["new_requested_bytes"] =
        allocation_counter_enabled ? Json(allocated_bytes.load() - allocated_start) : Json(nullptr);
    report["interrupted"] = interrupted.load(std::memory_order_relaxed);
    if (report["interrupted"] == true && report["stop_reason"] == "INPUT_COMPLETE")
        report["stop_reason"] = "SIGNAL";
    std::cout << report.dump() << '\n';
    return 0;
}
