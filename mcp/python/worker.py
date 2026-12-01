#!/usr/bin/env python3
"""Offline streaming Recorder reader worker reusing BinanceMarketDataRecorder libraries.

Reads synced local catalog.sqlite + external storage_id-mapped .bmdr.zst chunks via
load_source_chunks / iter_source_records without scanning unindexed servers or
materializing large datasets in RAM.
"""

from __future__ import annotations

import base64
import contextlib
import csv
import ctypes as ct
import datetime as dt
import heapq
import json
import os
import sys
import tempfile
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterator

# Ensure Recorder baseline & prototype packages are importable cleanly.
_PARENTS = Path(__file__).resolve().parents
_DEFAULT_RECORDER_REPO = (
    _PARENTS[2]
    if len(_PARENTS) > 2 and (_PARENTS[2] / "vendor" / "python-baseline").is_dir()
    else _PARENTS[2] / "BinanceMarketDataRecorder"
)
_RECORDER_REPO = Path(os.environ.get("SBMDR_REPO_DIR", str(_DEFAULT_RECORDER_REPO)))
_BASELINE_SRC = _RECORDER_REPO / "vendor" / "python-baseline" / "src"
for _p in (str(_BASELINE_SRC), str(_RECORDER_REPO)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from binance_market_data_recorder.domain.event import EventEnvelope  # noqa: E402
from binance_market_data_recorder.normalize.raw import (  # noqa: E402
    SourceChunk,
    SourceRecord,
    iter_source_records,
    load_source_chunks,
)
from binance_market_data_recorder.orderbook.model import (  # noqa: E402
    BookSnapshot,
    DepthUpdate,
    canonical_decimal,
)
from binance_market_data_recorder.orderbook.reconstructor import (  # noqa: E402
    LocalBookReconstructor,
    ReconstructionState,
    SynchronizeResult,
)
from binance_market_data_recorder.spool import format as _raw_format  # noqa: E402
from binance_market_data_recorder.storage.catalog import Catalog  # noqa: E402
from binance_market_data_recorder.storage.layout import StorageLayout  # noqa: E402

_BMCP_OK = 0
_BMCP_IGNORED = 1
_BMCP_GAP = 2
_BMCP_ERR_ARG = -1
_BMCP_ERR_WIRE = -2
_BMCP_ERR_DECIMAL = -3
_BMCP_ERR_STATE = -4
_BMCP_ERR_INTERNAL = -5

_NATIVE_LIB_CACHE: tuple[str, Any] | None = None


def _native_lib_candidates() -> list[Path]:
    names = ["bmcp_l2.dll", "libbmcp_l2.dll"] if os.name == "nt" else (["libbmcp_l2.dylib"] if sys.platform == "darwin" else ["libbmcp_l2.so"])
    here = Path(__file__).resolve().parent
    roots = [
        here,
        _RECORDER_REPO / "mcp" / "bin",
        _RECORDER_REPO / "mcp" / "native" / "build" / "Release",
        _RECORDER_REPO / "mcp" / "native" / "build" / "RelWithDebInfo",
        _RECORDER_REPO / "mcp" / "native" / "build",
    ]
    out: list[Path] = []
    for root in roots:
        for name in names:
            out.append(root / name)
    return out


class _NativeL2Lib:
    """Thin ctypes binding around bmcp_l2 (Projection Core + simdjson + fast canonical CBOR)."""

    def __init__(self, path: Path) -> None:
        self.path = path
        if os.name == "nt" and hasattr(os, "add_dll_directory"):
            os.add_dll_directory(str(path.parent))
        lib = ct.CDLL(str(path))
        ptr = ct.c_void_p
        c_char_p = ct.c_char_p
        u64 = ct.c_uint64
        i64 = ct.c_int64
        uint = ct.c_uint
        size_t = ct.c_size_t
        c_int = ct.c_int

        lib.bmcp_simdjson_impl.argtypes = []
        lib.bmcp_simdjson_impl.restype = c_char_p
        lib.bmcp_last_error.argtypes = []
        lib.bmcp_last_error.restype = c_char_p
        lib.bmcp_canonical_cbor_fast.argtypes = [ct.c_char_p, size_t]
        lib.bmcp_canonical_cbor_fast.restype = c_int
        lib.bmcp_book_create.argtypes = [c_int, uint, uint]
        lib.bmcp_book_create.restype = ptr
        lib.bmcp_book_free.argtypes = [ptr]
        lib.bmcp_book_free.restype = None
        lib.bmcp_book_reset.argtypes = [ptr]
        lib.bmcp_book_reset.restype = None
        lib.bmcp_book_status.argtypes = [ptr]
        lib.bmcp_book_status.restype = c_int
        lib.bmcp_book_last_update_id.argtypes = [ptr, ct.POINTER(u64)]
        lib.bmcp_book_last_update_id.restype = c_int
        lib.bmcp_book_install_baseline_json.argtypes = [ptr, c_char_p, size_t]
        lib.bmcp_book_install_baseline_json.restype = c_int
        lib.bmcp_book_apply_json.argtypes = [ptr, c_char_p, size_t, ct.POINTER(u64), ct.POINTER(u64)]
        lib.bmcp_book_apply_json.restype = c_int
        lib.bmcp_book_top_levels.argtypes = [ptr, uint, ct.POINTER(u64), ct.POINTER(i64), ct.POINTER(uint)]
        lib.bmcp_book_top_levels.restype = c_int

        self.lib = lib
        self.simdjson_impl = lib.bmcp_simdjson_impl().decode("utf-8", errors="replace")

    def last_error(self) -> str:
        raw = self.lib.bmcp_last_error()
        return raw.decode("utf-8", errors="replace") if raw else "native L2 error"


def _get_native_l2_lib(req: dict[str, Any] | None = None) -> _NativeL2Lib | None:
    global _NATIVE_LIB_CACHE
    req_engine = str((req or {}).get("orderbook_engine") or "").strip().lower()
    env_override = os.environ.get("SBMDR_L2_NATIVE_LIB", "").strip()
    if req_engine == "python" or env_override.lower() in {"off", "0", "false", "no", "python"}:
        return None
    if env_override:
        p = Path(env_override).expanduser().resolve()
        if not p.is_file():
            raise FileNotFoundError(f"SBMDR_L2_NATIVE_LIB path not found: {p}")
        key = str(p)
        if _NATIVE_LIB_CACHE is None or _NATIVE_LIB_CACHE[0] != key:
            _NATIVE_LIB_CACHE = (key, _NativeL2Lib(p))
        return _NATIVE_LIB_CACHE[1]
    for cand in _native_lib_candidates():
        if cand.is_file():
            key = str(cand.resolve())
            if _NATIVE_LIB_CACHE is None or _NATIVE_LIB_CACHE[0] != key:
                _NATIVE_LIB_CACHE = (key, _NativeL2Lib(cand.resolve()))
            return _NATIVE_LIB_CACHE[1]
    if req_engine in {"cpp", "native"}:
        raise RuntimeError("native L2 library requested explicitly but bmcp_l2 shared library was not built")
    return None


@contextlib.contextmanager
def _fast_canonical_cbor_context(native_lib: _NativeL2Lib | None) -> Iterator[None]:
    if native_lib is None:
        yield
        return
    orig_decode = _raw_format._decode_one_cbor
    fast_fn = native_lib.lib.bmcp_canonical_cbor_fast

    def _fast_decode_one_cbor(body: bytes, *, canonical: bool = True) -> object:
        if canonical and fast_fn(body, len(body)):
            return orig_decode(body, canonical=False)
        return orig_decode(body, canonical=canonical)

    _raw_format._decode_one_cbor = _fast_decode_one_cbor
    try:
        yield
    finally:
        _raw_format._decode_one_cbor = orig_decode


def _scale_from_quantum(quantum: str) -> int | None:
    q = str(quantum).strip()
    if not q or q[0] in "+-":
        return None
    if "." not in q:
        return 0
    whole, frac = q.split(".", 1)
    if not whole.isdigit() or not frac.isdigit():
        return None
    stripped = frac.rstrip("0")
    return len(stripped)

INTERVAL_MS_MAP: dict[str, int] = {
    "1s": 1_000,
    "1m": 60_000,
    "3m": 180_000,
    "5m": 300_000,
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
    "2h": 7_200_000,
    "4h": 14_400_000,
    "6h": 21_600_000,
    "8h": 28_800_000,
    "12h": 43_200_000,
    "1d": 86_400_000,
}


def _d(val: Any) -> str:
    """Format Decimal-safe string without trailing noise or scientific notation."""
    if isinstance(val, Decimal):
        return canonical_decimal(val)
    return canonical_decimal(Decimal(str(val)))


def _unwrap_ws_json(envelope: EventEnvelope) -> dict[str, Any]:
    raw = json.loads(envelope.raw_payload.decode("utf-8"))
    if isinstance(raw, dict) and isinstance(raw.get("data"), dict) and "stream" in raw:
        return raw["data"]
    if isinstance(raw, dict):
        return raw
    raise ValueError(f"WS payload is not a JSON object for {envelope.stream}")


def _decode_rest_observation(envelope: EventEnvelope) -> tuple[str, dict[str, Any], Any, bool, str | None]:
    """Decode binance-public-rest-provenance.v1 cleanly across Spot & USD-M."""
    doc = json.loads(envelope.raw_payload.decode("utf-8"))
    if not isinstance(doc, dict) or doc.get("schema_version") != "binance-public-rest-provenance.v1":
        raise ValueError("expected binance-public-rest-provenance.v1 payload")
    request = doc.get("request") if isinstance(doc.get("request"), dict) else {}
    response = doc.get("response") if isinstance(doc.get("response"), dict) else {}
    source_stream = str(
        doc.get("source_stream")
        or envelope.source_sequence.get("sourceStream")
        or envelope.stream
    )
    status = response.get("status")
    valid = response.get("valid")
    if (
        "malformed" in envelope.capture_flags
        or valid is False
        or not isinstance(status, int)
        or status < 200
        or status >= 300
    ):
        err = str(response.get("error_type") or f"HTTP_{status}")
        return source_stream, request, None, False, err

    rep = doc.get("representation")
    if rep == "http-body-base64.v1":
        b64 = response.get("raw_body_base64")
        if not isinstance(b64, str):
            return source_stream, request, None, False, "MISSING_RAW_BODY_BASE64"
        model = json.loads(base64.b64decode(b64, validate=True).decode("utf-8"))
    elif rep == "sdk-parsed-json.v1":
        model = response.get("model")
    else:
        return source_stream, request, None, False, f"UNSUPPORTED_REP:{rep}"
    return source_stream, request, model, True, None


def _materialize_raw_manifest(archive_manifest_path: Path, out_dir: Path, chunk_id: str) -> Path:
    """Extract raw-manifest.v1 bytes from .archive-manifest.json into an ephemeral manifests dir."""
    doc = json.loads(archive_manifest_path.read_text(encoding="utf-8"))
    dest = out_dir / f"{chunk_id}.manifest.json"
    b64 = doc.get("raw_manifest_bytes_base64")
    if isinstance(b64, str) and b64:
        dest.write_bytes(base64.b64decode(b64, validate=True))
    elif isinstance(doc.get("raw_manifest"), dict):
        dest.write_text(json.dumps(doc["raw_manifest"], sort_keys=True), encoding="utf-8")
    elif doc.get("manifest_schema_version") == "raw-manifest.v1":
        dest.write_bytes(archive_manifest_path.read_bytes())
    else:
        raise ValueError(f"cannot extract raw-manifest.v1 from {archive_manifest_path}")
    return dest


def _chunk_sort_key(chunk: SourceChunk) -> tuple[int, int, int, str]:
    """Order SourceChunks chronologically using manifest receive time bounds rather than sha256."""
    m = chunk.manifest if isinstance(chunk.manifest, dict) else {}
    r = m.get("receive_time_utc_range_ns")
    created_ns = int(m.get("created_at_utc_ns") or 0)
    if isinstance(r, dict) and r.get("max"):
        return (int(r.get("min") or created_ns), int(r.get("max") or created_ns), created_ns, chunk.chunk_id)
    return (created_ns, created_ns, created_ns, chunk.chunk_id)


def _chunk_time_bounds_ns(chunk: SourceChunk) -> tuple[int, int]:
    m = chunk.manifest if isinstance(chunk.manifest, dict) else {}
    r = m.get("receive_time_utc_range_ns")
    created_ns = int(m.get("created_at_utc_ns") or 0)
    if isinstance(r, dict) and r.get("max"):
        return (int(r.get("min") or created_ns), int(r.get("max") or created_ns))
    return (created_ns, created_ns)


def _close_iter(it: Any) -> None:
    close_fn = getattr(it, "close", None)
    if callable(close_fn):
        try:
            close_fn()
        except Exception:
            pass


def _iter_chronological_chunk_records(loaded_chunks: list[SourceChunk]) -> Iterator[tuple[SourceChunk, SourceRecord]]:
    """Yield (SourceChunk, SourceRecord) ordered chronologically, lazily opening overlapping chunks only on demand."""
    ordered_chunks = sorted(loaded_chunks, key=_chunk_sort_key)
    n = len(ordered_chunks)
    next_idx = 0
    # Heap items: (receive_time_utc_ns, chunk_idx, rec_seq, chunk, rec, it)
    heap: list[tuple[int, int, int, SourceChunk, SourceRecord, Iterator[SourceRecord]]] = []

    def _activate_chunk(cidx: int) -> None:
        chunk = ordered_chunks[cidx]
        it = iter_source_records(chunk)
        try:
            first_rec = next(it)
        except StopIteration:
            _close_iter(it)
            return
        heapq.heappush(heap, (first_rec.envelope.receive_time_utc_ns, cidx, 0, chunk, first_rec, it))

    try:
        while next_idx < n or heap:
            while not heap and next_idx < n:
                _activate_chunk(next_idx)
                next_idx += 1
            if not heap:
                break
            # Activate only chunks whose min time bound <= earliest buffered heap timestamp.
            # Adjacent non-simultaneous overlapping chunks stay closed until the heap reaches them.
            while next_idx < n and _chunk_time_bounds_ns(ordered_chunks[next_idx])[0] <= heap[0][0]:
                _activate_chunk(next_idx)
                next_idx += 1

            ts_ns, cidx, seq, chunk, rec, it = heapq.heappop(heap)
            yield chunk, rec
            try:
                nxt = next(it)
                heapq.heappush(heap, (nxt.envelope.receive_time_utc_ns, cidx, seq + 1, chunk, nxt, it))
            except StopIteration:
                _close_iter(it)
    finally:
        for item in heap:
            _close_iter(item[5])
        heap.clear()


def _iter_partition_records(req: dict[str, Any]) -> Iterator[tuple[str, SourceChunk, SourceRecord]]:
    """Build ephemeral read-only StorageLayout per partition and yield verified SourceRecords in chronological order."""
    ext_roots = {
        str(k): Path(str(v))
        for k, v in (req.get("external_roots") or {}).items()
    }
    partitions = {
        str(p["partition_id"]): Path(str(p["catalog_path"]))
        for p in (req.get("partitions") or [])
    }
    chunks_by_part: dict[str, list[dict[str, Any]]] = {}
    for ch in req.get("chunks") or []:
        pid = str(ch["partition_id"])
        chunks_by_part.setdefault(pid, []).append(ch)

    def _part_sort_key(pid: str) -> tuple[int, str]:
        pchunks = chunks_by_part.get(pid) or []
        return (len(pchunks), pid)

    # Read each .archive-manifest.json once and reuse the parsed/extracted payload when materializing.
    manifest_cache: dict[str, tuple[bytes, int]] = {}
    part_order_keys: dict[str, tuple[int, str]] = {}
    for pid, pchunks in chunks_by_part.items():
        min_ts: int | None = None
        for ch in pchunks:
            mp_str = str(ch["manifest_path"])
            try:
                if mp_str not in manifest_cache:
                    raw_bytes = Path(mp_str).read_bytes()
                    doc = json.loads(raw_bytes.decode("utf-8"))
                    rm = doc.get("raw_manifest") if isinstance(doc.get("raw_manifest"), dict) else doc
                    r = rm.get("receive_time_utc_range_ns") if isinstance(rm, dict) else None
                    t = int(r["min"]) if isinstance(r, dict) and "min" in r else int(rm.get("created_at_utc_ns") or 0)
                    b64 = doc.get("raw_manifest_bytes_base64")
                    if isinstance(b64, str) and b64:
                        mat_bytes = base64.b64decode(b64, validate=True)
                    elif isinstance(doc.get("raw_manifest"), dict):
                        mat_bytes = json.dumps(doc["raw_manifest"], sort_keys=True).encode("utf-8")
                    elif doc.get("manifest_schema_version") == "raw-manifest.v1":
                        mat_bytes = raw_bytes
                    else:
                        raise ValueError(f"cannot extract raw-manifest.v1 from {mp_str}")
                    manifest_cache[mp_str] = (mat_bytes, t)
                t = manifest_cache[mp_str][1]
                if min_ts is None or (t > 0 and t < min_ts):
                    min_ts = t
            except Exception:
                continue
        part_order_keys[pid] = (min_ts if min_ts is not None else 0, pid)

    for pid in sorted(partitions, key=lambda p: part_order_keys.get(p, (0, p))):
        part_chunks = chunks_by_part.get(pid)
        if not part_chunks:
            continue
        catalog_path = partitions[pid]
        with tempfile.TemporaryDirectory(prefix="bmcp-layout-") as tmpdir:
            root = Path(tmpdir)
            (root / "data" / "manifests").mkdir(parents=True, exist_ok=True)
            (root / "data" / "active").mkdir(parents=True, exist_ok=True)
            (root / "data" / "sealed").mkdir(parents=True, exist_ok=True)
            (root / "data" / "checkpoints").mkdir(parents=True, exist_ok=True)
            (root / "data" / "quarantine").mkdir(parents=True, exist_ok=True)
            (root / "data" / "reports").mkdir(parents=True, exist_ok=True)
            (root / "state").mkdir(parents=True, exist_ok=True)
            layout = StorageLayout.from_root(root)
            manifest_paths: list[Path] = []
            for ch in part_chunks:
                mp_str = str(ch["manifest_path"])
                cid = str(ch["chunk_id"])
                cached_entry = manifest_cache.get(mp_str)
                if cached_entry is not None:
                    dest = layout.manifests / f"{cid}.manifest.json"
                    dest.write_bytes(cached_entry[0])
                    manifest_paths.append(dest)
                else:
                    manifest_paths.append(_materialize_raw_manifest(Path(mp_str), layout.manifests, cid))

            catalog = Catalog(catalog_path, read_only=True)
            try:
                loaded_chunks = load_source_chunks(
                    layout=layout,
                    catalog=catalog,
                    external_roots=ext_roots,
                    manifest_paths=manifest_paths,
                )
            finally:
                catalog.close()

            for chunk, rec in _iter_chronological_chunk_records(loaded_chunks):
                yield pid, chunk, rec


_KLINES_FIELDS = [
    "symbol",
    "open_time_utc_ns",
    "close_time_utc_ns",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_volume",
    "taker_buy_volume",
    "trade_count",
    "qty_unit",
    "source",
    "source_chunk_count",
]
_KLINES_PARQUET_TYPES = {"trade_count": "int64", "source_chunk_count": "int64"}

_TRADES_LIQ_FIELDS = [
    "record_type",
    "symbol",
    "event_time_utc_ns",
    "trade_time_utc_ns",
    "order_trade_time_utc_ns",
    "receive_time_utc_ns",
    "agg_trade_id",
    "first_trade_id",
    "last_trade_id",
    "price",
    "average_price",
    "quantity",
    "normal_quantity",
    "original_quantity",
    "filled_quantity",
    "last_filled_quantity",
    "buyer_is_maker",
    "side",
    "order_type",
    "time_in_force",
    "order_status",
    "qty_unit",
    "source",
    "source_chunk_id",
]
_TRADES_LIQ_PARQUET_TYPES = {"buyer_is_maker": "bool"}

_METRICS_FIELDS = [
    "metric_type",
    "symbol",
    "event_time_utc_ns",
    "receive_time_utc_ns",
    "mark_price",
    "index_price",
    "estimated_settle_price",
    "mark_price_moving_average",
    "funding_rate",
    "next_funding_time_utc_ns",
    "open_interest",
    "values",
    "source",
    "source_chunk_id",
]


def _orderbook_fields(top_k: int) -> tuple[list[str], dict[str, str]]:
    return (
        [
            "symbol",
            "market",
            "receive_time_utc_ns",
            "update_id",
            "mid_price",
            "spread",
            f"top_{top_k}_depth_imbalance",
            "top_k",
            "bids",
            "asks",
            "state",
            "source",
            "source_chunk_id",
        ],
        {"top_k": "int64"},
    )


class _RowStreamWriter:
    """Streaming incremental writer (.part -> atomic replace) for JSONL, CSV, and batched Parquet."""

    def __init__(
        self,
        output_file: str | None,
        output_format: str,
        batch_size: int = 4096,
        fieldnames: list[str] | None = None,
        parquet_field_types: dict[str, str] | None = None,
    ) -> None:
        self.output_file = output_file
        self.fmt = (output_format or "jsonl").lower()
        self.batch_size = max(64, batch_size)
        self.fieldnames = list(fieldnames) if fieldnames else None
        self.parquet_field_types = dict(parquet_field_types or {})
        self.out_path: Path | None = Path(output_file) if output_file else None
        self.part_path: Path | None = (
            self.out_path.with_name(f".{self.out_path.name}.{os.getpid()}.part")
            if self.out_path is not None
            else None
        )
        self._fh: Any = None
        self._csv_writer: csv.DictWriter[str] | None = None
        self._pq_writer: Any = None
        self._pq_schema: Any = None
        self._pq_batch: list[dict[str, Any]] = []
        self._pa: Any = None
        self._pq: Any = None

    def _build_parquet_schema(self) -> Any:
        if not self.fieldnames:
            return None
        fields = []
        for col in self.fieldnames:
            tname = self.parquet_field_types.get(col, "string")
            if tname == "bool":
                pa_type = self._pa.bool_()
            elif tname == "int64":
                pa_type = self._pa.int64()
            else:
                pa_type = self._pa.string()
            fields.append(self._pa.field(col, pa_type, nullable=True))
        return self._pa.schema(fields)

    def __enter__(self) -> _RowStreamWriter:
        if self.out_path is not None and self.part_path is not None:
            self.out_path.parent.mkdir(parents=True, exist_ok=True)
            if self.fmt == "parquet":
                import pyarrow as pa  # type: ignore
                import pyarrow.parquet as pq  # type: ignore

                self._pa = pa
                self._pq = pq
                self._pq_schema = self._build_parquet_schema()
            elif self.fmt == "csv":
                self._fh = self.part_path.open("w", encoding="utf-8", newline="")
                if self.fieldnames:
                    self._csv_writer = csv.DictWriter(self._fh, fieldnames=self.fieldnames, restval="")
                    self._csv_writer.writeheader()
            else:
                self._fh = self.part_path.open("w", encoding="utf-8", newline="\n")
        return self

    def write(self, row: dict[str, Any]) -> None:
        if self.part_path is None:
            return
        if self.fmt == "csv":
            assert self._fh is not None
            flat = {
                k: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
                for k, v in row.items()
            }
            if self._csv_writer is None:
                cols = self.fieldnames if self.fieldnames else list(flat.keys())
                self._csv_writer = csv.DictWriter(self._fh, fieldnames=cols, restval="")
                self._csv_writer.writeheader()
            if self.fieldnames:
                projected = {k: ("" if flat.get(k) is None else flat.get(k)) for k in self.fieldnames}
                self._csv_writer.writerow(projected)
            else:
                self._csv_writer.writerow(flat)
        elif self.fmt == "parquet":
            flat = {
                k: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
                for k, v in row.items()
            }
            if self.fieldnames:
                projected: dict[str, Any] = {}
                for k in self.fieldnames:
                    val = flat.get(k)
                    if val is None:
                        projected[k] = None
                    elif self.parquet_field_types.get(k) == "bool":
                        projected[k] = bool(val)
                    elif self.parquet_field_types.get(k) == "int64":
                        projected[k] = int(val)
                    else:
                        projected[k] = str(val)
                self._pq_batch.append(projected)
            else:
                self._pq_batch.append(flat)
            if len(self._pq_batch) >= self.batch_size:
                self._flush_parquet_batch()
        else:
            assert self._fh is not None
            self._fh.write(json.dumps(row, ensure_ascii=False) + "\n")

    def _flush_parquet_batch(self) -> None:
        if not self._pq_batch or self.part_path is None:
            return
        if self._pq_schema is not None:
            table = self._pa.Table.from_pylist(self._pq_batch, schema=self._pq_schema)
        else:
            table = self._pa.Table.from_pylist(self._pq_batch)
            if self._pq_writer is None:
                self._pq_schema = table.schema
        if self._pq_writer is None:
            self._pq_writer = self._pq.ParquetWriter(self.part_path, table.schema)
        self._pq_writer.write_table(table)
        self._pq_batch.clear()

    def close_and_commit(self) -> str | None:
        if self.out_path is None or self.part_path is None:
            return None
        try:
            if self.fmt == "parquet":
                self._flush_parquet_batch()
                if self._pq_writer is not None:
                    self._pq_writer.close()
                    self._pq_writer = None
                elif self._pq_schema is not None:
                    empty_tbl = self._pa.Table.from_pylist([], schema=self._pq_schema)
                    self._pq.write_table(empty_tbl, self.part_path)
                else:
                    self._pq.write_table(self._pa.table({}), self.part_path)
            elif self._fh is not None:
                self._fh.flush()
                self._fh.close()
                self._fh = None
            os.replace(self.part_path, self.out_path)
            return str(self.out_path)
        except Exception:
            self._cleanup_abort()
            raise

    def _cleanup_abort(self) -> None:
        try:
            if self._pq_writer is not None:
                self._pq_writer.close()
        except Exception:
            pass
        self._pq_writer = None
        try:
            if self._fh is not None:
                self._fh.close()
        except Exception:
            pass
        self._fh = None
        if self.part_path is not None and self.part_path.exists():
            try:
                self.part_path.unlink()
            except Exception:
                pass

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if exc_type is not None:
            self._cleanup_abort()


def _write_rows(output_file: str | None, output_format: str, rows: list[dict[str, Any]]) -> str | None:
    if not output_file:
        return None
    with _RowStreamWriter(output_file, output_format) as w:
        for r in rows:
            w.write(r)
        return w.close_and_commit()


def _in_window(ts_ns: int, start_ns: int, end_ns: int) -> bool:
    if start_ns > 0 and ts_ns < start_ns:
        return False
    if end_ns > 0 and ts_ns >= end_ns:
        return False
    return True


def _run_inspect_overview(req: dict[str, Any]) -> dict[str, Any]:
    symbols_requested = {s.upper() for s in (req.get("symbols") or []) if s}
    observed_symbols: set[str] = set()
    streams_seen: dict[str, int] = {}
    contract_specs: dict[str, dict[str, Any]] = {}
    first_ts: int | None = None
    last_ts: int | None = None

    for _pid, chunk, rec in _iter_partition_records(req):
        env = rec.envelope
        streams_seen[env.stream] = streams_seen.get(env.stream, 0) + 1
        if first_ts is None or env.receive_time_utc_ns < first_ts:
            first_ts = env.receive_time_utc_ns
        if last_ts is None or env.receive_time_utc_ns > last_ts:
            last_ts = env.receive_time_utc_ns

        if env.symbol != "__GLOBAL__":
            observed_symbols.add(env.symbol)

        if env.stream == "rest_observations":
            try:
                src_stream, _req_meta, model, ok, _err = _decode_rest_observation(env)
            except Exception:
                continue
            if ok and src_stream == "exchange_info" and isinstance(model, dict):
                for entry in model.get("symbols") or []:
                    if not isinstance(entry, dict):
                        continue
                    sym = str(entry.get("symbol") or "").upper()
                    if not sym:
                        continue
                    if symbols_requested and sym not in symbols_requested:
                        continue
                    contract_specs[sym] = {
                        "symbol": sym,
                        "status": entry.get("status"),
                        "contract_type": entry.get("contractType"),
                        "base_asset": entry.get("baseAsset"),
                        "quote_asset": entry.get("quoteAsset"),
                        "margin_asset": entry.get("marginAsset"),
                        "price_precision": entry.get("pricePrecision"),
                        "quantity_precision": entry.get("quantityPrecision"),
                        "observed_at_utc_ns": str(env.receive_time_utc_ns),
                    }

    return {
        "operation": "inspect_overview",
        "observed_symbols": sorted(observed_symbols),
        "streams_record_counts": dict(sorted(streams_seen.items())),
        "receive_time_min_utc_ns": str(first_ts or 0),
        "receive_time_max_utc_ns": str(last_ts or 0),
        "contract_specs": contract_specs,
    }


@dataclass
class _KlineAccum:
    symbol: str
    open_ms: int
    close_ms: int
    first_key: tuple[int, int]
    last_key: tuple[int, int]
    open_px: Decimal
    high_px: Decimal
    low_px: Decimal
    close_px: Decimal
    volume: Decimal = Decimal("0")
    quote_volume: Decimal = Decimal("0")
    taker_buy_volume: Decimal = Decimal("0")
    trade_count: int = 0
    chunk_ids: set[str] = field(default_factory=set)

    def to_row(self, qty_unit: str) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "open_time_utc_ns": str(self.open_ms * 1_000_000),
            "close_time_utc_ns": str(self.close_ms * 1_000_000),
            "open": _d(self.open_px),
            "high": _d(self.high_px),
            "low": _d(self.low_px),
            "close": _d(self.close_px),
            "volume": _d(self.volume),
            "quote_volume": _d(self.quote_volume),
            "taker_buy_volume": _d(self.taker_buy_volume),
            "trade_count": self.trade_count,
            "qty_unit": qty_unit,
            "source": "recorder",
            "source_chunk_count": len(self.chunk_ids),
        }


def _run_query_klines(req: dict[str, Any]) -> dict[str, Any]:
    interval = str(req.get("interval") or "1m")
    width_ms = INTERVAL_MS_MAP.get(interval)
    if width_ms is None:
        raise ValueError(f"unsupported kline interval {interval!r}")

    symbols = {s.upper() for s in (req.get("symbols") or []) if s}
    start_ns = int(req.get("start_utc_ns") or 0)
    end_ns = int(req.get("end_utc_ns") or 0)
    limit = int(req.get("limit") or 100)
    market = str(req.get("market") or "")
    qty_unit = "contracts" if market == "coinm" else "base_asset"

    buckets: dict[tuple[str, int], _KlineAccum] = {}
    observed_symbols: set[str] = set()
    scanned_records = 0
    preview_rows: list[dict[str, Any]] = []
    total_rows = 0
    max_seen_receive_ms = 0
    # Bound active buckets by flushing finalized bars whose close time trails receive watermark.
    flush_lag_ms = 60_000

    def _emit_bar(writer: _RowStreamWriter, acc: _KlineAccum) -> None:
        nonlocal total_rows
        row = acc.to_row(qty_unit)
        writer.write(row)
        total_rows += 1
        if len(preview_rows) < limit:
            preview_rows.append(row)

    def _flush_due(writer: _RowStreamWriter, up_to_close_ms: int | None) -> None:
        if not buckets:
            return
        if up_to_close_ms is None:
            due = list(buckets.keys())
        else:
            due = [k for k, acc in buckets.items() if acc.close_ms < up_to_close_ms]
        if not due:
            return
        due.sort(key=lambda k: (buckets[k].open_ms, buckets[k].symbol))
        for k in due:
            acc = buckets.pop(k)
            _emit_bar(writer, acc)

    with _RowStreamWriter(
        req.get("output_file"),
        str(req.get("output_format") or "jsonl"),
        fieldnames=_KLINES_FIELDS,
        parquet_field_types=_KLINES_PARQUET_TYPES,
    ) as writer:
        for _pid, chunk, rec in _iter_partition_records(req):
            env = rec.envelope
            if env.receive_time_utc_ns > 0:
                recv_ms = env.receive_time_utc_ns // 1_000_000
                if recv_ms > max_seen_receive_ms:
                    max_seen_receive_ms = recv_ms
            if env.stream != "agg_trade" or "malformed" in env.capture_flags:
                continue
            sym = env.symbol.upper()
            if symbols and sym not in symbols:
                continue
            observed_symbols.add(sym)
            scanned_records += 1
            try:
                payload = _unwrap_ws_json(env)
                trade_ms = int(payload.get("T") or env.exchange_trade_time or (env.receive_time_utc_ns // 1_000_000))
                trade_ns = trade_ms * 1_000_000
                if not _in_window(trade_ns, start_ns, end_ns):
                    continue
                agg_id = int(payload.get("a") or 0)
                price = Decimal(str(payload["p"]))
                qty = Decimal(str(payload["q"]))
                buyer_is_maker = bool(payload["m"])
            except (KeyError, ValueError, TypeError, InvalidOperation, json.JSONDecodeError):
                continue

            t_key = (trade_ms, agg_id)
            b_open_ms = (trade_ms // width_ms) * width_ms
            b_close_ms = b_open_ms + width_ms - 1
            key = (sym, b_open_ms)
            acc = buckets.get(key)
            q_vol = price * qty
            tb_vol = Decimal("0") if buyer_is_maker else qty
            if acc is None:
                buckets[key] = _KlineAccum(
                    symbol=sym,
                    open_ms=b_open_ms,
                    close_ms=b_close_ms,
                    first_key=t_key,
                    last_key=t_key,
                    open_px=price,
                    high_px=price,
                    low_px=price,
                    close_px=price,
                    volume=qty,
                    quote_volume=q_vol,
                    taker_buy_volume=tb_vol,
                    trade_count=1,
                    chunk_ids={chunk.chunk_id},
                )
            else:
                if price > acc.high_px:
                    acc.high_px = price
                if price < acc.low_px:
                    acc.low_px = price
                if t_key < acc.first_key:
                    acc.first_key = t_key
                    acc.open_px = price
                if t_key >= acc.last_key:
                    acc.last_key = t_key
                    acc.close_px = price
                acc.volume += qty
                acc.quote_volume += q_vol
                acc.taker_buy_volume += tb_vol
                acc.trade_count += 1
                acc.chunk_ids.add(chunk.chunk_id)

            if len(buckets) >= 128 and max_seen_receive_ms > flush_lag_ms:
                _flush_due(writer, max_seen_receive_ms - flush_lag_ms)

        _flush_due(writer, None)
        written_file = writer.close_and_commit()

    return {
        "operation": "query_klines",
        "interval": interval,
        "scanned_agg_trades": scanned_records,
        "observed_symbols": sorted(observed_symbols),
        "total_rows": total_rows,
        "rows": preview_rows,
        "output_file": written_file,
    }


class _NativeDecimalError(RuntimeError):
    """Raised when an archive price/quantity exceeds Projection NumericSpec range or precision."""


def _is_valid_depth_snapshot(
    envelope: EventEnvelope,
    src_stream: str,
    model: Any,
    ok: bool,
) -> tuple[int, int | None] | None:
    """Shared M6-P19 snapshot acceptance predicate for Stage 1 inspect and Stage 2 replay."""
    if not ok or src_stream != "depth_snapshot" or not isinstance(model, dict):
        return None
    if any(
        flag in envelope.capture_flags
        for flag in ("malformed", "depth_snapshot_superseded", "depth_snapshot_too_old")
    ):
        return None
    try:
        uid_val = int(model["lastUpdateId"])
    except Exception:
        return None
    bids = model.get("bids")
    asks = model.get("asks")
    if (bids is not None and not isinstance(bids, list)) or (asks is not None and not isinstance(asks, list)):
        return None
    raw_epoch = (
        envelope.source_sequence.get("depthSnapshotEpoch")
        if isinstance(envelope.source_sequence, dict)
        else None
    )
    snap_epoch: int | None = None
    if raw_epoch is not None:
        try:
            snap_epoch = int(raw_epoch)
        except Exception:
            snap_epoch = None
    return uid_val, snap_epoch


def _extract_exchange_scales(model: dict[str, Any]) -> dict[str, tuple[int, int]]:
    out: dict[str, tuple[int, int]] = {}
    syms = model.get("symbols")
    if not isinstance(syms, list):
        return out
    for sym_info in syms:
        if not isinstance(sym_info, dict):
            continue
        sym_name = str(sym_info.get("symbol") or "").upper()
        if not sym_name:
            continue
        filters = sym_info.get("filters")
        if not isinstance(filters, list):
            continue
        p_scale: int | None = None
        q_scale: int | None = None
        for flt in filters:
            if not isinstance(flt, dict):
                continue
            ftype = flt.get("filterType")
            if ftype == "PRICE_FILTER" and p_scale is None:
                p_scale = _scale_from_quantum(flt.get("tickSize", ""))
            elif ftype == "LOT_SIZE" and q_scale is None:
                q_scale = _scale_from_quantum(flt.get("stepSize", ""))
        if p_scale is not None and q_scale is not None and 0 <= p_scale <= 18 and 0 <= q_scale <= 18:
            out[sym_name] = (p_scale, q_scale)
    return out


class _NativeBookAdapter:
    """Single-state native Projection + simdjson adapter matching LocalBookReconstructor lifecycle."""

    bootstrap_buffer_capacity: int = 8192

    def __init__(
        self,
        native_lib: _NativeL2Lib,
        market: str,
        symbol: str,
        price_scale: int,
        qty_scale: int,
    ) -> None:
        self._lib = native_lib
        self.market = market
        self.symbol = symbol
        self.price_scale = price_scale
        self.qty_scale = qty_scale
        is_spot = 1 if market == "spot" else 0
        handle = native_lib.lib.bmcp_book_create(is_spot, price_scale, qty_scale)
        if not handle:
            raise RuntimeError(f"bmcp_book_create failed for {market}/{symbol}: {native_lib.last_error()}")
        self._handle = handle
        self._buffer: list[tuple[int, int, bytes]] = []
        self._reliable = False
        self._uid: int | None = None
        self._resync_required = False
        self._overflowed = False
        self._u64_first = ct.c_uint64()
        self._u64_final = ct.c_uint64()
        self._u64_top_uid = ct.c_uint64()
        self._counts_buf = (ct.c_uint * 2)()
        self._pairs_buf: Any = None
        self._pairs_cap = 0

    def close(self) -> None:
        if getattr(self, "_handle", None):
            self._lib.lib.bmcp_book_free(self._handle)
            self._handle = None

    @property
    def is_reliable(self) -> bool:
        return self._reliable

    @property
    def reliable_update_id(self) -> int | None:
        return self._uid if self._reliable else None

    @property
    def bootstrap_buffer_overflowed(self) -> bool:
        return self._overflowed

    @property
    def needs_resync(self) -> bool:
        return self._resync_required

    def restart_bootstrap(self) -> None:
        self._lib.lib.bmcp_book_reset(self._handle)
        self._buffer.clear()
        self._reliable = False
        self._uid = None
        self._resync_required = False
        self._overflowed = False

    def offer_payload(self, raw_payload: bytes) -> tuple[bool, bool]:
        """Returns (accepted_or_applied, frame_advanced). Raises _NativeDecimalError on NumericSpec violation."""
        if not self._reliable:
            if self._overflowed:
                return False, False
            raw = json.loads(raw_payload.decode("utf-8"))
            if isinstance(raw, dict) and isinstance(raw.get("data"), dict) and "stream" in raw:
                raw = raw["data"]
            if not isinstance(raw, dict):
                raise ValueError("WS payload is not a JSON object")
            first_u = int(raw["U"])
            final_u = int(raw["u"])
            if first_u < 1 or final_u < first_u:
                raise ValueError("diff_depth invalid U/u range")
            if self.market != "spot" and "pu" in raw and raw["pu"] is not None:
                int(raw["pu"])
            for field_name in ("b", "a"):
                side_levels = raw.get(field_name)
                if side_levels is not None:
                    if not isinstance(side_levels, list):
                        raise ValueError(f"diff_depth {field_name} must be a list")
                    for pair in side_levels:
                        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                            raise ValueError(f"diff_depth {field_name} entry must be 2-tuple")
                        if not isinstance(pair[0], str) or not isinstance(pair[1], str):
                            raise ValueError(f"diff_depth {field_name} price/qty must be strings")
                        Decimal(pair[0])
                        Decimal(pair[1])
            if len(self._buffer) >= self.bootstrap_buffer_capacity:
                self._buffer.clear()
                self._overflowed = True
                return False, False
            self._buffer.append((first_u, final_u, raw_payload))
            return False, False

        rc = self._lib.lib.bmcp_book_apply_json(
            self._handle,
            raw_payload,
            len(raw_payload),
            ct.byref(self._u64_first),
            ct.byref(self._u64_final),
        )
        if rc >= 0 and (rc == _BMCP_OK or (rc & (4 | 8)) != 0):
            # ApplyDisposition::Applied guarantees update_id strictly advanced on live updates.
            self._uid = int(self._u64_final.value)
            return True, True
        if rc == _BMCP_IGNORED:
            return True, False
        if rc == _BMCP_GAP:
            self._reliable = False
            self._uid = None
            self._resync_required = True
            return False, False
        if rc == _BMCP_ERR_INTERNAL:
            err_msg = self._lib.last_error()
            self.restart_bootstrap()
            raise RuntimeError(f"{self.market}/{self.symbol} internal native error: {err_msg}")
        if rc == _BMCP_ERR_DECIMAL:
            raise _NativeDecimalError(f"{self.market}/{self.symbol}: {self._lib.last_error()}")
        if rc == _BMCP_ERR_WIRE:
            raise ValueError(f"{self.market}/{self.symbol}: {self._lib.last_error()}")
        raise RuntimeError(f"{self.market}/{self.symbol} bmcp_book_apply_json error ({rc}): {self._lib.last_error()}")

    def synchronize(self, baseline_uid: int, baseline_json: bytes) -> SynchronizeResult:
        if not self._buffer:
            return SynchronizeResult.NEED_MORE_EVENTS
        target_uid = baseline_uid + 1 if self.market == "spot" else baseline_uid
        candidates = [item for item in self._buffer if item[1] >= target_uid]
        if not candidates:
            self._buffer.clear()
            return SynchronizeResult.NEED_MORE_EVENTS
        first_u, _first_final_u, _payload = candidates[0]
        if not (first_u <= target_uid <= candidates[0][1]):
            return SynchronizeResult.SNAPSHOT_TOO_OLD

        self._lib.lib.bmcp_book_reset(self._handle)
        rc = self._lib.lib.bmcp_book_install_baseline_json(self._handle, baseline_json, len(baseline_json))
        if rc == _BMCP_ERR_INTERNAL:
            err_msg = self._lib.last_error()
            self.restart_bootstrap()
            raise RuntimeError(f"{self.market}/{self.symbol} baseline internal error: {err_msg}")
        if rc == _BMCP_ERR_DECIMAL:
            raise _NativeDecimalError(f"{self.market}/{self.symbol} baseline: {self._lib.last_error()}")
        if rc < 0:
            raise ValueError(f"{self.market}/{self.symbol} baseline: {self._lib.last_error()}")

        self._buffer = []
        self._overflowed = False
        self._resync_required = False
        for idx, (_c_first, _c_final, c_payload) in enumerate(candidates):
            step_rc = self._lib.lib.bmcp_book_apply_json(
                self._handle,
                c_payload,
                len(c_payload),
                ct.byref(self._u64_first),
                ct.byref(self._u64_final),
            )
            if step_rc == _BMCP_ERR_INTERNAL:
                err_msg = self._lib.last_error()
                self.restart_bootstrap()
                raise RuntimeError(f"{self.market}/{self.symbol} bridge internal error: {err_msg}")
            if step_rc == _BMCP_ERR_DECIMAL:
                self._lib.lib.bmcp_book_reset(self._handle)
                self._reliable = False
                self._uid = None
                raise _NativeDecimalError(f"{self.market}/{self.symbol} bridge: {self._lib.last_error()}")
            if step_rc == _BMCP_GAP:
                self._lib.lib.bmcp_book_reset(self._handle)
                self._reliable = False
                self._uid = None
                self._resync_required = False
                self._buffer.extend(candidates[idx:])
                return SynchronizeResult.SEQUENCE_GAP
            if step_rc < 0:
                self._lib.lib.bmcp_book_reset(self._handle)
                self._reliable = False
                self._uid = None
                if step_rc == _BMCP_ERR_WIRE:
                    continue
                raise ValueError(f"{self.market}/{self.symbol} bridge: {self._lib.last_error()}")

        if self._lib.lib.bmcp_book_status(self._handle) != 2:
            self._lib.lib.bmcp_book_reset(self._handle)
            self._reliable = False
            self._uid = None
            return SynchronizeResult.NEED_MORE_EVENTS
        uid_out = ct.c_uint64()
        if self._lib.lib.bmcp_book_last_update_id(self._handle, ct.byref(uid_out)) != 0:
            self._lib.lib.bmcp_book_reset(self._handle)
            self._reliable = False
            self._uid = None
            raise RuntimeError(f"{self.market}/{self.symbol} synchronized book missing update_id")
        self._uid = int(uid_out.value)
        self._reliable = True
        return SynchronizeResult.SYNCHRONIZED

    def extract_top_k(self, top_k: int) -> tuple[int, list[list[str]], list[list[str]], str | None, str | None, str]:
        need_pairs = 4 * top_k
        if self._pairs_cap < need_pairs:
            self._pairs_buf = (ct.c_int64 * need_pairs)()
            self._pairs_cap = need_pairs
        rc = self._lib.lib.bmcp_book_top_levels(
            self._handle,
            top_k,
            ct.byref(self._u64_top_uid),
            self._pairs_buf,
            self._counts_buf,
        )
        if rc != _BMCP_OK:
            raise RuntimeError(f"{self.market}/{self.symbol} bmcp_book_top_levels failed: {self._lib.last_error()}")
        nb = int(self._counts_buf[0])
        na = int(self._counts_buf[1])
        ps = -self.price_scale
        qs = -self.qty_scale
        bids: list[list[str]] = []
        asks: list[list[str]] = []
        bid_sum = Decimal("0")
        ask_sum = Decimal("0")
        best_bid_p: Decimal | None = None
        best_ask_p: Decimal | None = None

        buf = self._pairs_buf
        idx = 0
        for b_idx in range(nb):
            p_dec = Decimal(buf[idx]).scaleb(ps)
            q_dec = Decimal(buf[idx + 1]).scaleb(qs)
            idx += 2
            if b_idx == 0:
                best_bid_p = p_dec
            bid_sum += q_dec
            bids.append([canonical_decimal(p_dec), canonical_decimal(q_dec)])
        for a_idx in range(na):
            p_dec = Decimal(buf[idx]).scaleb(ps)
            q_dec = Decimal(buf[idx + 1]).scaleb(qs)
            idx += 2
            if a_idx == 0:
                best_ask_p = p_dec
            ask_sum += q_dec
            asks.append([canonical_decimal(p_dec), canonical_decimal(q_dec)])

        denom = bid_sum + ask_sum
        imbalance = canonical_decimal((bid_sum - ask_sum) / denom) if denom > 0 else "0"
        spread = canonical_decimal(best_ask_p - best_bid_p) if (best_bid_p is not None and best_ask_p is not None) else None
        mid = canonical_decimal((best_bid_p + best_ask_p) / Decimal("2")) if (best_bid_p is not None and best_ask_p is not None) else None
        return int(self._u64_top_uid.value), bids, asks, mid, spread, imbalance


def _try_bridge(
    recon: LocalBookReconstructor | _NativeBookAdapter,
    pending_snapshot: dict[str, Any] | None,
) -> dict[str, Any] | None:
    if pending_snapshot is None or recon.is_reliable:
        return pending_snapshot
    try:
        if isinstance(recon, _NativeBookAdapter):
            res = recon.synchronize(int(pending_snapshot["uid"]), pending_snapshot["baseline_json"])
        else:
            snap = pending_snapshot["snapshot"]
            res = recon.synchronize(snap)
    except (ValueError, KeyError, TypeError):
        return None
    if res in (SynchronizeResult.SYNCHRONIZED, SynchronizeResult.NEED_MORE_EVENTS):
        return None if res is SynchronizeResult.SYNCHRONIZED else pending_snapshot
    # SNAPSHOT_TOO_OLD / SEQUENCE_GAP -> discard old pending snapshot
    return None


def _run_inspect_orderbook_snapshots(req: dict[str, Any]) -> dict[str, Any]:
    """Lightweight pre-scan of rest_observations chunks to locate latest depth_snapshot timestamps."""
    symbols = {s.upper() for s in (req.get("symbols") or []) if s}
    start_ns = int(req.get("start_utc_ns") or 0)
    end_ns = int(req.get("end_utc_ns") or 0)
    latest_before_start: dict[str, int] = {}
    latest_before_start_meta: dict[str, dict[str, str]] = {}
    latest_in_window: dict[str, int] = {}
    earliest_any: dict[str, int] = {}
    snapshots_found = 0

    for _pid, chunk, rec in _iter_partition_records(req):
        env = rec.envelope
        if env.stream != "rest_observations":
            continue
        try:
            src_stream, req_meta, model, ok, _err = _decode_rest_observation(env)
        except Exception:
            continue
        checked = _is_valid_depth_snapshot(env, src_stream, model, ok)
        if checked is None:
            continue
        uid_val, _snap_epoch = checked
        params = req_meta.get("parameters") if isinstance(req_meta.get("parameters"), dict) else {}
        sym = str(params.get("symbol") or env.symbol).upper()
        if sym == "__GLOBAL__" or (symbols and sym not in symbols):
            continue
        ts = env.receive_time_utc_ns
        if end_ns > 0 and ts >= end_ns:
            continue
        snapshots_found += 1
        if sym not in earliest_any or ts < earliest_any[sym]:
            earliest_any[sym] = ts
        if start_ns <= 0 or ts <= start_ns:
            prev_ts = latest_before_start.get(sym, -1)
            prev_uid = int(latest_before_start_meta.get(sym, {}).get("last_update_id") or 0)
            if sym not in latest_before_start or ts > prev_ts or (ts == prev_ts and uid_val > prev_uid):
                latest_before_start[sym] = ts
                latest_before_start_meta[sym] = {
                    "receive_time_utc_ns": str(ts),
                    "last_update_id": str(uid_val),
                    "source_chunk_id": str(chunk.chunk_id),
                }
        elif sym not in latest_in_window or ts > latest_in_window[sym]:
            latest_in_window[sym] = ts

    return {
        "operation": "inspect_orderbook_snapshots",
        "snapshots_found": snapshots_found,
        "latest_before_start_ns": {k: str(v) for k, v in sorted(latest_before_start.items())},
        "latest_before_start_snapshots": {k: latest_before_start_meta[k] for k in sorted(latest_before_start_meta)},
        "latest_in_window_ns": {k: str(v) for k, v in sorted(latest_in_window.items())},
        "earliest_snapshot_ns": {k: str(v) for k, v in sorted(earliest_any.items())},
    }


def _run_query_orderbook(req: dict[str, Any]) -> dict[str, Any]:
    symbols = {s.upper() for s in (req.get("symbols") or []) if s}
    start_ns = int(req.get("start_utc_ns") or 0)
    end_ns = int(req.get("end_utc_ns") or 0)
    top_k = max(1, min(int(req.get("depth_levels") or 5), 50))
    limit = int(req.get("limit") or 100)
    sample_step_ns = max(0, int(req.get("sample_step_ms") or 1000)) * 1_000_000

    native_lib = _get_native_l2_lib(req)

    reconstructors: dict[tuple[str, str], LocalBookReconstructor | _NativeBookAdapter] = {}
    scale_timeline: dict[tuple[str, str], list[tuple[int, tuple[int, int]]]] = {}
    unknown_scale_symbols: set[str] = set()
    last_conn: dict[tuple[str, str], str] = {}
    last_event_ts: dict[tuple[str, str], int] = {}
    current_diff_epoch: dict[tuple[str, str], int] = {}
    gap_episode_open: dict[tuple[str, str], bool] = {}
    pending_snaps: dict[tuple[str, str], dict[str, Any] | None] = {}
    last_emitted_ns: dict[tuple[str, str], int] = {}
    buffered_upds: dict[tuple[str, str], list[tuple[int, int, str]]] = {}
    snap_timestamps_by_sym: dict[str, list[int]] = {}
    first_sync_ns: int | None = None
    last_sync_ns: int | None = None
    in_window_depth_seen: dict[str, int] = {}

    # Per-symbol tracking for M6-R4 coverage.
    sym_snapshots_seen: dict[str, int] = {}
    sym_depth_updates_seen: dict[str, int] = {}
    sym_in_window_depth_seen: dict[str, int] = {}
    sym_emissions: dict[str, int] = {}
    sym_warmup_resyncs: dict[str, int] = {}
    sym_window_resyncs: dict[str, int] = {}
    sym_recoveries: dict[str, int] = {}
    sym_reliable_at_start: dict[str, bool] = {}
    sym_in_window_unsync_updates: dict[str, int] = {}
    sym_mid_window_partial: dict[str, bool] = {}
    sym_first_sync_ns: dict[str, int] = {}
    sym_last_sync_ns: dict[str, int] = {}

    preview_rows: list[dict[str, Any]] = []
    unsync_events: list[dict[str, Any]] = []
    stats: dict[str, Any] = {
        "snapshots_seen": 0,
        "depth_updates_seen": 0,
        "resync_count": 0,
        "warmup_resync_count": 0,
        "window_resync_count": 0,
        "recovery_count": 0,
        "reliable_emissions": 0,
    }

    snapshot_queues: dict[tuple[str, str], list[tuple[int, int, int | None, Any, bytes | None, str]]] = {}

    def _scale_at(key: tuple[str, str], ts_ns: int) -> tuple[tuple[int, int], bool]:
        scale_key = ("spot" if key[0] == "spot" else "um_perpetual", key[1])
        entries = scale_timeline.get(scale_key)
        if not entries:
            return (8, 8), False
        chosen: tuple[int, int] | None = None
        for spec_ts, scales in entries:
            if spec_ts <= ts_ns:
                chosen = scales
            else:
                break
        if chosen is None:
            return (8, 8), False
        return chosen, True

    def get_recon(mkt: str, sym: str, ts_ns: int = 0) -> LocalBookReconstructor | _NativeBookAdapter:
        key = (mkt, sym)
        r = reconstructors.get(key)
        if r is None:
            if native_lib is not None:
                (ps, qs), known = _scale_at(key, ts_ns)
                if not known:
                    unknown_scale_symbols.add(sym)
                r = _NativeBookAdapter(native_lib, mkt, sym, ps, qs)
            else:
                r = LocalBookReconstructor(mkt, sym)  # type: ignore[arg-type]
            reconstructors[key] = r
        return r

    def _ensure_scale_for_ts(
        key: tuple[str, str],
        sym: str,
        ts_ns: int,
        *,
        reset_if_changed: bool,
    ) -> LocalBookReconstructor | _NativeBookAdapter:
        recon = get_recon(key[0], key[1], ts_ns)
        if not isinstance(recon, _NativeBookAdapter) or native_lib is None:
            return recon
        desired_scale, known = _scale_at(key, ts_ns)
        if not known:
            unknown_scale_symbols.add(sym)
            return recon
        if (recon.price_scale, recon.qty_scale) == desired_scale:
            return recon
        if reset_if_changed and recon.is_reliable:
            _reset_bootstrap_state(key, sym, ts_ns, "exchange_spec_changed")
        saved_buf = list(recon._buffer) if not recon.is_reliable else []
        saved_overflow = recon._overflowed if not recon.is_reliable else False
        recon.close()
        new_recon = _NativeBookAdapter(native_lib, key[0], key[1], desired_scale[0], desired_scale[1])
        new_recon._buffer = saved_buf
        new_recon._overflowed = saved_overflow
        reconstructors[key] = new_recon
        return new_recon

    def _reset_bootstrap_state(
        key: tuple[str, str],
        sym: str,
        ts_ns: int,
        reason: str | None,
        *,
        record_only_if_new_episode: bool = False,
    ) -> None:
        recon = reconstructors.get(key)
        if recon is not None:
            recon.restart_bootstrap()
        pending_snaps[key] = None
        buffered_upds[key] = []
        if reason is not None:
            if not record_only_if_new_episode or not gap_episode_open.get(key, False):
                record_resync(sym, ts_ns, reason)
            gap_episode_open[key] = True

    def record_resync(sym: str, ts_ns: int, reason: str) -> None:
        stats["resync_count"] += 1
        if start_ns > 0 and ts_ns < start_ns:
            stats["warmup_resync_count"] += 1
            sym_warmup_resyncs[sym] = sym_warmup_resyncs.get(sym, 0) + 1
            sym_reliable_at_start[sym] = False
            phase = "warmup"
        else:
            stats["window_resync_count"] += 1
            sym_window_resyncs[sym] = sym_window_resyncs.get(sym, 0) + 1
            sym_mid_window_partial[sym] = True
            phase = "window"
        unsync_events.append(
            {
                "symbol": sym,
                "receive_time_utc_ns": str(ts_ns),
                "reason": reason,
                "phase": phase,
            }
        )

    def _ready_ts_and_chunk(key: tuple[str, str], snap_ts: int, snap_uid: int, snap_chunk_id: str) -> tuple[int, str]:
        target_uid = snap_uid + 1 if key[0] == "spot" else snap_uid
        matched = [item for item in buffered_upds.get(key, []) if item[0] >= target_uid]
        if matched:
            _uid, max_upd_ts, last_cid = max(matched, key=lambda x: (x[1], x[0]))
            if max_upd_ts >= snap_ts:
                return max_upd_ts, last_cid
        return snap_ts, snap_chunk_id

    def _mark_synchronized(sym: str, snap_ts: int, ready_ts_ns: int) -> None:
        nonlocal first_sync_ns, last_sync_ns
        if first_sync_ns is None or ready_ts_ns < first_sync_ns:
            first_sync_ns = ready_ts_ns
        if last_sync_ns is None or ready_ts_ns > last_sync_ns:
            last_sync_ns = ready_ts_ns
        if sym not in sym_first_sync_ns or ready_ts_ns < sym_first_sync_ns[sym]:
            sym_first_sync_ns[sym] = ready_ts_ns
        if sym not in sym_last_sync_ns or ready_ts_ns > sym_last_sync_ns[sym]:
            sym_last_sync_ns[sym] = ready_ts_ns
        if start_ns <= 0 or ready_ts_ns < start_ns:
            sym_reliable_at_start[sym] = True
        else:
            if not sym_reliable_at_start.get(sym, False):
                if snap_ts >= start_ns or sym_in_window_unsync_updates.get(sym, 0) > 0:
                    sym_mid_window_partial[sym] = True

    def write_frame(writer: _RowStreamWriter, mkt: str, sym: str, chunk_id: str, ts_ns: int, force: bool = False) -> None:
        nonlocal first_sync_ns, last_sync_ns
        key = (mkt, sym)
        recon = reconstructors.get(key)
        if recon is None or not recon.is_reliable:
            return
        if first_sync_ns is None or ts_ns < first_sync_ns:
            first_sync_ns = ts_ns
        if last_sync_ns is None or ts_ns > last_sync_ns:
            last_sync_ns = ts_ns
        if not _in_window(ts_ns, start_ns, end_ns):
            return
        prev_ns = last_emitted_ns.get(key, -1)
        if not force and sample_step_ns > 0 and prev_ns >= 0 and (ts_ns - prev_ns) < sample_step_ns:
            return
        if isinstance(recon, _NativeBookAdapter):
            uid_val, bids, asks, mid, spread, imbalance = recon.extract_top_k(top_k)
            uid_str = str(uid_val)
        else:
            book = recon.book
            bid_prices = sorted(book.bids, reverse=True)[:top_k]
            ask_prices = sorted(book.asks)[:top_k]
            bids = [[canonical_decimal(p), canonical_decimal(book.bids[p])] for p in bid_prices]
            asks = [[canonical_decimal(p), canonical_decimal(book.asks[p])] for p in ask_prices]
            bid_sum = sum((book.bids[p] for p in bid_prices), Decimal("0"))
            ask_sum = sum((book.asks[p] for p in ask_prices), Decimal("0"))
            denom = bid_sum + ask_sum
            imbalance = canonical_decimal((bid_sum - ask_sum) / denom) if denom > 0 else "0"
            best_bid = book.best_bid
            best_ask = book.best_ask
            spread = canonical_decimal(best_ask[0] - best_bid[0]) if (best_bid and best_ask) else None
            mid = canonical_decimal((best_bid[0] + best_ask[0]) / Decimal("2")) if (best_bid and best_ask) else None
            uid_str = str(book.update_id)

        row = {
            "symbol": sym,
            "market": mkt,
            "receive_time_utc_ns": str(ts_ns),
            "update_id": uid_str,
            "mid_price": mid,
            "spread": spread,
            f"top_{top_k}_depth_imbalance": imbalance,
            "top_k": top_k,
            "bids": bids,
            "asks": asks,
            "state": "SYNCHRONIZED",
            "source": "recorder",
            "source_chunk_id": chunk_id,
        }
        writer.write(row)
        if len(preview_rows) < limit:
            preview_rows.append(row)
        last_emitted_ns[key] = ts_ns
        stats["reliable_emissions"] += 1
        sym_emissions[sym] = sym_emissions.get(sym, 0) + 1

    def drain_due_snapshots(writer: _RowStreamWriter, key: tuple[str, str], up_to_ts_ns: int | None) -> None:
        q = snapshot_queues.get(key)
        if not q:
            return
        recon = get_recon(*key, up_to_ts_ns or 0)
        diff_epoch = current_diff_epoch.get(key)
        while q and (up_to_ts_ns is None or q[0][0] <= up_to_ts_ns):
            was_reliable = recon.is_reliable
            snap_ts, snap_uid, snap_epoch, snap_obj, baseline_json, snap_chunk_id = q.pop(0)
            if was_reliable:
                continue
            if snap_epoch is not None and diff_epoch is not None and snap_epoch != diff_epoch:
                continue
            recon = _ensure_scale_for_ts(key, key[1], snap_ts, reset_if_changed=False)
            pending_snaps[key] = {
                "snapshot": snap_obj,
                "baseline_json": baseline_json,
                "ts_ns": snap_ts,
                "uid": snap_uid,
                "epoch": snap_epoch,
                "chunk_id": snap_chunk_id,
            }
            pending_snaps[key] = _try_bridge(recon, pending_snaps[key])
            if recon.is_reliable:
                gap_episode_open[key] = False
                stats["recovery_count"] += 1
                sym_recoveries[key[1]] = sym_recoveries.get(key[1], 0) + 1
                ready_ts_ns, ready_cid = _ready_ts_and_chunk(key, snap_ts, snap_uid, snap_chunk_id)
                buffered_upds[key] = []
                _mark_synchronized(key[1], snap_ts, ready_ts_ns)
                write_frame(writer, key[0], key[1], ready_cid, ready_ts_ns, force=True)

    rest_req = {**req, "chunks": [c for c in (req.get("chunks") or []) if c.get("stream") == "rest_observations"]}
    diff_req = {**req, "chunks": [c for c in (req.get("chunks") or []) if c.get("stream") != "rest_observations"]}

    try:
        with _fast_canonical_cbor_context(native_lib):
            for _pid, chunk, rec in _iter_partition_records(rest_req):
                env = rec.envelope
                if env.stream != "rest_observations":
                    continue
                if end_ns > 0 and env.receive_time_utc_ns >= end_ns:
                    continue
                try:
                    src_stream, req_meta, model, ok, _err = _decode_rest_observation(env)
                except Exception:
                    continue
                if ok and src_stream == "exchange_info" and isinstance(model, dict):
                    ex_mkt = "spot" if env.market == "spot" else "um_perpetual"
                    for sym_name, scales in _extract_exchange_scales(model).items():
                        if not symbols or sym_name in symbols:
                            scale_timeline.setdefault((ex_mkt, sym_name), []).append(
                                (env.receive_time_utc_ns, scales)
                            )
                    continue
                checked = _is_valid_depth_snapshot(env, src_stream, model, ok)
                if checked is None:
                    continue
                uid_val, snap_epoch = checked
                params = req_meta.get("parameters") if isinstance(req_meta.get("parameters"), dict) else {}
                sym = str(params.get("symbol") or env.symbol).upper()
                if sym == "__GLOBAL__" or (symbols and sym not in symbols):
                    continue
                mkt = "spot" if env.market == "spot" else env.market
                if mkt not in {"spot", "um_perpetual", "um_delivery", "cm_perpetual", "cm_delivery"}:
                    mkt = "um_perpetual"
                snap_obj: BookSnapshot | None = None
                baseline_json: bytes | None = None
                if native_lib is not None:
                    try:
                        baseline_json = json.dumps(
                            {
                                "lastUpdateId": uid_val,
                                "bids": model.get("bids") or [],
                                "asks": model.get("asks") or [],
                            },
                            separators=(",", ":"),
                        ).encode("utf-8")
                    except Exception:
                        continue
                else:
                    try:
                        snap_obj = BookSnapshot(
                            market=mkt,  # type: ignore[arg-type]
                            symbol=sym,
                            last_update_id=uid_val,
                            bids=tuple((str(p), str(q)) for p, q in model.get("bids") or []),
                            asks=tuple((str(p), str(q)) for p, q in model.get("asks") or []),
                        )
                    except Exception:
                        continue
                stats["snapshots_seen"] += 1
                sym_snapshots_seen[sym] = sym_snapshots_seen.get(sym, 0) + 1
                snap_timestamps_by_sym.setdefault(sym, []).append(env.receive_time_utc_ns)
                snapshot_queues.setdefault((mkt, sym), []).append(
                    (env.receive_time_utc_ns, uid_val, snap_epoch, snap_obj, baseline_json, chunk.chunk_id)
                )

            for entries in scale_timeline.values():
                entries.sort(key=lambda item: item[0])

            for q in snapshot_queues.values():
                q.sort(key=lambda item: (item[0], item[1]))

            ob_fields, ob_types = _orderbook_fields(top_k)
            with _RowStreamWriter(
                req.get("output_file"),
                str(req.get("output_format") or "jsonl"),
                fieldnames=ob_fields,
                parquet_field_types=ob_types,
            ) as writer:
                for _pid, chunk, rec in _iter_partition_records(diff_req):
                    env = rec.envelope
                    if end_ns > 0 and env.receive_time_utc_ns >= end_ns and env.stream == "diff_depth":
                        continue
                    if env.stream != "diff_depth":
                        continue
                    sym = env.symbol.upper()
                    if symbols and sym not in symbols:
                        continue
                    mkt = "spot" if env.market == "spot" else env.market
                    key = (mkt, sym)
                    recon = get_recon(mkt, sym, env.receive_time_utc_ns)

                    raw_diff_epoch = (
                        env.source_sequence.get("depthSnapshotEpoch")
                        if isinstance(env.source_sequence, dict)
                        else None
                    )
                    if raw_diff_epoch is not None:
                        try:
                            current_diff_epoch[key] = int(raw_diff_epoch)
                        except Exception:
                            pass

                    # Drain snapshots up to previous event before processing connection/gap boundary on this event
                    # so a post-disconnect snapshot is never wiped by the new connection's first message.
                    if key in last_event_ts:
                        drain_due_snapshots(writer, key, last_event_ts[key])
                    last_event_ts[key] = env.receive_time_utc_ns

                    is_malformed = "malformed" in env.capture_flags
                    gap_flag = is_malformed or any(f in env.capture_flags for f in ("sequence_gap", "reconnect_gap", "ingress_drop"))
                    prev_conn = last_conn.get(key)
                    conn_changed = prev_conn is not None and prev_conn != env.connection_id
                    last_conn[key] = env.connection_id

                    if gap_flag:
                        q = snapshot_queues.get(key)
                        if q:
                            snapshot_queues[key] = [item for item in q if item[0] > env.receive_time_utc_ns]
                        if not gap_episode_open.get(key, False) or recon.is_reliable or pending_snaps.get(key) is not None:
                            _reset_bootstrap_state(key, sym, env.receive_time_utc_ns, "capture_flag_gap")
                    elif conn_changed:
                        _reset_bootstrap_state(key, sym, env.receive_time_utc_ns, "connection_reset")

                    if is_malformed:
                        continue

                    if _in_window(env.receive_time_utc_ns, start_ns, end_ns):
                        in_window_depth_seen[sym] = in_window_depth_seen.get(sym, 0) + 1
                        sym_in_window_depth_seen[sym] = sym_in_window_depth_seen.get(sym, 0) + 1

                    # Drain snapshots arriving up to this event BEFORE offering upd so an already-due
                    # snapshot synchronizes prior buffered deltas at its true arrival time without peeking at upd.
                    drain_due_snapshots(writer, key, env.receive_time_utc_ns)
                    recon = _ensure_scale_for_ts(key, sym, env.receive_time_utc_ns, reset_if_changed=True)

                    was_reliable = recon.is_reliable
                    prev_reliable_uid = recon.reliable_update_id
                    frame_advanced = False
                    applied = False
                    upd_obj: DepthUpdate | None = None
                    upd_final_u = 0

                    if isinstance(recon, _NativeBookAdapter):
                        try:
                            applied, frame_advanced = recon.offer_payload(env.raw_payload)
                        except (KeyError, ValueError, TypeError, json.JSONDecodeError, InvalidOperation):
                            continue
                        if was_reliable and recon.needs_resync and not applied:
                            _reset_bootstrap_state(key, sym, env.receive_time_utc_ns, "sequence_gap")
                            try:
                                applied, frame_advanced = recon.offer_payload(env.raw_payload)
                            except (KeyError, ValueError, TypeError, json.JSONDecodeError, InvalidOperation):
                                continue
                        elif recon.bootstrap_buffer_overflowed:
                            _reset_bootstrap_state(
                                key,
                                sym,
                                env.receive_time_utc_ns,
                                "bootstrap_buffer_overflow",
                                record_only_if_new_episode=True,
                            )
                            try:
                                applied, frame_advanced = recon.offer_payload(env.raw_payload)
                            except (KeyError, ValueError, TypeError, json.JSONDecodeError):
                                continue
                        stats["depth_updates_seen"] += 1
                        sym_depth_updates_seen[sym] = sym_depth_updates_seen.get(sym, 0) + 1
                        if recon.is_reliable:
                            upd_final_u = int(recon.reliable_update_id or 0)
                        elif recon._buffer:
                            upd_final_u = recon._buffer[-1][1]
                    else:
                        try:
                            payload = _unwrap_ws_json(env)
                            pu_val = int(payload["pu"]) if (mkt != "spot" and "pu" in payload and payload["pu"] is not None) else None
                            upd_obj = DepthUpdate(
                                market=mkt,  # type: ignore[arg-type]
                                symbol=sym,
                                first_update_id=int(payload["U"]),
                                final_update_id=int(payload["u"]),
                                previous_final_update_id=pu_val,
                                bids=tuple((str(p), str(q)) for p, q in payload.get("b") or []),
                                asks=tuple((str(p), str(q)) for p, q in payload.get("a") or []),
                                receive_time_utc_ns=env.receive_time_utc_ns,
                            )
                        except (KeyError, ValueError, TypeError, json.JSONDecodeError):
                            continue

                        stats["depth_updates_seen"] += 1
                        sym_depth_updates_seen[sym] = sym_depth_updates_seen.get(sym, 0) + 1
                        applied = recon.offer(upd_obj)
                        if was_reliable and recon.state is ReconstructionState.RESYNC_REQUIRED and not applied:
                            _reset_bootstrap_state(key, sym, env.receive_time_utc_ns, "sequence_gap")
                            # Preserve this valid triggering update in the reset bootstrap buffer so the next snapshot can bridge it.
                            applied = recon.offer(upd_obj)
                        elif recon.bootstrap_buffer_overflowed:
                            _reset_bootstrap_state(
                                key,
                                sym,
                                env.receive_time_utc_ns,
                                "bootstrap_buffer_overflow",
                                record_only_if_new_episode=True,
                            )
                            applied = recon.offer(upd_obj)
                        upd_final_u = upd_obj.final_update_id
                        cur_uid = recon.reliable_update_id
                        frame_advanced = (
                            recon.is_reliable
                            and applied
                            and prev_reliable_uid is not None
                            and cur_uid is not None
                            and cur_uid > prev_reliable_uid
                        )

                    if not recon.is_reliable:
                        buf = buffered_upds.setdefault(key, [])
                        max_buf = getattr(recon, "bootstrap_buffer_capacity", 8192)
                        if len(buf) >= max_buf:
                            del buf[: len(buf) - max_buf + 1]
                        buf.append((upd_final_u, env.receive_time_utc_ns, chunk.chunk_id))
                        if start_ns <= 0 or env.receive_time_utc_ns >= start_ns:
                            if pending_snaps.get(key) is None:
                                sym_in_window_unsync_updates[sym] = sym_in_window_unsync_updates.get(sym, 0) + 1

                    prev_pending = pending_snaps.get(key)
                    if prev_pending is not None:
                        snap_ep = prev_pending.get("epoch")
                        cur_ep = current_diff_epoch.get(key)
                        if snap_ep is not None and cur_ep is not None and snap_ep != cur_ep:
                            prev_pending = None
                    pending_snaps[key] = _try_bridge(recon, prev_pending)
                    just_bridged = (not was_reliable) and recon.is_reliable
                    if just_bridged:
                        gap_episode_open[key] = False
                        pending_snap_ts = prev_pending["ts_ns"] if prev_pending is not None else env.receive_time_utc_ns
                        ready_ts_ns = max(pending_snap_ts, env.receive_time_utc_ns)
                        if buffered_upds.get(key):
                            ready_ts_ns = max(ready_ts_ns, max(t for _, t, _ in buffered_upds[key]))
                        buffered_upds[key] = []
                        stats["recovery_count"] += 1
                        sym_recoveries[sym] = sym_recoveries.get(sym, 0) + 1
                        _mark_synchronized(sym, pending_snap_ts, ready_ts_ns)
                        write_frame(writer, mkt, sym, chunk.chunk_id, ready_ts_ns, force=True)
                    elif recon.is_reliable and applied:
                        gap_episode_open[key] = False
                        _mark_synchronized(sym, env.receive_time_utc_ns, env.receive_time_utc_ns)
                        if frame_advanced:
                            write_frame(writer, mkt, sym, chunk.chunk_id, env.receive_time_utc_ns)

                for key in list(snapshot_queues):
                    drain_due_snapshots(writer, key, None)

                written_file = writer.close_and_commit()
    finally:
        for r in reconstructors.values():
            if isinstance(r, _NativeBookAdapter):
                r.close()

    eval_syms = sorted(
        symbols
        | set(sym_snapshots_seen.keys())
        | set(sym_depth_updates_seen.keys())
        | set(sym_emissions.keys())
    )

    def _evidence_unsync_reason(sym_name: str, sn_cnt: int, du_cnt: int, ev_list: list[dict[str, Any]], snap_ts_list: list[int]) -> str:
        if sn_cnt == 0:
            return "no_depth_snapshots_for_symbol"
        if du_cnt == 0:
            return "no_diff_depth_events_before_end"
        if ev_list:
            last_unsync_ns = max(int(e["receive_time_utc_ns"]) for e in ev_list)
            if any(ts >= last_unsync_ns for ts in snap_ts_list):
                return "updates_did_not_bridge_snapshot"
            return "resync_required_after_gap_or_reconnect"
        return "updates_did_not_bridge_snapshot"

    symbol_coverage: dict[str, dict[str, Any]] = {}
    for sym in eval_syms:
        em = sym_emissions.get(sym, 0)
        sn = sym_snapshots_seen.get(sym, 0)
        du = sym_depth_updates_seen.get(sym, 0)
        in_win_du = sym_in_window_depth_seen.get(sym, 0)
        wr = sym_window_resyncs.get(sym, 0)
        reliable_start = sym_reliable_at_start.get(sym, False)
        mid_partial = sym_mid_window_partial.get(sym, False)
        sym_unsync = [e for e in unsync_events if e.get("symbol") == sym]
        if reliable_start and wr == 0 and not mid_partial:
            s_status = "complete"
            s_reason: str | None = "synchronized_quiet_window_no_updates" if em == 0 else None
        elif em > 0 or (reliable_start and wr > 0) or mid_partial:
            s_status = "partial"
            s_reason = "window_resync_occurred" if wr > 0 else "mid_window_baseline_recovery_only"
        else:
            s_status = "unavailable"
            s_reason = _evidence_unsync_reason(sym, sn, du, sym_unsync, snap_timestamps_by_sym.get(sym, []))
        symbol_coverage[sym] = {
            "status": s_status,
            "reason": s_reason,
            "snapshots_seen": sn,
            "depth_updates_seen": du,
            "in_window_depth_updates": in_win_du,
            "reliable_emissions": em,
            "warmup_resync_count": sym_warmup_resyncs.get(sym, 0),
            "window_resync_count": wr,
            "recovery_count": sym_recoveries.get(sym, 0),
            "synchronized_at_window_start": reliable_start,
            "first_synchronized_utc_ns": str(sym_first_sync_ns[sym]) if sym in sym_first_sync_ns else None,
            "last_synchronized_utc_ns": str(sym_last_sync_ns[sym]) if sym in sym_last_sync_ns else None,
            "spec_status": "unknown_default_8_8" if sym in unknown_scale_symbols else "observed",
        }

    stats["symbol_coverage"] = symbol_coverage

    all_snaps = [ts for vals in snap_timestamps_by_sym.values() for ts in vals]
    unsync_reason = None
    any_sym_synced_in_window = any(entry["status"] in ("complete", "partial") for entry in symbol_coverage.values())
    if stats["reliable_emissions"] == 0 and not any_sym_synced_in_window:
        unavail_reasons = {
            entry["reason"]
            for entry in symbol_coverage.values()
            if entry.get("status") == "unavailable" and entry.get("reason")
        }
        if len(unavail_reasons) == 1:
            unsync_reason = next(iter(unavail_reasons))
        else:
            unsync_reason = _evidence_unsync_reason(
                "",
                stats["snapshots_seen"],
                stats["depth_updates_seen"],
                unsync_events,
                all_snaps,
            )

    return {
        "operation": "query_orderbook",
        "stats": stats,
        "symbol_coverage": symbol_coverage,
        "unsynchronized_reason": unsync_reason,
        "unsynchronized_events": unsync_events[:50],
        "actual_time_range": {
            "first_snapshot_utc_ns": str(min(all_snaps)) if all_snaps else None,
            "last_snapshot_utc_ns": str(max(all_snaps)) if all_snaps else None,
            "first_synchronized_utc_ns": str(first_sync_ns) if first_sync_ns is not None else None,
            "last_synchronized_utc_ns": str(last_sync_ns) if last_sync_ns is not None else None,
            "sync_timestamp_scope": "replay_window_including_warmup_not_recorder_retention_end",
            "first_emitted_utc_ns": preview_rows[0]["receive_time_utc_ns"] if preview_rows else None,
            "in_window_depth_updates": sum(in_window_depth_seen.values()),
        },
        "sampling_semantics": "emit_on_synchronized_update_with_min_step (irregular event-driven timestamps, NOT uniform forward-fill)",
        "imbalance_definition": f"top_{top_k}_depth_imbalance = (sum(bid_qty_top_{top_k}) - sum(ask_qty_top_{top_k})) / (sum(bid_qty_top_{top_k}) + sum(ask_qty_top_{top_k})); NOT order-flow imbalance (OFI)",
        "total_rows": stats["reliable_emissions"],
        "rows": preview_rows,
        "output_file": written_file,
    }


def _run_query_trades_and_liquidations(req: dict[str, Any]) -> dict[str, Any]:
    symbols = {s.upper() for s in (req.get("symbols") or []) if s}
    start_ns = int(req.get("start_utc_ns") or 0)
    end_ns = int(req.get("end_utc_ns") or 0)
    limit = int(req.get("limit") or 100)
    kind = str(req.get("record_kind") or "all")  # all | trades | liquidations
    market = str(req.get("market") or "")
    qty_unit = "contracts" if market == "coinm" else "base_asset"

    preview_rows: list[dict[str, Any]] = []
    total_rows = 0
    saw_liq_stream = False
    saw_trade_stream = False
    observed_symbols: set[str] = set()

    with _RowStreamWriter(
        req.get("output_file"),
        str(req.get("output_format") or "jsonl"),
        fieldnames=_TRADES_LIQ_FIELDS,
        parquet_field_types=_TRADES_LIQ_PARQUET_TYPES,
    ) as writer:
        for _pid, chunk, rec in _iter_partition_records(req):
            env = rec.envelope
            if "malformed" in env.capture_flags:
                continue
            sym = env.symbol.upper()
            if sym and sym != "__GLOBAL__":
                observed_symbols.add(sym)
            if symbols and sym not in symbols:
                continue

            row: dict[str, Any] | None = None
            if env.stream == "agg_trade" and kind in ("all", "trades"):
                saw_trade_stream = True
                try:
                    p = _unwrap_ws_json(env)
                    t_ms = int(p.get("T") or env.exchange_trade_time or (env.receive_time_utc_ns // 1_000_000))
                    t_ns = t_ms * 1_000_000
                    if not _in_window(t_ns, start_ns, end_ns):
                        continue
                    row = {
                        "record_type": "agg_trade",
                        "symbol": sym,
                        "event_time_utc_ns": str(int(p["E"]) * 1_000_000) if p.get("E") is not None else None,
                        "trade_time_utc_ns": str(t_ns),
                        "receive_time_utc_ns": str(env.receive_time_utc_ns),
                        "agg_trade_id": str(p["a"]),
                        "first_trade_id": str(p["f"]) if p.get("f") is not None else None,
                        "last_trade_id": str(p["l"]) if p.get("l") is not None else None,
                        "price": str(p["p"]),
                        "quantity": str(p["q"]),
                        "normal_quantity": str(p["nq"]) if p.get("nq") is not None else None,
                        "buyer_is_maker": bool(p["m"]),
                        "qty_unit": qty_unit,
                        "source": "recorder",
                        "source_chunk_id": chunk.chunk_id,
                    }
                except (KeyError, ValueError, TypeError, json.JSONDecodeError):
                    continue

            elif env.stream == "liquidation" and kind in ("all", "liquidations"):
                saw_liq_stream = True
                try:
                    p = _unwrap_ws_json(env)
                    o = p.get("o")
                    if not isinstance(o, dict):
                        continue
                    t_ms = int(o.get("T") or p.get("E") or (env.receive_time_utc_ns // 1_000_000))
                    t_ns = t_ms * 1_000_000
                    if not _in_window(t_ns, start_ns, end_ns):
                        continue
                    row = {
                        "record_type": "liquidation",
                        "symbol": sym,
                        "event_time_utc_ns": str(int(p["E"]) * 1_000_000) if p.get("E") is not None else None,
                        "order_trade_time_utc_ns": str(t_ns),
                        "receive_time_utc_ns": str(env.receive_time_utc_ns),
                        "side": str(o.get("S")),
                        "order_type": str(o.get("o")),
                        "time_in_force": str(o["f"]) if o.get("f") is not None else None,
                        "price": str(o.get("p")),
                        "average_price": str(o.get("ap")) if o.get("ap") is not None else None,
                        "original_quantity": str(o.get("q")),
                        "filled_quantity": str(o.get("z")),
                        "last_filled_quantity": str(o["l"]) if o.get("l") is not None else None,
                        "order_status": str(o.get("X")),
                        "qty_unit": qty_unit,
                        "source": "recorder",
                        "source_chunk_id": chunk.chunk_id,
                    }
                except (KeyError, ValueError, TypeError, json.JSONDecodeError):
                    continue

            if row is not None:
                writer.write(row)
                total_rows += 1
                if len(preview_rows) < limit:
                    preview_rows.append(row)

        written_file = writer.close_and_commit()

    liq_status = "observed"
    if market == "spot" and kind in ("all", "liquidations"):
        liq_status = "not_applicable_for_spot"
    elif not saw_liq_stream and kind in ("all", "liquidations"):
        liq_status = "no_liquidation_chunks_or_events_in_window"

    out: dict[str, Any] = {
        "operation": "query_trades_and_liquidations",
        "saw_trade_stream": saw_trade_stream,
        "saw_liquidation_stream": saw_liq_stream,
        "liquidation_status": liq_status,
        "observed_symbols": sorted(observed_symbols),
        "total_rows": total_rows,
        "rows": preview_rows,
        "output_file": written_file,
    }
    if kind in ("all", "liquidations") and market != "spot":
        out["liquidation_semantics"] = (
            "Binance USDM <symbol>@forceOrder is a sampled liquidation stream per recorded symbol (not full market-wide or per-fill complete ledger); "
            "prefer average_price * filled_quantity (ap * z) for executed liquidation notional rather than limit order price * original_quantity (p * q)."
        )
    return out


_METRIC_MAP = {
    "": "all",
    "all": "all",
    "mark_price_funding": "mark_price_funding",
    "open_interest": "open_interest",
    "open_interest_hist": "open_interest_statistics_5m",
    "open_interest_statistics_5m": "open_interest_statistics_5m",
    "top_long_short_account": "top_long_short_account_ratio_5m",
    "top_long_short_account_ratio": "top_long_short_account_ratio_5m",
    "top_long_short_account_ratio_5m": "top_long_short_account_ratio_5m",
    "top_long_short_position": "top_long_short_position_ratio_5m",
    "top_long_short_position_ratio": "top_long_short_position_ratio_5m",
    "top_long_short_position_ratio_5m": "top_long_short_position_ratio_5m",
    "global_long_short": "global_long_short_ratio_5m",
    "global_long_short_ratio": "global_long_short_ratio_5m",
    "global_long_short_account_ratio": "global_long_short_ratio_5m",
    "global_long_short_ratio_5m": "global_long_short_ratio_5m",
    "taker_buy_sell_vol": "taker_buy_sell_volume_5m",
    "taker_buy_sell_volume": "taker_buy_sell_volume_5m",
    "taker_buy_sell_ratio": "taker_buy_sell_volume_5m",
    "taker_buy_sell_volume_5m": "taker_buy_sell_volume_5m",
    "contract_specs": "contract_specs",
}


def _run_query_derivatives_metrics(req: dict[str, Any]) -> dict[str, Any]:
    symbols = {s.upper() for s in (req.get("symbols") or []) if s}
    start_ns = int(req.get("start_utc_ns") or 0)
    end_ns = int(req.get("end_utc_ns") or 0)
    limit = int(req.get("limit") or 100)
    raw_metric = str(req.get("metric") or "").strip().lower()
    target_metric = _METRIC_MAP.get(raw_metric, raw_metric)

    preview_rows: list[dict[str, Any]] = []
    total_rows = 0
    contract_specs: dict[str, dict[str, Any]] = {}
    observed_symbols: set[str] = set()

    with _RowStreamWriter(
        req.get("output_file"),
        str(req.get("output_format") or "jsonl"),
        fieldnames=_METRICS_FIELDS,
    ) as writer:
        for _pid, chunk, rec in _iter_partition_records(req):
            env = rec.envelope
            if "malformed" in env.capture_flags:
                continue

            if env.stream == "mark_price" and target_metric in ("all", "mark_price_funding"):
                sym = env.symbol.upper()
                if sym and sym != "__GLOBAL__":
                    observed_symbols.add(sym)
                if symbols and sym not in symbols:
                    continue
                row: dict[str, Any] | None = None
                try:
                    p = _unwrap_ws_json(env)
                    e_ms = int(p.get("E") or (env.receive_time_utc_ns // 1_000_000))
                    e_ns = e_ms * 1_000_000
                    if not _in_window(e_ns, start_ns, end_ns):
                        continue
                    row = {
                        "metric_type": "mark_price_funding",
                        "symbol": sym,
                        "event_time_utc_ns": str(e_ns),
                        "receive_time_utc_ns": str(env.receive_time_utc_ns),
                        "mark_price": str(p["p"]),
                        "index_price": str(p["i"]),
                        "estimated_settle_price": str(p.get("P", "")),
                        "mark_price_moving_average": str(p["ap"]) if p.get("ap") is not None else None,
                        "funding_rate": str(p["r"]),
                        "next_funding_time_utc_ns": str(int(p["T"]) * 1_000_000),
                        "source": "recorder",
                        "source_chunk_id": chunk.chunk_id,
                    }
                except (KeyError, ValueError, TypeError, json.JSONDecodeError):
                    continue
                if row is not None:
                    writer.write(row)
                    total_rows += 1
                    if len(preview_rows) < limit:
                        preview_rows.append(row)

            elif env.stream == "rest_observations":
                try:
                    src_stream, req_meta, model, ok, _err = _decode_rest_observation(env)
                except Exception:
                    continue
                if not ok:
                    continue
                params = req_meta.get("parameters") if isinstance(req_meta.get("parameters"), dict) else {}
                scope_sym = str(params.get("symbol") or env.symbol).upper()

                if src_stream == "exchange_info" and isinstance(model, dict) and target_metric in ("all", "contract_specs"):
                    for entry in model.get("symbols") or []:
                        if not isinstance(entry, dict):
                            continue
                        sym = str(entry.get("symbol") or "").upper()
                        if not sym or (symbols and sym not in symbols):
                            continue
                        contract_specs[sym] = {
                            "symbol": sym,
                            "status": entry.get("status"),
                            "contract_type": entry.get("contractType"),
                            "base_asset": entry.get("baseAsset"),
                            "quote_asset": entry.get("quoteAsset"),
                            "margin_asset": entry.get("marginAsset"),
                            "price_precision": entry.get("pricePrecision"),
                            "quantity_precision": entry.get("quantityPrecision"),
                            "filters": entry.get("filters"),
                        }
                elif src_stream == "open_interest" and isinstance(model, dict) and target_metric in ("all", "open_interest"):
                    sym = str(model.get("symbol") or scope_sym).upper()
                    observed_symbols.add(sym)
                    if symbols and sym not in symbols:
                        continue
                    try:
                        ts_ns = int(model.get("time") or (env.receive_time_utc_ns // 1_000_000)) * 1_000_000
                        if not _in_window(ts_ns, start_ns, end_ns):
                            continue
                        row = {
                            "metric_type": "open_interest",
                            "symbol": sym,
                            "event_time_utc_ns": str(ts_ns),
                            "receive_time_utc_ns": str(env.receive_time_utc_ns),
                            "open_interest": str(model.get("openInterest")),
                            "source": "recorder",
                            "source_chunk_id": chunk.chunk_id,
                        }
                    except (ValueError, TypeError):
                        continue
                    writer.write(row)
                    total_rows += 1
                    if len(preview_rows) < limit:
                        preview_rows.append(row)
                elif src_stream in {
                    "open_interest_statistics_5m",
                    "top_long_short_account_ratio_5m",
                    "top_long_short_position_ratio_5m",
                    "global_long_short_ratio_5m",
                    "taker_buy_sell_volume_5m",
                } and isinstance(model, list):
                    if target_metric not in ("all", src_stream):
                        continue
                    if scope_sym and scope_sym != "__GLOBAL__":
                        observed_symbols.add(scope_sym)
                    if symbols and scope_sym not in symbols:
                        continue
                    pending_metric_rows: list[dict[str, Any]] = []
                    for item in model:
                        if not isinstance(item, dict):
                            continue
                        try:
                            ts_ns = int(item.get("timestamp") or (env.receive_time_utc_ns // 1_000_000)) * 1_000_000
                        except (ValueError, TypeError):
                            continue
                        if not _in_window(ts_ns, start_ns, end_ns):
                            continue
                        sym = str(item.get("symbol") or scope_sym).upper()
                        observed_symbols.add(sym)
                        pending_metric_rows.append({
                            "metric_type": src_stream,
                            "symbol": sym,
                            "event_time_utc_ns": str(ts_ns),
                            "receive_time_utc_ns": str(env.receive_time_utc_ns),
                            "values": item,
                            "source": "recorder",
                            "source_chunk_id": chunk.chunk_id,
                        })
                    for row in pending_metric_rows:
                        writer.write(row)
                        total_rows += 1
                        if len(preview_rows) < limit:
                            preview_rows.append(row)

        written_file = writer.close_and_commit()

    return {
        "operation": "query_derivatives_metrics",
        "metric": raw_metric or "all",
        "contract_specs": contract_specs,
        "observed_symbols": sorted(observed_symbols),
        "total_rows": total_rows,
        "rows": preview_rows,
        "output_file": written_file,
    }


def dispatch(req: dict[str, Any]) -> dict[str, Any]:
    op = req.get("operation")
    if op == "query_orderbook":
        return _run_query_orderbook(req)
    native_lib: _NativeL2Lib | None = None
    try:
        native_lib = _get_native_l2_lib(req)
    except Exception:
        native_lib = None
    with _fast_canonical_cbor_context(native_lib):
        if op == "inspect_overview":
            return _run_inspect_overview(req)
        if op == "inspect_orderbook_snapshots":
            return _run_inspect_orderbook_snapshots(req)
        if op == "query_klines":
            return _run_query_klines(req)
        if op == "query_trades_and_liquidations":
            return _run_query_trades_and_liquidations(req)
        if op == "query_derivatives_metrics":
            return _run_query_derivatives_metrics(req)
    raise ValueError(f"unsupported worker operation: {op!r}")


def main() -> int:
    raw = sys.stdin.read()
    if not raw.strip():
        print(json.dumps({"error": "empty worker request"}))
        return 1
    try:
        req = json.loads(raw)
        res = dispatch(req)
        print(json.dumps(res, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(json.dumps({"error": str(exc)}))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
