"""QMT-free reconstruction of recorded callback batches for offline replay only."""

from __future__ import annotations

import hashlib
import importlib.util
import json
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Callable, Iterable, Literal, Mapping

from jsonschema import Draft202012Validator, FormatChecker

if TYPE_CHECKING:
    from realtime.poller_owner.raw_callback_port import RawCallbackPort


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
CONTRACT_ROOT = REPOSITORY_ROOT / "contracts" / "realtime"
LANE_ORDER = ("l1tick", "l2quote", "l2order", "l2transaction")
PacingMode = Literal["as-recorded", "burst", "peak"]
PARITY_CONFIG_KEYS = ("account_reference", "calendar_version", "subscriptions")


class ReplayValidationError(ValueError):
    """Raised when sealed replay evidence is incomplete, altered, or inconsistent."""


@dataclass(frozen=True)
class InboundCallbackRecord:
    """One validated raw record, retained verbatim for the future callback port."""

    lane: str
    record_index: int
    raw_frame: Mapping[str, Any]


@dataclass(frozen=True)
class InboundCallbackBatch:
    """A complete callback batch reconstructed from recorded callback evidence."""

    callback_seq: int
    generation: int
    trade_date: str
    subscription_config_hash: str
    recorded_at_mono_ns: int
    records: tuple[InboundCallbackRecord, ...]


@dataclass(frozen=True)
class ReplayEmission:
    """A replay batch and the delay that precedes it in the chosen pacing mode."""

    delay_before_ns: int
    batch: InboundCallbackBatch


def _load_contract_verifier() -> Any:
    verifier_path = REPOSITORY_ROOT / "scripts" / "verify" / "verify_raw_contract.py"
    spec = importlib.util.spec_from_file_location("data_platform_raw_contract_verifier", verifier_path)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load raw-contract verifier")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


RAW_CONTRACT_VERIFIER = _load_contract_verifier()


def _load_json(path: Path) -> Any:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def _load_schema(filename: str) -> dict[str, Any]:
    document = _load_json(CONTRACT_ROOT / filename)
    if not isinstance(document, dict):
        raise ReplayValidationError(f"schema is not an object: {filename}")
    Draft202012Validator.check_schema(document)
    return document


PARITY_VALIDATOR = Draft202012Validator(
    _load_schema("subscription_parity_manifest.v1.schema.json"),
    format_checker=FormatChecker(),
)
REPLAY_MANIFEST_VALIDATOR = Draft202012Validator(
    _load_schema("raw_replay_manifest.v2.schema.json"),
    format_checker=FormatChecker(),
)


def canonical_json_bytes(document: Mapping[str, Any]) -> bytes:
    return json.dumps(
        document,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def is_safe_relative_path(value: str) -> bool:
    candidate = Path(value)
    return not candidate.is_absolute() and ".." not in candidate.parts and "\\" not in value


def resolve_explicit_input(input_root: Path, relative_path: str) -> Path:
    if not is_safe_relative_path(relative_path):
        raise ReplayValidationError(f"unsafe replay relative path: {relative_path}")
    root = input_root.resolve()
    candidate = (root / relative_path).resolve()
    if not candidate.is_relative_to(root):
        raise ReplayValidationError(f"replay input escapes input root: {relative_path}")
    if not candidate.is_file():
        raise ReplayValidationError(f"explicit replay input is not a file: {relative_path}")
    return candidate


def subscription_config_hash(document: Mapping[str, Any]) -> str:
    scope = {key: document[key] for key in PARITY_CONFIG_KEYS}
    return hashlib.sha256(canonical_json_bytes(scope)).hexdigest()


def validate_subscription_parity_manifest(document: Any) -> list[str]:
    errors = sorted(PARITY_VALIDATOR.iter_errors(document), key=lambda error: list(error.absolute_path))
    results = [
        f"subscription parity at {'/'.join(map(str, error.absolute_path)) or '<root>'}: {error.message}"
        for error in errors
    ]
    if results or not isinstance(document, dict):
        return results
    lanes = [entry["lane"] for entry in document["subscriptions"]]
    if tuple(sorted(lanes)) != tuple(sorted(LANE_ORDER)) or len(lanes) != len(set(lanes)):
        results.append("subscription parity must contain exactly one subscription for each lane")
    actual_hash = subscription_config_hash(document)
    if actual_hash != document["subscription_config_hash"]:
        results.append("subscription_config_hash does not match canonical subscription scope")
    return results


def load_subscription_parity_manifest(path: Path) -> dict[str, Any]:
    document = _load_json(path)
    errors = validate_subscription_parity_manifest(document)
    if errors:
        raise ReplayValidationError("; ".join(errors))
    assert isinstance(document, dict)
    return document


def validate_replay_manifest(document: Any) -> list[str]:
    schema_errors = sorted(
        REPLAY_MANIFEST_VALIDATOR.iter_errors(document),
        key=lambda error: list(error.absolute_path),
    )
    errors = [
        f"replay manifest at {'/'.join(map(str, error.absolute_path)) or '<root>'}: {error.message}"
        for error in schema_errors
    ]
    if errors or not isinstance(document, dict):
        return errors
    return RAW_CONTRACT_VERIFIER.validate_raw_replay_manifest(document)


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line_number, raw_line in enumerate(handle, start=1):
            if not raw_line.strip():
                raise ReplayValidationError(f"blank JSONL record at {path.name}:{line_number}")
            try:
                document = json.loads(raw_line)
            except json.JSONDecodeError as error:
                raise ReplayValidationError(
                    f"invalid JSONL record at {path.name}:{line_number}: {error.msg}"
                ) from error
            if not isinstance(document, dict):
                raise ReplayValidationError(f"JSONL record is not an object at {path.name}:{line_number}")
            contract_errors = RAW_CONTRACT_VERIFIER.validate_document("raw_frame", document)
            if contract_errors:
                raise ReplayValidationError(
                    f"invalid RawFrame at {path.name}:{line_number}: {'; '.join(contract_errors)}"
                )
            records.append(document)
    if not records:
        raise ReplayValidationError(f"sealed replay input is empty: {path.name}")
    return records


def _subscription_by_lane(parity_manifest: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    return {entry["lane"]: entry for entry in parity_manifest["subscriptions"]}


def _validate_input_records(
    entry: Mapping[str, Any],
    records: list[dict[str, Any]],
    parity_manifest: Mapping[str, Any],
    trade_date: str,
) -> list[str]:
    errors: list[str] = []
    lane = entry["lane"]
    subscription = _subscription_by_lane(parity_manifest)[lane]
    expected_config_hash = parity_manifest["subscription_config_hash"]
    observed_order = [(record["callback_seq"], record["record_index"]) for record in records]
    if observed_order != sorted(observed_order):
        errors.append(f"{lane}: records are not in callback_seq/record_index order")
    if len(records) != entry["record_count"]:
        errors.append(f"{lane}: record_count does not match source records")
    for index, record in enumerate(records):
        prefix = f"{lane}[{index}]"
        if record["lane"] != lane:
            errors.append(f"{prefix}: lane does not match manifest entry")
        if record["generation"] != entry["generation"]:
            errors.append(f"{prefix}: generation does not match manifest entry")
        if record["trade_date"] != trade_date:
            errors.append(f"{prefix}: trade_date does not match replay manifest")
        if record["subscription_config_hash"] != expected_config_hash:
            errors.append(f"{prefix}: subscription_config_hash does not match parity manifest")
        if record["subscription_id"] != subscription["subscription_id"]:
            errors.append(f"{prefix}: subscription_id does not match parity manifest")
        if record["symbol"] not in subscription["symbols"]:
            errors.append(f"{prefix}: symbol is outside approved parity scope")
        if record["exchange"] not in subscription["markets"]:
            errors.append(f"{prefix}: exchange is outside approved parity scope")
    callback_sequences = [record["callback_seq"] for record in records]
    lane_sequences = [record["lane_seq"] for record in records]
    if min(callback_sequences) != entry["callback_seq_start"]:
        errors.append(f"{lane}: callback_seq_start does not match source records")
    if max(callback_sequences) != entry["callback_seq_end"]:
        errors.append(f"{lane}: callback_seq_end does not match source records")
    expected_lane_sequences = list(range(entry["lane_seq_start"], entry["lane_seq_end"] + 1))
    if lane_sequences != expected_lane_sequences:
        errors.append(f"{lane}: lane_seq must be contiguous and equal manifest range")
    return errors


def _validate_complete_callback_batches(records: Iterable[dict[str, Any]]) -> tuple[InboundCallbackBatch, ...]:
    grouped: dict[int, list[dict[str, Any]]] = {}
    for record in records:
        grouped.setdefault(record["callback_seq"], []).append(record)
    batches: list[InboundCallbackBatch] = []
    for callback_seq in sorted(grouped):
        group = sorted(grouped[callback_seq], key=lambda record: record["record_index"])
        batch_size = group[0]["callback_batch_size"]
        if any(record["callback_batch_size"] != batch_size for record in group):
            raise ReplayValidationError(f"callback {callback_seq}: inconsistent callback_batch_size")
        indexes = [record["record_index"] for record in group]
        if indexes != list(range(batch_size)):
            raise ReplayValidationError(f"callback {callback_seq}: incomplete callback evidence")
        generation = group[0]["generation"]
        trade_date = group[0]["trade_date"]
        config_hash = group[0]["subscription_config_hash"]
        if any(record["generation"] != generation for record in group):
            raise ReplayValidationError(f"callback {callback_seq}: mixed generation")
        if any(record["trade_date"] != trade_date for record in group):
            raise ReplayValidationError(f"callback {callback_seq}: mixed trade_date")
        if any(record["subscription_config_hash"] != config_hash for record in group):
            raise ReplayValidationError(f"callback {callback_seq}: mixed subscription_config_hash")
        frozen_records = tuple(
            InboundCallbackRecord(
                lane=record["lane"],
                record_index=record["record_index"],
                raw_frame=MappingProxyType(record),
            )
            for record in group
        )
        batches.append(
            InboundCallbackBatch(
                callback_seq=callback_seq,
                generation=generation,
                trade_date=trade_date,
                subscription_config_hash=config_hash,
                recorded_at_mono_ns=min(record["received_at_mono_ns"] for record in group),
                records=frozen_records,
            )
        )
    return tuple(batches)


class ReplayCallbackAdapter:
    """Reads only four manifest-listed sealed files and emits recorded callback batches."""

    def __init__(
        self,
        *,
        replay_manifest_path: Path,
        subscription_parity_manifest_path: Path,
        input_root: Path,
    ) -> None:
        replay_manifest = _load_json(replay_manifest_path)
        replay_errors = validate_replay_manifest(replay_manifest)
        if replay_errors:
            raise ReplayValidationError("; ".join(replay_errors))
        if not isinstance(replay_manifest, dict):
            raise ReplayValidationError("replay manifest is not an object")
        parity_manifest = load_subscription_parity_manifest(subscription_parity_manifest_path)
        actual_parity_file_hash = sha256_file(subscription_parity_manifest_path)
        if actual_parity_file_hash != replay_manifest["subscription_parity_manifest_sha256"]:
            raise ReplayValidationError("subscription parity manifest SHA-256 does not match replay manifest")
        if parity_manifest["subscription_config_hash"] != replay_manifest["subscription_config_hash"]:
            raise ReplayValidationError("subscription_config_hash does not match replay manifest")
        all_records: list[dict[str, Any]] = []
        for entry in replay_manifest["inputs"]:
            source_path = resolve_explicit_input(input_root, entry["relative_path"])
            actual_source_hash = sha256_file(source_path)
            if actual_source_hash != entry["source_file_sha256"]:
                raise ReplayValidationError(f"{entry['lane']}: source_file_sha256 does not match sealed input")
            records = _load_jsonl(source_path)
            input_errors = _validate_input_records(
                entry,
                records,
                parity_manifest,
                replay_manifest["trade_date"],
            )
            if input_errors:
                raise ReplayValidationError("; ".join(input_errors))
            all_records.extend(records)
        self.manifest = MappingProxyType(replay_manifest)
        self.parity_manifest = MappingProxyType(parity_manifest)
        self.batches = _validate_complete_callback_batches(all_records)

    def iter_emissions(
        self,
        pacing: PacingMode,
        *,
        peak_interval_ns: int = 1_000_000,
    ) -> Iterable[ReplayEmission]:
        if pacing not in {"as-recorded", "burst", "peak"}:
            raise ReplayValidationError(f"unsupported replay pacing: {pacing}")
        if peak_interval_ns <= 0:
            raise ReplayValidationError("peak_interval_ns must be positive")
        previous_timestamp: int | None = None
        for batch in self.batches:
            recorded_delay = (
                0
                if previous_timestamp is None
                else max(0, batch.recorded_at_mono_ns - previous_timestamp)
            )
            if pacing == "burst":
                delay_before_ns = 0
            elif pacing == "peak":
                delay_before_ns = min(recorded_delay, peak_interval_ns)
            else:
                delay_before_ns = recorded_delay
            yield ReplayEmission(delay_before_ns=delay_before_ns, batch=batch)
            previous_timestamp = batch.recorded_at_mono_ns

    def replay(
        self,
        emit: Callable[[InboundCallbackBatch], None],
        pacing: PacingMode,
        *,
        peak_interval_ns: int = 1_000_000,
    ) -> None:
        """Inject batches into a caller-owned test port; scheduling is intentionally external."""
        for emission in self.iter_emissions(pacing, peak_interval_ns=peak_interval_ns):
            emit(emission.batch)

    def replay_to(
        self,
        port: "RawCallbackPort",
        pacing: PacingMode,
        *,
        peak_interval_ns: int = 1_000_000,
    ) -> None:
        """Inject replay evidence through the same callback-port boundary reserved for production."""
        self.replay(
            port.accept_inbound_batch,
            pacing,
            peak_interval_ns=peak_interval_ns,
        )
