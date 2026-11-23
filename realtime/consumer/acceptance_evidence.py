"""Bounded consumer-side evidence. Never imported by source or original WS.

Quality durations describe observed segments, not guaranteed feed availability.
An observation gap cannot be certified COMPLETE by extrapolating the last frame.
"""
from collections import Counter


class AcceptanceEvidence:
    def __init__(self, *, started_ns: int, max_keys: int = 4096, max_evidence: int = 1024):
        if min(started_ns, max_keys, max_evidence) <= 0:
            raise ValueError("positive evidence bounds required")
        self.started_ns = started_ns
        self.max_keys, self.max_evidence = max_keys, max_evidence
        self.counts = Counter()
        self.sequences = {}
        self.quality = {}
        self.open_partial = {}
        self.segments = []
        self.gaps = []
        self.complete = True

    def _append(self, target, value):
        if len(target) < self.max_evidence:
            target.append(value)
        else:
            self.complete = False

    def observe(self, event, *, observed_ns):
        kind = event.get("event_type", "")
        payload = event.get("payload", {})
        if kind.startswith("control."):
            category = "control"
        elif kind in {"raw.gap", "bar.gap", "bar.quarantined"}:
            category = "quarantine" if kind == "bar.quarantined" else "gap"
            if category == "gap":
                # Bounded evidence fields; no raw payload or credentials.
                self._append(self.gaps, dict(event_type=kind, event_id=event.get("event_id"),
                    source_id=event.get("source_id"), observed_ns=observed_ns,
                    published_at_utc_ns=event.get("published_at_utc_ns"),
                    payload={k: payload[k] for k in ("symbol", "period", "source_generation",
                        "reason", "gap_reason", "gap_sequence_start", "gap_sequence_end",
                        "sequence_start", "sequence_end", "bar_label_ns") if k in payload}))
        elif kind not in {"raw.frame", "l2.book", "bar.update", "bar.revision", "bar.final"}:
            category = "unknown"
        else:
            category = self._business(event, observed_ns)
        self.counts[category] += 1
        return category

    def _business(self, event, observed_ns):
        p = event["payload"]
        kind = event["event_type"]
        stamp = p.get("received_at_utc_ns", event.get("published_at_utc_ns"))
        if not isinstance(stamp, int) or stamp <= 0:
            return "unverified_time"
        if stamp < self.started_ns:
            return "cached"
        generation = p.get("source_generation")
        if not isinstance(generation, int) or isinstance(generation, bool) or generation <= 0:
            return "unverified_identity"
        source_id = event.get("source_id", p.get("source_id"))
        if not isinstance(source_id, str) or not source_id:
            return "unverified_identity"
        if p.get("source_id", source_id) != source_id:
            return "unverified_identity"
        key = (source_id, p.get("symbol"), generation,
               "bars" if kind.startswith("bar.") else kind,
               p.get("feed_kind") if kind == "raw.frame" else p.get("period"))
        sequence = p.get("lineage_current_generation_sequence_end") if kind.startswith("bar.") else p.get("source_sequence")
        if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence <= 0:
            return "unverified_sequence"
        if key not in self.sequences and len(self.sequences) >= self.max_keys:
            self.complete = False
            return "capacity_exhausted"
        previous = self.sequences.get(key)
        self.sequences[key] = max(previous or 0, sequence)
        if kind == "l2.book":
            self._book(event, observed_ns)
        if previous is None:
            return "baseline"
        # Bar FINAL/revision without new input is useful state, not new market data.
        return "live" if sequence > previous else "duplicate_or_stale"

    def _book(self, event, now):
        p = event["payload"]
        group = (event.get("source_id", p.get("source_id")), p.get("symbol"), p.get("source_generation"),
                 p.get("trigger_feed"), p.get("market_phase"))
        if group not in self.quality:
            if len(self.quality) >= self.max_keys:
                self.complete = False
                return
            self.quality[group] = Counter()
        counts = self.quality[group]
        counts["frame_count"] += 1
        quality = p.get("quality")
        counts[{"COMPLETE": "complete_count", "PARTIAL": "partial_count"}.get(quality, "unknown_count")] += 1
        for reason in set(p.get("quality_reasons", [])):
            if "reason:" + reason not in counts and len(counts) >= 128:
                self.complete = False
                continue
            counts["reason:" + reason] += 1
        # Segments follow a book, not a trigger feed: changing trigger does not
        # fabricate a new independent partial incident.
        identity = group[:3]
        segment = self.open_partial.get(identity)
        if quality == "PARTIAL":
            if segment is None:
                segment = dict(identity=identity, started_ns=now, last_observed_ns=now,
                               right_censored=True, observed_span_ns=0)
                self.open_partial[identity] = segment
            segment["last_observed_ns"] = now
            segment["observed_span_ns"] = now - segment["started_ns"]
        elif segment is not None:
            del self.open_partial[identity]
            segment.update(ended_ns=now, right_censored=quality != "COMPLETE",
                           observed_span_ns=now-segment["started_ns"],
                           ending_quality=quality, recovery_trigger_feed=p.get("trigger_feed"))
            self._append(self.segments, segment)

    def report(self, ended_ns):
        quality = []
        for key, counts in self.quality.items():
            quality.append(dict(source_id=key[0], symbol=key[1], generation=key[2],
                trigger_feed=key[3], market_phase=key[4], frame_count=counts["frame_count"],
                complete_count=counts["complete_count"], partial_count=counts["partial_count"],
                unknown_count=counts["unknown_count"],
                complete_frame_ratio=counts["complete_count"]/counts["frame_count"],
                reasons={k[7:]: v for k,v in counts.items() if k.startswith("reason:")}))
        return dict(started_ns=self.started_ns, ended_ns=ended_ns,
            live_count=self.counts["live"], classifications=dict(self.counts),
            evidence_complete=self.complete, gap_evidence=list(self.gaps), l2_quality=quality,
            partial_segments=[dict(x) for x in self.segments + list(self.open_partial.values())],
            recovery_integrity="UNVERIFIED", external_consistency="UNVERIFIED")
