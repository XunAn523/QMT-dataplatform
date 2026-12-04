"""Storage-independent L1 errors, loss identity and auction checkpoint rules."""
from dataclasses import dataclass
from hashlib import sha256
import json


class MinuteWalError(RuntimeError):pass


class MinuteWalBatchError(MinuteWalError):
    def __init__(self,committed_prefix):
        super().__init__('WAL ready batch stopped after a durable prefix')
        self.committed_prefix=tuple(committed_prefix)


@dataclass(frozen=True,slots=True)
class WalLoss:
    symbol:str
    minute:int
    first_sequence:int
    last_sequence:int
    count:int
    reason:str
    phase:str='PLANNED'


class LossSpoolError(RuntimeError):pass


@dataclass(frozen=True,slots=True)
class LossIncident:
    incident_id:str
    recorded_at_utc_ns:int
    loss:WalLoss
    state:str


def validate_auction(builder,session,generation,symbols,old_builder,previous):
    from .opening_auction import OpeningAuction
    if not isinstance(builder,OpeningAuction):raise MinuteWalError('invalid auction accumulator')
    document=builder.checkpoint()
    for key in ('zero_counter_anchor','latest_zero_counter'):
        anchor=document.get(key)
        if anchor is not None and anchor['source_session_id']!=session:
            raise MinuteWalError('auction zero-counter source session mismatch')
    validated=OpeningAuction.from_checkpoint(document)
    if validated.symbol not in symbols or validated.generation!=generation:
        raise MinuteWalError('auction checkpoint source identity mismatch')
    payload=json.dumps(document,sort_keys=True,separators=(',',':'),ensure_ascii=True)
    if len(payload.encode())>65536:raise MinuteWalError('auction checkpoint exceeds its bound')
    sequence=0 if document['last'] is None else document['last']['sequence']
    if previous is not None:
        previous=old_builder.checkpoint()
        if previous['schema']!=document['schema']:
            raise MinuteWalError('auction checkpoint policy cannot change within an epoch')
        mutable={'reasons'}
        if document['schema'] in ('l1-auction-observed-state.v1','l1-auction-observed-state.v2','l1-auction-observed-state.v3'):
            mutable.update(('explicit_gap','zero_counter_anchor','latest_zero_counter','price_reference'))
            if (any(previous[k] and not document[k] for k in ('explicit_gap','sequence_gap','counter_inconsistent'))
                    or document['trade_count']<previous['trade_count']
                    or previous['observed_zero'] is not None and previous['observed_zero']!=document['observed_zero']
                    or previous['trade_count'] and (validated._traded_high<old_builder._traded_high or validated._traded_low>old_builder._traded_low)):
                raise MinuteWalError('observed auction proof regression')
            anchor=previous.get('zero_counter_anchor')
            if anchor is not None and anchor!=document.get('zero_counter_anchor'):
                raise MinuteWalError('auction zero-counter proof regression')
            latest=previous.get('latest_zero_counter');current=document.get('latest_zero_counter')
            if latest is not None and (current is None or current['sequence']<latest['sequence']
                    or current['sequence']==latest['sequence'] and current!=latest):
                raise MinuteWalError('auction latest zero-counter proof regression')
            ref=previous.get('price_reference');current=document.get('price_reference')
            if ref is not None and (current is None or (current['event_time_ns'],current['sequence'])<(ref['event_time_ns'],ref['sequence'])
                    or current['sequence']==ref['sequence'] and current!=ref):
                raise MinuteWalError('auction price reference regression')
        old_seq=0 if previous['last'] is None else previous['last']['sequence']
        immutable=('symbol','generation','trading_date','start_ns','end_ns','unit_contract','baseline_volume','baseline_amount')
        if (any(previous[k]!=document[k] for k in immutable) or sequence<old_seq
                or not set(previous['reasons']).issubset(document['reasons'])
                or sequence==old_seq and any(previous[k]!=document[k] for k in document if k not in mutable)
                or sequence>old_seq and document['event_count']<=previous['event_count']
                or old_seq>0 and (previous['first']!=document['first'] or validated._high<old_builder._high or validated._low>old_builder._low)):
            raise MinuteWalError('auction checkpoint regression or conflict')
    return sequence,payload,sha256(payload.encode()).hexdigest()
