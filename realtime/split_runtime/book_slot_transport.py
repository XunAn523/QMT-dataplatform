"""Opt-in derived-only latest slots; original ZeroMQ sockets stay unchanged."""
from realtime.split_runtime.gateway_ipc import L2BookSubscriber
from realtime.split_runtime.latest_book_slots import SlotWriter,SlotReader,SlotNotifications
from realtime.split_runtime.book_epoch import BookEpochFence
from realtime.split_runtime.book_ipc import decode_book
from realtime.runtime.zmq_live_bus import LiveMessage,ZmqLiveBusError
import json

ENV='DATA_PLATFORM_L2_BOOK_LATEST_SLOTS'

class LatestSlotPublisher:
    def __init__(self,output,symbols,*,test_root=None):
        self.output=output;self.symbols=tuple(symbols);self.writer=None;self.test_root=test_root
    def start_epoch(self,epoch):
        if self.writer is not None:self.writer.close();self.writer=None
        self.writer=SlotWriter(symbols=self.symbols,book_epoch=epoch,producer_boot_epoch=self.output.producer_boot_epoch,
            test_root=self.test_root,enable_notifications=True)
    def offer(self,symbol,sequence,wire):return self.writer.offer(symbol,sequence,wire.header,wire.body)
    def flush(self):
        if self.writer is not None:self.writer.flush()
    def descriptor(self):return self.writer.descriptor if self.writer is not None else None
    def metrics(self):return self.writer.metrics() if self.writer is not None else {}
    def close(self):
        if self.writer is not None:self.writer.close();self.writer=None

class LatestSlotSubscriber(L2BookSubscriber):
    def __init__(self,*args,symbols,test_root=None,**kwargs):
        super().__init__(*args,**kwargs)
        self._slot_symbols=tuple(symbols);self._slot_reader=None;self._slot_nonce=None;self._slot_fence=BookEpochFence()
        self._slot_notifications=None
        self._slot_test_root=test_root
        self._ignored_slot_descriptors=0
        try:
            self._slot_notifications=SlotNotifications(test_root=test_root)
            import zmq
            self._readiness_poller.register(self._slot_notifications.socket.fileno(),zmq.POLLIN)
        except BaseException:self.close();raise

    def _decode(self,frames,**kwargs):
        message=super()._decode(frames,**kwargs)
        if message is None:return None
        descriptor=message.payload.get('book_slots')
        if descriptor is not None:
            if (message.producer_replica_id!='split-l2' or message.payload.get('kind')!='status'
                or descriptor.get('book_epoch')!=message.payload.get('book_runtime_epoch')):
                raise ZmqLiveBusError('slot descriptor producer/epoch')
            self._attach(descriptor,message.producer_boot_epoch)
        return message

    def _attach(self,descriptor,producer):
        decision=self._slot_fence.observe(descriptor['book_epoch'],producer)
        if decision=='REJECTED':self._ignored_slot_descriptors+=1;return
        if descriptor['nonce']==self._slot_nonce:return
        try:
            reader=SlotReader(descriptor,symbols=self._slot_symbols,producer_boot_epoch=producer,
                claim=False,test_root=self._slot_test_root)
        except (FileNotFoundError,ProcessLookupError):
            self._ignored_slot_descriptors+=1;return  # No old mapping recovery; keep the current live attachment.
        old=self._slot_reader;self._slot_reader=reader
        self._slot_nonce=descriptor['nonce'];self.book_replay_cache.clear()
        if old is not None:old.close()

    def iter_poll(self,*,max_messages,timeout_ms=0):
        count=0
        for message in super().iter_poll(max_messages=max_messages,timeout_ms=timeout_ms):
            count+=1;yield message
        for body in self._slot_notifications.drain():
            descriptor=json.loads(body)
            self._attach(descriptor,descriptor['producer_boot_epoch'])
        if self._slot_reader is None or count>=max_messages:return
        reader=self._slot_reader;d=reader.descriptor
        for symbol,sequence,header,body,committed,received in reader.iter_read(limit=max_messages-count):
            message=LiveMessage(topic='split.l2',sequence=sequence,payload={},binary_header=header,binary_payload=body,
                producer_replica_id='split-l2',producer_boot_epoch=d['producer_boot_epoch'],received_mono_ns=received)
            ready=getattr(self,'_readiness_observed_ns',None);self._readiness_observed_ns=None
            value=decode_book(message,cache=self.book_replay_cache,readiness_observed_mono_ns=ready)
            if (value.payload['payload'].get('symbol')!=symbol
                    or value.payload['payload'].get('book_epoch')!=d['book_epoch']):raise ZmqLiveBusError('slot Book identity')
            yield value

    def slot_metrics(self):
        return dict(enabled=True,descriptor_nonce=self._slot_nonce,
            notifications_drained=self._slot_notifications.drained if self._slot_notifications else 0,
            ignored_dead_or_old_descriptors=self._ignored_slot_descriptors,
            reader=dict(self._slot_reader.stats) if self._slot_reader else {},
            receive_boundary='shared_slot_copy_return_before_book_decode',
            source_time_policy_unchanged=True,coalescing='per_symbol_not_raw_input_gap')

    def close(self):
        if getattr(self,'_slot_reader',None) is not None:self._slot_reader.close();self._slot_reader=None
        notice=getattr(self,'_slot_notifications',None)
        if notice is not None:
            if getattr(self,'_readiness_poller',None) is not None:self._readiness_poller.unregister(notice.socket.fileno())
            notice.close();self._slot_notifications=None
        super().close()
