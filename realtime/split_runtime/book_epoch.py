"""Constant-size volatile owner fence; counters are lifecycle identities only.

The host boot ID and monotonic start serial fence abandoned owner instances.
They never classify market time or replace a quote's source timestamp.
"""


class BookEpochFence:
    def __init__(self):
        self.host=None;self.serial=0;self.producer=None
        self.resets=self.rejected=0

    def observe(self,epoch,producer):
        if epoch is None:
            if not self.serial:return 'UNCHANGED'  # rolling upgrade before first new owner
            self.rejected+=1;return 'REJECTED'
        try:
            host,number=epoch.rsplit(':',1);serial=int(number)
            if not host or len(host)>64 or str(serial)!=number or not 0<serial<2**64:raise ValueError
        except (ValueError,TypeError,AttributeError):
            self.rejected+=1;return 'REJECTED'
        if self.serial and (host!=self.host or serial<self.serial
                or serial==self.serial and producer!=self.producer):
            self.rejected+=1;return 'REJECTED'
        if serial==self.serial:return 'UNCHANGED'
        self.host,self.serial,self.producer=host,serial,producer;self.resets+=1
        return 'RESET'

    def metrics(self):
        return dict(epoch=None if self.host is None else self.host+':'+str(self.serial),
            resets=self.resets,rejected_old_or_invalid=self.rejected,scope='owner_lifecycle_only; no_market_clock_comparison')
