"""Two-minute bounded provenance; absent upstream evidence stays unknown."""
class MinuteDiagnostics:
    STAGES=('observed','wal_appended','wal_rejected_or_duplicate','built','no_bar','ch_confirmed')
    def __init__(self,symbols):
        self.symbols=frozenset(symbols);self.rows={};self.watermark=None;self.out_of_scope=0
    def advance(self,minute):
        self.watermark=max(self.watermark or minute,minute)
        self.rows={k:v for k,v in self.rows.items() if k[1]>=self.watermark-1}
    def note(self,symbol,minute,stage,**details):
        if stage not in self.STAGES:raise ValueError('unknown minute diagnostic stage')
        if symbol not in self.symbols or self.watermark is None or minute not in (self.watermark-1,self.watermark):
            self.out_of_scope+=1;return False
        key=symbol,minute
        if key not in self.rows:
            self.rows[key]=dict(symbol=symbol,minute=minute,**dict.fromkeys(self.STAGES,0))
        row=self.rows[key];row[stage]+=1
        for name in ('source_sequence','source_time_ns','admitted_at_ns','payload_sha256'):
            if name in details:
                row.setdefault('first_'+name,details[name]);row['last_'+name]=details[name]
        return True
    def snapshot(self):
        return dict(scope='LOCAL_BAR_INPUT_NOT_SDK_COVERAGE',out_of_scope=self.out_of_scope,
                    rows=[dict(v) for _,v in sorted(self.rows.items())])
