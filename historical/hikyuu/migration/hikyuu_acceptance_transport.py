"""Bounded retries and query attribution for read-only historical acceptance.

Never used for publication. A retried stream starts its digest from zero;
partial responses cannot contribute to an accepted fingerprint.
"""
import hashlib
import json
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from import_first_minute_day import MinuteDB


class AuditReadError(ValueError):
    pass


class ReadOnlyAuditDB(MinuteDB):
    progress = None

    def consume(self,sql,settings,reader,*,timeout=900):
        if not sql.startswith('SELECT '):
            raise ValueError('Acceptance permits only SELECT queries')
        settings=dict(settings,readonly=1)
        for attempt in range(1,4):
            query_id='hikyuu-extended-acceptance-'+uuid.uuid4().hex
            context=dict(query_id=query_id,attempt=attempt,
                         query_sha256=hashlib.sha256(sql.encode()).hexdigest(),query_prefix=sql[:350])
            if self.progress:
                self.progress(context)
            request=urllib.request.Request(self.auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(
                dict(settings,query_id=query_id)),data=sql.encode(),
                headers={'X-ClickHouse-User':self.auth['usr'],'X-ClickHouse-Key':self.auth['pwd']})
            try:
                with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=timeout) as response:
                    return reader(response)
            except (urllib.error.URLError,TimeoutError) as exc:
                if isinstance(exc,urllib.error.URLError) and not isinstance(exc,urllib.error.HTTPError) and not isinstance(exc.reason,TimeoutError):
                    raise
                status=exc.code if isinstance(exc,urllib.error.HTTPError) else None
                detail=exc.read(4096).decode(errors='replace') if status is not None else str(exc)
                if self.auth['pwd']:
                    detail=detail.replace(self.auth['pwd'],'[REDACTED]')
                context.update(http_status=status,error=detail[:900])
                if self.progress:
                    self.progress(context)
                if (status is not None and status not in (408,429,502,503,504)) or attempt==3:
                    raise AuditReadError(json.dumps(context,ensure_ascii=False)) from None
                time.sleep(attempt*2)

    def request(self,sql,*,write=False,query_id=None,target_scan=False,max_rows_to_read=None):
        if write or query_id is not None or not sql.startswith('SELECT '):
            raise ValueError('Acceptance permits only read-only SELECT queries')
        if max_rows_to_read is not None and (type(max_rows_to_read) is not int
                or not 10000000<max_rows_to_read<=50000000 or target_scan):
            raise ValueError('Invalid acceptance row limit')
        if target_scan:
            import re
            if not re.search(r'\bhku_data[.]min(?:5)?_k\b',sql):
                raise ValueError('Large read limit is reserved for minute target checks')
        settings=dict(max_threads=4,max_execution_time=600,max_memory_usage=8589934592,
            max_rows_to_read=3000000000 if target_scan else max_rows_to_read or 10000000,
            max_result_rows=20000,result_overflow_mode='throw',wait_end_of_query=1)
        return self.consume(sql+' FORMAT JSONEachRow',settings,lambda response:response.read().decode())

    def rowbinary_digest(self,sql,*,width=1,transform=None):
        def digest_response(response):
            digest,size,pending=hashlib.sha256(),0,b''
            for chunk in iter(lambda:response.read(1024*1024),b''):
                pending+=chunk
                length=len(pending)//width*width
                if length:
                    data=pending[:length]
                    data=transform(data) if transform else data
                    digest.update(data)
                    size+=len(data)
                    pending=pending[length:]
            if pending:
                raise ValueError('Incomplete RowBinary baseline response')
            return dict(bytes=size,sha256=digest.hexdigest())
        settings=dict(max_threads=4,max_execution_time=1800,max_memory_usage=8589934592,
            max_rows_to_read=3000000000,max_result_rows=0,max_result_bytes=0,wait_end_of_query=1)
        return self.consume(sql+' FORMAT RowBinary',settings,digest_response,timeout=1900)
