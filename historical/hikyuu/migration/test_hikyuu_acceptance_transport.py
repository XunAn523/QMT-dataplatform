import hashlib
import io
import unittest
import urllib.error
import urllib.parse
from unittest.mock import Mock, patch

import hikyuu_acceptance_transport as task


class TransportTests(unittest.TestCase):
    def db(self):
        return task.ReadOnlyAuditDB(dict(url='http://localhost:8123',usr='test',pwd='SECRET'))

    def timeout(self):
        return urllib.error.HTTPError('http://localhost:8123',408,'Request Time-out',{},
                                      io.BytesIO(b'upstream timeout SECRET'))

    def test_readonly_http_408_retries_and_tags_each_request(self):
        progress=Mock()
        db=self.db()
        db.progress=progress
        opener=Mock(open=Mock(side_effect=[self.timeout(),io.BytesIO(b'{"rows":1}\n')]))
        with patch.object(task.urllib.request,'build_opener',return_value=opener),patch.object(task.time,'sleep'):
            self.assertEqual(db.rows('SELECT count() AS rows FROM hku_data.day_k'),[dict(rows=1)])
        requests=[call.args[0] for call in opener.open.call_args_list]
        settings=[urllib.parse.parse_qs(urllib.parse.urlsplit(r.full_url).query) for r in requests]
        self.assertTrue(all(s['readonly']==['1'] for s in settings))
        self.assertNotEqual(settings[0]['query_id'],settings[1]['query_id'])
        self.assertTrue(any(c.args[0].get('http_status')==408 for c in progress.call_args_list))

    def test_retry_is_bounded_and_error_contains_redacted_body_and_query_id(self):
        opener=Mock(open=Mock(side_effect=[self.timeout() for _ in range(3)]))
        with patch.object(task.urllib.request,'build_opener',return_value=opener),patch.object(task.time,'sleep'):
            with self.assertRaisesRegex(task.AuditReadError,'408') as result:
                self.db().rows('SELECT 1')
        self.assertEqual(opener.open.call_count,3)
        self.assertNotIn('SECRET',str(result.exception))
        self.assertIn('query_id',str(result.exception))

    def test_write_rejected_without_network_and_semantic_error_not_retried(self):
        with patch.object(task.urllib.request,'build_opener') as opener:
            for sql,kwargs in [('INSERT INTO hku_data.day_k SELECT 1',{}),('SELECT 1',dict(write=True))]:
                with self.assertRaises(ValueError):
                    self.db().request(sql,**kwargs)
            opener.assert_not_called()
        error=urllib.error.HTTPError('url',500,'failed',{},io.BytesIO(b'Code: 158. TOO_MANY_ROWS'))
        opener=Mock(open=Mock(side_effect=error))
        with patch.object(task.urllib.request,'build_opener',return_value=opener):
            with self.assertRaisesRegex(task.AuditReadError,'TOO_MANY_ROWS'):
                self.db().rows('SELECT 1')
        self.assertEqual(opener.open.call_count,1)

    def test_stream_retry_discards_partial_digest_and_keeps_exact_bytes(self):
        class Broken(io.BytesIO):
            def read(self,size=-1):
                if self.tell():
                    raise TimeoutError('read timed out')
                return super().read(2)
        opener=Mock(open=Mock(side_effect=[Broken(b'abcdef'),io.BytesIO(b'abcdef')]))
        with patch.object(task.urllib.request,'build_opener',return_value=opener),patch.object(task.time,'sleep'):
            self.assertEqual(self.db().rowbinary_digest('SELECT 1'),
                             dict(bytes=6,sha256=hashlib.sha256(b'abcdef').hexdigest()))

    def test_stream_filter_handles_chunks_and_rejects_truncation_without_retry(self):
        class Chunked(io.BytesIO):
            def read(self,size=-1):
                return super().read(3)
        opener=Mock(open=Mock(return_value=Chunked(b'aabbccdd')))
        with patch.object(task.urllib.request,'build_opener',return_value=opener):
            result=self.db().rowbinary_digest('SELECT 1',width=2,transform=lambda b:b.replace(b'bb',b''))
        self.assertEqual(result,dict(bytes=6,sha256=hashlib.sha256(b'aaccdd').hexdigest()))
        opener=Mock(open=Mock(return_value=io.BytesIO(b'odd')))
        with patch.object(task.urllib.request,'build_opener',return_value=opener):
            with self.assertRaisesRegex(ValueError,'Incomplete RowBinary'):
                self.db().rowbinary_digest('SELECT 1',width=2)
        self.assertEqual(opener.open.call_count,1)

    def test_url_wrapped_timeout_retries_but_other_url_errors_do_not(self):
        opener=Mock(open=Mock(side_effect=[urllib.error.URLError(TimeoutError('timed out')),io.BytesIO(b'[]')]))
        with patch.object(task.urllib.request,'build_opener',return_value=opener),patch.object(task.time,'sleep'):
            self.assertEqual(self.db().request('SELECT 1'),'[]')
        self.assertEqual(opener.open.call_count,2)
        opener=Mock(open=Mock(side_effect=urllib.error.URLError('connection refused')))
        with patch.object(task.urllib.request,'build_opener',return_value=opener):
            with self.assertRaises(urllib.error.URLError):
                self.db().rows('SELECT 1')
        self.assertEqual(opener.open.call_count,1)


if __name__=='__main__':
    unittest.main()
