import copy
import unittest
from probe_hikyuu_detail_isolated import fixtures, scratch_ports, signature, verify_client, query_window, WORKER


def client_rows():
    rows=[]
    for market,code,price in [('SH','600030',11.44),('SH','000001',11.44),
                              ('SH','510300',1.144),('SZ','160105',1.144)]:
        for mode in ('date','index'):
            for i in range(3):
                rows.append(dict(market=market,code=code,table='timeline',mode=mode,
                    date=f'2026-10-23 10:0{i}:00',price=price,vol=float(i+1),direct=None))
            for vol in [*range(1,22),7]:
                rows.append(dict(market=market,code=code,table='transdata',mode=mode,
                    date='2026-10-23 10:00:00',price=price,vol=float(vol),direct=8))
    return rows


class IsolatedChecks(unittest.TestCase):
    def test_multiset_preserved_without_promising_tie_order(self):
        self.assertEqual(verify_client(list(reversed(client_rows())))['client_rows'],200)
        self.assertFalse(verify_client(client_rows())['within_minute_order_guaranteed'])

    def test_dropped_duplicate_and_wrong_scaling_rejected(self):
        rows=client_rows()
        with self.assertRaises(ValueError): verify_client(rows[:-1])
        for r in rows:
            if r['code']=='510300': r['price']/=10
        with self.assertRaises(ValueError): verify_client(rows)

    def test_fake_seconds_or_direction_change_rejected(self):
        for field,value in [('date','2026-10-23 10:00:02'),('direct',2)]:
            rows=client_rows()
            rows[3][field]=value
            with self.assertRaises(ValueError): verify_client(rows)

    def test_fixture_contains_exact_duplicate(self):
        values=fixtures()
        self.assertEqual(len(values['transdata']),88)
        self.assertEqual(sum(n-1 for n in signature(values['transdata']).values()),4)

    def test_loopback_and_nonproduction_port_guards(self):
        ports={'8123/tcp':[dict(HostIp='127.0.0.1',HostPort='32111')],
               '9000/tcp':[dict(HostIp='127.0.0.1',HostPort='32112')]}
        self.assertEqual(scratch_ports(ports),(32111,32112))
        for field,value in [('HostIp','0.0.0.0'),('HostPort','9000'),('HostPort','32111')]:
            bad=copy.deepcopy(ports)
            bad['9000/tcp'][0][field]=value
            with self.assertRaises(ValueError): scratch_ports(bad)

    def test_embedded_client_syntax(self):
        compile(WORKER,'isolated_client','exec')

    def test_query_window_keeps_prior_default_and_rejects_other_days(self):
        self.assertEqual(query_window(None),(202610230000,202610240000))
        self.assertEqual(query_window({'query_start':202610260000,'query_end':202610270000}),(202610260000,202610270000))
        self.assertEqual(query_window({'query_start':202610270000,'query_end':202610280000}),(202610270000,202610280000))
        with self.assertRaises(ValueError): query_window({'query_start':202610250000,'query_end':202610270000})


if __name__=='__main__':
    unittest.main()
