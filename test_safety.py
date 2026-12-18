import os
import tempfile
import unittest
from datetime import datetime
from zoneinfo import ZoneInfo

import app

class SafetyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        app.DB = os.path.join(self.tmp.name, 'test.sqlite3')
        app.init_db()

    def tearDown(self):
        self.tmp.cleanup()

    def add_position(self, side='LONG', entry=100.0):
        with app.db() as c:
            c.execute("INSERT INTO positions(symbol,side,qty,entry,opened_at,high_water,low_water,status,trail_active) VALUES(?,?,?,?,?,?,?,'OPEN',0)",
                      ('CFFEX.IC2703', side, 1, entry, datetime.now(app.TZ).isoformat(), entry, entry))

    def test_trailing_activation_persists_after_profit_falls_below_60(self):
        self.add_position('LONG', 100)
        now = datetime(2026, 12, 18, 13, 30, tzinfo=app.TZ)
        app.simulate({}, {}, {'price': 160, 'can_trade': False}, now)
        with app.db() as c:
            row = c.execute("SELECT trail_active,status FROM positions").fetchone()
            self.assertEqual(row['trail_active'], 1)
            self.assertEqual(row['status'], 'OPEN')
        app.simulate({}, {}, {'price': 130, 'can_trade': False}, now)
        with app.db() as c:
            row = c.execute("SELECT status,reason FROM positions").fetchone()
            self.assertEqual(row['status'], 'CLOSED')
            self.assertIn('移动止盈', row['reason'])

    def test_fixed_stop_40_points(self):
        self.add_position('LONG', 100)
        now = datetime(2026, 12, 18, 13, 30, tzinfo=app.TZ)
        app.simulate({}, {}, {'price': 60, 'can_trade': False}, now)
        with app.db() as c:
            row = c.execute("SELECT status,reason FROM positions").fetchone()
            self.assertEqual(row['status'], 'CLOSED')
            self.assertIn('固定止损40', row['reason'])

    def test_probability_lead_requirement(self):
        now = datetime(2026, 12, 18, 13, 30, tzinfo=app.TZ)
        m = {'state': {'holding_contract': {'symbol':'CFFEX.IC2703'}, 'price': {'current': 6300},
             'probability': {'direction':'down','down':56,'up':48,'range':-4},
             'scoring': {'conviction':'strong','computable_count':5},
             'multi_period_features': {p:{'ma':{'alignment':'bear','slope':{'ma20':{'strength':'down'}}},'macd':{'status':'bear'}} for p in ('60min','30min','5min')},
             'indicators': {'volume_ratio':{'value':1.2},'atr':{'pct':0.2},'rsi14':40},
             'volume': {'total':1000}}}
        d = app.assess(m, {'fresh':True,'age_seconds':1}, now)
        self.assertIn('主方向概率领先不足10个百分点', d['risk_flags'])
        self.assertFalse(d['can_trade'])

if __name__ == '__main__':
    unittest.main()
