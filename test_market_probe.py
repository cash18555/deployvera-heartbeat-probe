from market_probe import *
import unittest, json
from decimal import Decimal
class ProbeTests(unittest.TestCase):
 def test_closed_exact(self):
  b=boundary(1760000465,'1h')
  r=[[b-3600000,'10','12','9','11','5',b-1]]
  self.assertEqual(validate(r,b,3600000,1)[0],b)
  for bad in [r+r, [[b,'10','12','9','11','5',b+3599999]],[[b-3600000,'10','12','9','13','5',b-1]], [[b-3600000,'NaN','12','9','11','5',b-1]]]:
   with self.assertRaises(ValueError): validate(bad,b,3600000,1)
 def test_deadlines(self):
  self.assertEqual(timing(3665,4115), (True,True))
  self.assertEqual(timing(3665,4116), (False,True))
  self.assertEqual(timing(3665,4201), (False,False))
 def test_future(self): self.assertEqual(next_due(3665),7265)
 def test_451(self):
  calls=[]
  def f(sym,iv,b,n): calls.append(sym); return {'status':'http_451'}
  ans=worker(1760000465,f)
  self.assertEqual(len(calls),1)
  self.assertEqual(len(ans),6)
  self.assertEqual(ans[-1]['status'],'blocked_after_451')
 def test_no_backfill(self): self.assertEqual(next_due(3700),7265)
if __name__=='__main__': unittest.main()
