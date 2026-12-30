#!/usr/bin/env python3
"""Independent read-only closed USD-M candle probe; stdlib, no secrets/trading."""
import collections, datetime, decimal, hashlib, json, os, socket, subprocess, sys, threading, time, urllib.error, urllib.parse, urllib.request, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
SYMS=('BTCUSDT','ETHUSDT','SOLUSDT')
INTERVALS={'1h':(3600000,6),'1d':(86400000,2)}
ENDPOINT='https://fapi.binance.com/fapi/v1/klines'
BOOT=str(uuid.uuid4())
START=time.time()
LOCK=threading.Lock()
ROWS=collections.deque(maxlen=72)
BLOCKED=False
FIRST=None
class NoRedirect(urllib.request.HTTPRedirectHandler):
 def redirect_request(self,*args,**kwargs): return None
OPENER=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
def utc(ts): return datetime.datetime.fromtimestamp(ts,datetime.timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')
def next_due(now):
 due=int(now//3600)*3600+65
 return due if due>now else due+3600
def boundary(due,iv):
 step=INTERVALS[iv][0]
 return (int(due*1000)//step)*step
def timing(due,finish):
 return (0<=finish-due<=450,0<=finish-(due-65)<=600)
def validate(rows,bound,step,n):
 if not isinstance(rows,list) or len(rows)!=n: raise ValueError('count')
 for i,r in enumerate(rows):
  expected=bound-(n-i)*step
  if not isinstance(r,list) or len(r)<7 or type(r[0]) is not int or type(r[6]) is not int or r[0]!=expected or r[6]!=expected+step-1: raise ValueError('timestamp')
  try: o,h,l,c,v=(decimal.Decimal(x) for x in r[1:6])
  except (decimal.InvalidOperation,TypeError,ValueError): raise ValueError('number') from None
  if not all(x.is_finite() for x in (o,h,l,c,v)) or min(o,h,l,c)<=0 or v<0 or l>min(o,c) or h<max(o,c): raise ValueError('ohlcv')
 return bound, hashlib.sha256(json.dumps(rows,separators=(',',':')).encode()).hexdigest()
def fetch(sym,iv,b,n):
 step,_=INTERVALS[iv]
 params={'symbol':sym,'interval':iv,'limit':n,'startTime':b-n*step,'endTime':b-1}
 url=ENDPOINT+'?'+urllib.parse.urlencode(params)
 begin=time.time(); mono=time.monotonic()
 attempts=[]
 for attempt in range(2):
  code=None
  try:
   request=urllib.request.Request(url,headers={'Accept':'application/json','User-Agent':'closed-candle-probe/1.0'})
   with OPENER.open(request,timeout=8) as response:
    code=response.status
    body=response.read(65537)
   if code!=200: raise ValueError('http')
   if len(body)>65536: raise ValueError('oversize')
   rows=json.loads(body)
   closed,sha=validate(rows,b,step,n)
   status='ok'
  except urllib.error.HTTPError as ex:
   code=ex.code
   status='http_'+str(code)
  except urllib.error.URLError as ex:
   status='dns_error' if isinstance(ex.reason,socket.gaierror) else 'network_error'
  except (TimeoutError,OSError): status='network_error'
  except (ValueError,TypeError,decimal.InvalidOperation): status='invalid_payload'
  attempts.append({'status':status,'http_status':code})
  if attempt==0 and (status in ('network_error','dns_error') or (code is not None and 500<=code<=599)):
   time.sleep(1)
   continue
  break
 result={'status':status,'http_status':code,'attempts':attempts,'started_utc':utc(begin),'finished_utc':utc(time.time()),'elapsed_s':round(time.monotonic()-mono,3),'requested_end_ms':b-1}
 if status=='ok':
  result.update(count=n,latest_closed_boundary_ms=closed,sha256=sha)
 return result
def worker(due,fetcher=fetch):
 results=[]
 blocked=False
 for sym in SYMS:
  for iv,(_,n) in INTERVALS.items():
   b=boundary(due,iv)
   if blocked: r={'status':'blocked_after_451'}
   else:
    r=fetcher(sym,iv,b,n)
    if r['status']=='http_451': blocked=True
   results.append(dict(r,symbol=sym,interval=iv,expected_latest_closed_boundary_ms=b))
 return results
def round_once(due):
 global BLOCKED
 start=time.time(); mono=time.monotonic()
 lag=start-due
 if BLOCKED: results=[]; outcome='blocked_after_451'
 elif lag<0 or lag>450: results=[]; outcome='missed:late_start'
 elif lag>=450: results=[]; outcome='missed:no_budget'
 else:
  try:
   p=subprocess.run([sys.executable,__file__,'--worker',str(due)],capture_output=True,text=True,timeout=min(150,450-lag),check=True)
   results=json.loads(p.stdout)
   BLOCKED=any(r['status']=='http_451' for r in results)
   outcome='ok' if len(results)==6 and all(r['status']=='ok' for r in results) else 'provider_or_data_error'
  except subprocess.TimeoutExpired: results=[]; outcome='worker_timeout'
  except (subprocess.CalledProcessError,ValueError,OSError): results=[]; outcome='worker_error'
 finish=time.time()
 completion,fresh=timing(due,finish)
 elapsed=time.monotonic()-mono
 clock_consistent=abs((finish-start)-elapsed)<=2
 return {'boot_id':BOOT,'scheduled_utc':utc(due),'started_utc':utc(start),'finished_utc':utc(finish),'bar_close_utc':utc(due-65),'start_delay_s':round(lag,3),'completion_delay_s':round(finish-due,3),'data_availability_delay_from_hour_close_s':round(finish-(due-65),3),'monotonic_elapsed_s':round(elapsed,3),'clock_consistent':clock_consistent,'within_450s':completion,'within_600s_from_hour_close':fresh,'all_six_valid':outcome=='ok','accepted':outcome=='ok' and completion and fresh and clock_consistent,'outcome':outcome,'results':results}
def scheduler():
 global FIRST
 target=next_due(time.time())
 FIRST=target
 for i in range(24):
  due=target+i*3600
  while time.time()<due: time.sleep(min(1,max(0,due-time.time())))
  # Wake-late entries are explicit missed rows only, no data collection.
  row=round_once(due)
  with LOCK: ROWS.append(row)
  print(json.dumps(row,separators=(',',':')),flush=True)
class Handler(BaseHTTPRequestHandler):
 def log_message(self,*args): pass
 def do_GET(self):
  path=self.path.split('?')[0]
  with LOCK:
   if path in ('/','/health'):
    obj={'status':'ok','boot_id':BOOT,'started_utc':utc(START),'first_due_utc':utc(FIRST) if FIRST else None,'completed_rows':len(ROWS),'blocked_451':BLOCKED,'scope':'read-only Binance candles; no funding/order execution'}
   elif path=='/hourly': obj={'boot_id':BOOT,'count':len(ROWS),'ticks':list(ROWS)}
   else: obj=None
  body=json.dumps(obj if obj is not None else {'status':'not_found'}).encode()
  self.send_response(200 if obj is not None else 404);self.send_header('Content-Type','application/json');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
def main():
 if len(sys.argv)==3 and sys.argv[1]=='--worker':
  print(json.dumps(worker(float(sys.argv[2]))));return
 threading.Thread(target=scheduler,daemon=True).start()
 ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','8080'))),Handler).serve_forever()
if __name__=='__main__': main()
