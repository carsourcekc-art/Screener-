"""Private GitHub Actions OIDC Drive delivery gateway (draft)."""
import hashlib,json,os,re,time
from pathlib import Path
from urllib.parse import urlparse
import requests

AUD="screener-drive:1388342834"
GROUPS=("Nano_Mid","Large_Mega","Unresolved")
SUP={"news.json","news_coverage.json","regular_closes.json","run.json","run_history.json"}
CHUNK=8*1024*1024

def sha(path):
    h=hashlib.sha256()
    with open(path,"rb") as f:
        for b in iter(lambda:f.read(1024*1024),b""): h.update(b)
    return h.hexdigest()

def validate_bundle(bundle):
    bundle=Path(bundle)
    m=json.loads((bundle/"manifest.json").read_text())
    month=m["month"]
    if not re.fullmatch(r"20\d\d_(?:0[1-9]|1[0-2])",month) or set(m["files"])!=set(GROUPS):
        raise RuntimeError("Invalid monthly manifest.")
    checks={f"{month}_{g}.{e}":m["files"][g][e+"_sha256"] for g in GROUPS for e in ("csv","parquet")}
    extras=m.get("supplemental",{})
    if set(extras)-SUP:raise RuntimeError("Unexpected supplement.")
    checks.update(extras)
    revision=sha(bundle/"manifest.json");checks["manifest.json"]=revision
    if {x.name for x in bundle.iterdir()}!=set(checks):raise RuntimeError("Unexpected bundle contents.")
    specs=[]
    for name,checksum in checks.items():
        file=bundle/name
        if not file.is_file() or file.is_symlink() or sha(file)!=checksum or not file.stat().st_size:
            raise RuntimeError("Bundle checksum or file check failed.")
        specs.append((file,dict(name=name,sha=checksum,size=file.stat().st_size)))
    return month,revision,specs

class Gateway:
    def __init__(self,url):
        u=urlparse(url)
        if u.scheme!="https" or u.hostname!="script.google.com" or not re.fullmatch(r"/macros/s/[A-Za-z0-9_-]+/exec",u.path) or u.query or u.fragment:
            raise RuntimeError("Invalid Apps Script endpoint.")
        self.url=url
        self.token=None
        self.token_at=0
        self.http=requests.Session()
    def oidc(self):
        if self.token and time.monotonic()-self.token_at<120:return self.token
        u=os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"]
        p=urlparse(u)
        if p.scheme!="https" or not p.hostname or not (p.hostname.endswith(".actions.githubusercontent.com") or p.hostname.endswith(".actions.githubusercontent.com.") or p.hostname=="token.actions.githubusercontent.com"):
            raise RuntimeError("Invalid GitHub OIDC endpoint.")
        try:
            r=self.http.get(u,params={"audience":AUD},headers={"Authorization":"Bearer "+os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"]},timeout=30,allow_redirects=False)
            if r.status_code!=200:raise RuntimeError("OIDC token retrieval failed.")
            t=r.json()["value"]
            if not isinstance(t,str) or not 0<len(t)<12000:raise RuntimeError("Invalid token response.")
        except (requests.RequestException,ValueError,KeyError):
            raise RuntimeError("OIDC token retrieval failed.") from None
        self.token=t;self.token_at=time.monotonic();return t
    def control(self,op,**fields):
        try:
            r=self.http.post(self.url,json={"token":self.oidc(),"op":op,**fields},timeout=200,allow_redirects=False)
            if r.status_code in (301,302,303):
                u=r.headers.get("Location","");p=urlparse(u)
                if p.scheme!="https" or p.hostname!="script.googleusercontent.com":raise RuntimeError("Unexpected Apps Script redirect.")
                r=self.http.get(u,timeout=60,allow_redirects=False)
            if r.status_code!=200:raise RuntimeError("Drive control request failed.")
            a=r.json()
            if not a.get("ok"):raise RuntimeError("Drive operation rejected or unavailable.")
            return a
        except (requests.RequestException,ValueError):
            raise RuntimeError("Drive control request failed.") from None
    def upload(self,url,path):
        u=urlparse(url)
        if u.scheme!="https" or u.hostname!="www.googleapis.com" or not u.path.startswith("/upload/drive/v3/files") or "upload_id=" not in u.query or u.fragment:
            raise RuntimeError("Untrusted resumable upload endpoint.")
        n=path.stat().st_size
        start=0; failures=0
        with path.open("rb") as f:
            while start<n:
                f.seek(start);chunk=f.read(min(CHUNK,n-start))
                try:
                    req=self.http.put(url,data=chunk,headers={"Content-Range":f"bytes {start}-{start+len(chunk)-1}/{n}","Content-Length":str(len(chunk))},timeout=120,allow_redirects=False)
                except requests.RequestException:req=None
                if req is not None and req.status_code in (200,201):return
                if req is None or req.status_code in (429,500,502,503,504):
                    failures+=1
                    if failures>5:raise RuntimeError("Resumable upload retry limit reached.")
                    time.sleep(min(60,2**failures))
                    try:req=self.http.put(url,data=b"",headers={"Content-Range":f"bytes */{n}","Content-Length":"0"},timeout=60,allow_redirects=False)
                    except requests.RequestException:continue
                    if req.status_code in (200,201):return
                if req.status_code==308:
                    v=req.headers.get("Range")
                    if not v:start=0
                    else:
                        m=re.fullmatch(r"bytes=0-(\d+)",v)
                        if not m:raise RuntimeError("Invalid resumable upload offset.")
                        next_start=int(m[1])+1
                        if next_start<=start:
                            failures+=1
                            if failures>5:raise RuntimeError("Upload stalled.")
                        else:failures=0
                        start=next_start
                    if start>=n:raise RuntimeError("Missing completion receipt.")
                    continue
                raise RuntimeError("Resumable upload failed.")
        raise RuntimeError("Missing completion receipt.")
    def save(self,month,revision,tier,path,meta):
        args={"month":month,"revision":revision,"tier":tier,**meta}
        for attempt in range(3):
            try:
                r=self.control("begin",**args)
                if not r.get("verified"):self.upload(r["session"],path)
                if not self.control("verify",**args).get("verified"):raise RuntimeError("Missing verified Drive receipt.")
                return
            except (RuntimeError,KeyError):
                if attempt==2:raise RuntimeError("Unable to verify Drive file "+meta["name"]) from None
                time.sleep(2**(attempt+1))

def publish(bundle,url):
    month,revision,specs=validate_bundle(bundle)
    g=Gateway(url)
    for path,meta in specs:g.save(month,revision,"revision",path,meta)
    for path,meta in specs:
        if path.name.endswith((".csv",".parquet")):g.save(month,revision,"visible",path,meta)
    c=g.control("commit",month=month,revision=revision)
    if not c.get("verified") or c.get("revision")!=revision:raise RuntimeError("Drive current pointer not verified.")
    return revision
