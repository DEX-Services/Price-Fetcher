#!/usr/bin/env python3
"""Disposable Sydney-only source → actual publisher → TLS Redis → matcher reader."""
import base64, contextlib, hashlib, http.server, json, os, pathlib, socket, ssl, subprocess, sys, tempfile, threading, time, urllib.parse
MODE=os.environ
if MODE.get("BITDX_STANDING_SYDNEY_FIXTURE")!="1":
    raise SystemExit("refusing outside the gated isolated fixture")
BIN=pathlib.Path(os.environ["BITDX_STANDING_WRITER_BIN"]).resolve()
MATCH=pathlib.Path(os.environ["BITDX_STANDING_MATCHER_PROBE"]).resolve()
REDIS=pathlib.Path(os.environ["BITDX_STANDING_REDIS_BIN"]).resolve()
LIB=pathlib.Path(os.environ["BITDX_STANDING_REDIS_LIB"]).resolve()
assert all(p.is_file() and os.access(p,os.X_OK) for p in [BIN,MATCH,REDIS])
assert os.geteuid()!=0
D=b"BITDX_BI2X_STANDING_MARK_LEASE_V1\n"
HOST="fixture-sydney-bi2x-mark"
RELEASE="fixture-standing-bi2x"
KEY="v2mark:BI2X"
W="bitdx-v2-bi2x-writer"; R="bitdx-v2-bi2x-reader"
WP=hashlib.sha256(os.urandom(48)).hexdigest()
RP=hashlib.sha256(os.urandom(48)).hexdigest()
PROCS=[]
def now():return int(time.time()*1000)
def b64(b):return base64.b64encode(b).decode("ascii")
def compact(o):return json.dumps(o,separators=(",",":"),ensure_ascii=True).encode()
def sha(b):return hashlib.sha256(b).hexdigest()
def pathwrite(p,v):
    if isinstance(v,str):v=v.encode()
    q=p.with_name(p.name+".part")
    with q.open("wb") as f:
        os.chmod(q,0o600);f.write(v);f.flush();os.fsync(f.fileno())
    os.replace(q,p)
def run(*args,env=None,input=None):
    return subprocess.run(args,input=input,env=env,stdin=subprocess.DEVNULL if input is None else None,
      stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=8,check=True).stdout
def tls_pair(d):
    d.mkdir(mode=0o700)
    ca=d/"ca.pem"; ck=d/"ca.key"; srv=d/"srv.pem"; sk=d/"srv.key"; csr=d/"srv.csr"; ext=d/"leaf.ext"
    pathwrite(ext,"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyAgreement\nextendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1\n")
    run("openssl","req","-x509","-newkey","ec","-pkeyopt","ec_paramgen_curve:prime256v1","-nodes","-days","1",
        "-subj","/CN=BitDx isolated mark fixture CA","-keyout",str(ck),"-out",str(ca),"-addext","basicConstraints=critical,CA:TRUE,pathlen:0")
    run("openssl","req","-new","-newkey","ec","-pkeyopt","ec_paramgen_curve:prime256v1","-nodes","-subj","/CN=fixture",
        "-keyout",str(sk),"-out",str(csr))
    run("openssl","x509","-req","-in",str(csr),"-CA",str(ca),"-CAkey",str(ck),"-CAcreateserial","-out",str(srv),"-days","1","-sha256","-extfile",str(ext))
    run("openssl","verify","-CAfile",str(ca),"-verify_ip","127.0.0.1",str(srv))
    pub=run("openssl","x509","-in",str(srv),"-pubkey","-noout")
    spki=sha(run("openssl","pkey","-pubin","-outform","DER",input=pub))
    ck.unlink();csr.unlink()
    return ca,srv,sk,spki
def authority(d,n):
    key=d/n
    run("openssl","genpkey","-algorithm","ED25519","-out",str(key))
    pub=run("openssl","pkey","-in",str(key),"-pubout","-outform","DER")
    assert pub[:12]==bytes.fromhex("302a300506032b6570032100") and len(pub)==44
    return key,b64(pub[-32:])
def lease(file,key,psha,role,g,status="active",valid=55000,expired=False):
    n=now(); a=(n-4500 if expired else n-1000); z=(n-2500 if expired else n+valid)
    claims=compact(dict(version=1,role=role,hostRef=HOST,releaseRef=RELEASE,policySha256=psha,generation=g,
      notBeforeUnixMs=a,expiresUnixMs=z,status=status))
    payload=file.with_suffix(".signed-fixture")
    pathwrite(payload,D+claims)
    sig=run("openssl","pkeyutl","-sign","-inkey",str(key),"-rawin","-in",str(payload))
    assert len(sig)==64
    payload.unlink()
    pathwrite(file,compact(dict(claims=b64(claims),signature=b64(sig))))
    return z
class Source(http.server.BaseHTTPRequestHandler):
    lock=threading.Lock(); kind="ok"; fixed=0; samples={}; received=0
    def log_message(self,*a):pass
    def do_GET(self):
        if self.path!="/tick":self.send_error(404);return
        with Source.lock:
            Source.received+=1
            k=Source.kind
            ms={"old":now()-9000,"future":now()+9000,"fixed":Source.fixed}.get(k,now()-25)
            sym="BI2X/BIUSDB" if k=="foreign" else "BI2X/BI2XUSD"
            if k=="ok":
                Source.samples[ms]="2.12726"
        raw=compact(dict(symbol=sym,rate="2.12726",high="2.13",low="2.12",open="2.12",close="2.12726",volume="1",timestamp=str(ms)))
        try:
            self.send_response(200);self.send_header("Content-Type","application/json");self.send_header("Content-Length",str(len(raw)));self.end_headers();self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError, ssl.SSLError):
            pass
def set_source(kind,ms=0):
    with Source.lock:
        Source.kind=kind;Source.fixed=ms
def launch(name,args,env=None):
    log=(base/(name+".log")).open("ab")
    p=subprocess.Popen(args,stdout=log,stderr=subprocess.STDOUT,env=env,stdin=subprocess.DEVNULL)
    log.close()
    PROCS.append(p)
    return p
def stop(p):
    if p.poll() is None:
        p.terminate()
        try:p.wait(timeout=4)
        except subprocess.TimeoutExpired:p.kill();p.wait(timeout=4)
def wait_for(f,sec=6,name="fixture condition"):
    end=time.monotonic()+sec
    while time.monotonic()<end:
        try:
            x=f()
            if x:return x
        except (ConnectionError,TimeoutError,OSError,ValueError):
            pass
        time.sleep(.065)
    raise AssertionError(name)
def reply(f):
    r=f.readline(2048)
    assert r, "empty TLS Redis response"
    kind=r[:1]; v=r[1:].rstrip(b"\r\n")
    if kind==b"$":
        n=int(v)
        if n<0:return None
        assert n<=8192
        out=f.read(n);assert len(out)==n and f.read(2)==b"\r\n";return out
    if kind in (b"+",b"-"):return r.rstrip(b"\r\n")
    if kind==b":":return int(v)
    raise ValueError("unsupported fixture Redis response")
def send(s,f,*args):
    b=[a if isinstance(a,bytes) else str(a).encode() for a in args]
    s.sendall(b"*"+str(len(b)).encode()+b"\r\n"+b"".join(b"$"+str(len(x)).encode()+b"\r\n"+x+b"\r\n" for x in b))
    return reply(f)
def redis_command(role,pw,*args,cafile=None):
    ctx=ssl.create_default_context(cafile=str(cafile or ca))
    ctx.minimum_version=ssl.TLSVersion.TLSv1_3
    with socket.create_connection(("127.0.0.1",port),timeout=.5) as tcp:
        with ctx.wrap_socket(tcp,server_hostname="127.0.0.1") as s:
            with s.makefile("rb") as f:
                if send(s,f,"AUTH",role,pw)!=b"+OK":raise ValueError("fixture redis auth refused")
                return send(s,f,*args)
def frame():
    raw=redis_command(R,RP,"GETRANGE",KEY,0,4096)
    return json.loads(raw) if raw else None
def after(ms):
    fr=frame()
    if fr and fr["timestamp_ms"]>ms:
        assert fr["asset"]=="BI2X" and fr["source"]=="bitdxfeed:BI2X" and fr["quote_asset"]=="BI2XUSD"
        assert str(fr["last"])=="2.12726"
        assert 0<=now()-fr["timestamp_ms"]<4000
        with Source.lock:assert Source.samples.get(fr["timestamp_ms"])=="2.12726"
        return fr["timestamp_ms"]
def assert_refused(p):
    assert p.wait(timeout=5)!=0,"invalid writer did not refuse"
def p1(name):
    return launch(name,[str(BIN),"--standing-config",str(writer/"policy.json"),"--config-sha256",wpin])
def redis(name):
    env=os.environ.copy();env["LD_LIBRARY_PATH"]=str(LIB)
    p=launch(name,[str(REDIS),str(base/"redis.conf")],env)
    wait_for(lambda:redis_command(R,RP,"GETRANGE",KEY,0,100) is not None,4,"private TLS Redis readiness")
    assert p.poll() is None
    return p
def rprobe(expect,ms=0,name=None,service=False):
    pathwrite(reader/"reader-probe.json",compact(dict(expect=expect,policySha256=rpin,expectedSourceUnixMs=ms)))
    env={"PATH":"/usr/bin:/bin","LC_ALL":"C","BITDX_BI2X_STANDING_READER_PROBE_DIR":str(reader)}
    nm=name or "reader-"+expect
    p=launch(nm,[str(MATCH),"-test.run","^TestNativeBI2XStandingReaderInterop$","-test.v"],env)
    if service:return p
    rc=p.wait(timeout=8);out=(base/(nm+".log")).read_text()
    if rc!=0:print(out[-1200:],flush=True)
    assert rc==0 and "NATIVE_BI2X_STANDING_READER_"+expect.replace("-","_").upper() in out,nm
def lines(name):
    p=base/(name+".log")
    return p.read_text().splitlines() if p.exists() else []
def observed(name,g,ms):
    for s in lines(name):
        if not s.startswith("{"):continue
        with contextlib.suppress(ValueError):
            j=json.loads(s)
            if j.get("state")=="MARK_VERIFIED" and j.get("leaseGeneration")==g and j.get("sourceTimestampUnixMs",0)>=ms:
                with Source.lock:assert Source.samples.get(j["sourceTimestampUnixMs"])=="2.12726"
                return j
def assert_no_advance(kind,secs=1.35):
    prior=frame(); last=prior["timestamp_ms"] if prior else 0
    set_source(kind)
    until=time.monotonic()+secs
    while time.monotonic()<until:
        f=frame()
        assert f is None or f["timestamp_ms"]<=last,kind
        time.sleep(.12)
def fixture():
    global base,reader,writer,wpin,rpin,ca,port
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="bitdx-bi2x-standing-",dir="/tmp") as name:
      base=pathlib.Path(name)
      writer=base/"writer";writer.mkdir(mode=0o700)
      reader=base/"reader";reader.mkdir(mode=0o700)
      # Probe requires its own exact /tmp basename, not a subdirectory of an arbitrary checkout.
      # Recreate the reader state below the single qualified fixture root.
      reader=base
      (reader/"state").mkdir(mode=0o700);(writer/"state").mkdir(mode=0o700)
      ca,srv,sk,spki=tls_pair(base/"redis-tls")
      source_ca,source_cert,source_key,source_spki=tls_pair(base/"source-tls")
      source=http.server.ThreadingHTTPServer(("127.0.0.1",0),Source)
      ssl_s=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);ssl_s.minimum_version=ssl.TLSVersion.TLSv1_3
      ssl_s.load_cert_chain(source_cert,source_key);source.socket=ssl_s.wrap_socket(source.socket,server_side=True)
      thread=threading.Thread(target=source.serve_forever,daemon=True);thread.start()
      try:
        with socket.socket() as sock:sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
        address=f"127.0.0.1:{port}"
        pathwrite(base/"acl",f"user default off\nuser {W} reset on #{sha(WP.encode())} ~{KEY} -@all +hello +eval +time +get +set\nuser {R} reset on #{sha(RP.encode())} ~{KEY} -@all +hello +getrange\n")
        pathwrite(base/"redis.conf","\n".join([
          "bind 127.0.0.1","protected-mode yes","port 0",f"tls-port {port}","daemonize no","tls-auth-clients no",
          "tls-protocols TLSv1.3",f"tls-cert-file {srv}",f"tls-key-file {sk}",f"tls-ca-cert-file {ca}",
          f"aclfile {base/'acl'}","databases 1","appendonly no",'save ""',"maxmemory 16mb","maxmemory-policy noeviction",f"dir {base}",""]))
        wk,wpub=authority(base,"writer-fixture.key");rk,rpub=authority(base,"reader-fixture.key")
        mapping=dict(Version=1,Mode="BI2X_STANDING_MARK_PUBLISHER",HostRef=HOST,ReleaseRef=RELEASE,
           SourceURL=f"https://127.0.0.1:{source.server_port}/tick",SourceSPKI=source_spki,
           RedisURI=f"rediss://{W}:{WP}@{address}/0",RedisSPKI=spki,SourceCAPEM=b64(source_ca.read_bytes()),RedisCAPEM=b64(ca.read_bytes()),
           LeasePath=str(writer/"lease.json"),StateDir=str(writer/"state"),LeaseIssuerKey=wpub,InitialGeneration=1)
        raw=compact(mapping);wpin=sha(raw);pathwrite(writer/"policy.json",raw)
        rmap=dict(version=1,role="BI2X_MARK_READER",hostRef=HOST,releaseRef=RELEASE,contract="BI2X-BI2XUSD",key=KEY,
          source="bitdxfeed:BI2X",quote="BI2XUSD",address=address,serverName="127.0.0.1",serverSpkiSha256=spki,
          serverCaPem=b64(ca.read_bytes()),readerUsername=R,readerPassword=RP,leaseIssuer=rpub,initialGeneration=1)
        rraw=compact(rmap);rpin=sha(rraw);pathwrite(reader/"policy.json",rraw)
        pathwrite(reader/"reader-fixture.marker","BITDX_BI2X_STANDING_MARK_READER_V1\n")
        loop=redis("redis-initial")
        print("STANDING_SYDNEY_TLS_REDIS_RUNTIME_STARTED",flush=True)
        assert redis_command(R,RP,"GETRANGE","fixture:denied",0,20).startswith(b"-NOPERM")
        assert redis_command(R,RP,"SET",KEY,"fixture-must-not-write").startswith(b"-NOPERM")
        assert redis_command(W,WP,"SET","fixture:denied","x").startswith(b"-NOPERM")
        assert redis_command(W,WP,"GETRANGE",KEY,0,20).startswith(b"-NOPERM")
        try:redis_command(R,RP,"GETRANGE",KEY,0,20,cafile=source_ca)
        except ssl.SSLCertVerificationError:pass
        else:raise AssertionError("wrong server CA accepted")
        early=Source.received
        # Real executable: missing and wrong-role approvals must not fetch.
        assert_refused(p1("missing"))
        lease(writer/"lease.json",wk,wpin,"BI2X_MARK_READER",1)
        assert_refused(p1("wrong-role"))
        assert Source.received==early and frame() is None
        lease(writer/"lease.json",wk,wpin,"BI2X_MARK_WRITER",1)
        lease(reader/"lease.json",rk,rpin,"BI2X_MARK_READER",1)
        rprobe("seed")
        w=p1("standing-writer")
        trial=rprobe("serve",name="continuous-reader",service=True)
        m=wait_for(lambda:after(0),6,"first exact original mark")
        wait_for(lambda:observed("continuous-reader",1,m),6,"native live reader generation one")
        for gen in (2,3):
            lease(writer/"lease.json",wk,wpin,"BI2X_MARK_WRITER",gen)
            lease(reader/"lease.json",rk,rpin,"BI2X_MARK_READER",gen)
            m=wait_for(lambda:after(m),4,"renewed writer exact original")
            wait_for(lambda:observed("continuous-reader",gen,m),4,"renewed native reader exact original")
        assert w.poll() is None and trial.poll() is None
        assert lines("standing-writer").count("BI2X_STANDING_WRITER_LEASE_OBSERVED")==3
        print("STANDING_TWO_SIGNED_RENEWALS_SAME_PROCESSES_OK",flush=True)
        for kind in ("old","future","foreign"):assert_no_advance(kind)
        wait_for(lambda:frame() is None,5,"stale key must naturally expire")
        set_source("ok")
        m=wait_for(lambda:after(m),5)
        stop(trial)
        # Actual Redis restart loses the key; a fresh-in-wall-window repeated
        # frame from the prior epoch must not pass the writer's live floor.
        set_source("fixed",m)
        stop(loop)
        loop=redis("redis-cold")
        assert frame() is None
        time.sleep(1.15);assert frame() is None
        stop(w)
        # Same immutable bootstrap/lease on a cold writer: pre-boot replay
        # remains unavailable regardless of the freshly emptied Redis.
        assert now()-m < 3800
        w=p1("cold-writer")
        time.sleep(1.1);assert w.poll() is None and frame() is None
        set_source("ok")
        m=wait_for(lambda:after(m),6,"cold genuine mark")
        set_source("fixed",m)
        rprobe("fresh",m,"cold-reader")
        rprobe("same",0,"reader-equal")
        set_source("ok")
        print("STANDING_COLD_REDIS_WRITER_READER_NO_REPLAY_OK",flush=True)
        # Lease expiry must stop the actual binary, and Redis deadline is the
        # earlier of producer TTL and expiry of the current writer grant.
        e=lease(writer/"lease.json",wk,wpin,"BI2X_MARK_WRITER",4,valid=2300)
        m=wait_for(lambda:after(m),3)
        assert w.wait(timeout=5)!=0
        time.sleep(max(0,(e-now()+160)/1000));assert frame() is None
        assert_refused(p1("expired-cold"))
        lease(writer/"lease.json",wk,wpin,"BI2X_MARK_WRITER",5)
        w=p1("writer-post-expiry")
        m=wait_for(lambda:after(m),6)
        lease(writer/"lease.json",wk,wpin,"BI2X_MARK_WRITER",6,status="revoked",expired=True)
        assert w.wait(timeout=5)!=0
        lease(writer/"lease.json",wk,wpin,"BI2X_MARK_WRITER",7)
        assert_refused(p1("writer-revoked-cold"))
        lease(reader/"lease.json",rk,rpin,"BI2X_MARK_READER",4,status="revoked",expired=True)
        rprobe("lease-refused",0,"reader-revoke")
        lease(reader/"lease.json",rk,rpin,"BI2X_MARK_READER",5)
        rprobe("lease-refused",0,"reader-revoked-cold")
        wait_for(lambda:frame() is None,5,"revoked writer stopped and key expired")
        print("STANDING_EXPIRED_AND_REVOKED_FAIL_CLOSED_OK",flush=True)
      finally:
        for p in reversed(PROCS):stop(p)
        source.shutdown();source.server_close();thread.join(timeout=3)
      assert all(p.poll() is not None for p in PROCS)
    assert not base.exists()
    print("STANDING_SYDNEY_PROCESS_TLS_FIXTURE_TEARDOWN_OK",flush=True)
if __name__=="__main__":
    fixture()

