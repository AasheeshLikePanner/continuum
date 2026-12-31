#!/usr/bin/env python3
"""Guarded, single-server million-connection acceptance. No provisioning.
Default is preflight only. --run --dedicated starts the exact workload."""
import argparse
import hashlib
import ipaddress
import json
import os
import pathlib
import re
import resource
import shlex
import subprocess
import sys
import time

GIB = 1 << 30
N = 1_000_000
PROBE = r'''
import json, os, pathlib, resource, subprocess, hashlib, sys
def read(path):
    try: return pathlib.Path(path).read_text().strip()
    except OSError: return ""
def integer(path):
    x=read(path)
    return int(x) if x else None
def sha(path):
    with open(path,"rb") as f:
        h=hashlib.sha256()
        for block in iter(lambda:f.read(1<<20),b""): h.update(block)
        return h.hexdigest()
mem=dict((s.split(":")[0],int(s.split()[1])*1024) for s in read("/proc/meminfo").splitlines() if s.startswith("MemAvailable:"))
tcp=next(s.split() for s in read("/proc/net/sockstat").splitlines() if s.startswith("TCP:"))
ips=[a["local"] for i in json.loads(subprocess.check_output(["ip","-j","-4","addr","show"])) for a in i.get("addr_info",[])]
print(json.dumps({
 "boot_id":read("/proc/sys/kernel/random/boot_id"),"cpus":sorted(os.sched_getaffinity(0)),
 "available":mem["MemAvailable"],"page_size":os.sysconf("SC_PAGE_SIZE"),"tcp_pages":int(tcp[tcp.index("mem")+1]),
 "tcp_high":int(read("/proc/sys/net/ipv4/tcp_mem").split()[-1]),
 "ct_count":integer("/proc/sys/net/netfilter/nf_conntrack_count"),"ct_max":integer("/proc/sys/net/netfilter/nf_conntrack_max"),
 "ports":[int(x) for x in read("/proc/sys/net/ipv4/ip_local_port_range").split()],
 "reserved":read("/proc/sys/net/ipv4/ip_local_reserved_ports"),
 "nofile":resource.getrlimit(resource.RLIMIT_NOFILE),"nr_open":integer("/proc/sys/fs/nr_open"),
 "file_max":integer("/proc/sys/fs/file-max"),"file_allocated":int(read("/proc/sys/fs/file-nr").split()[0]),
 "cgroup_v2":pathlib.Path("/sys/fs/cgroup/cgroup.controllers").is_file(),
 "user_systemd":subprocess.run(["systemctl","--user","show-environment"],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0,
 "ips":ips,"sha256":sha(sys.argv[1])
}))
'''
def fail(msg):
    raise ValueError(msg)
def probe(binary, host=None):
    args=["python3","-c",PROBE,str(binary)]
    if host:
        args=["ssh","-T","-o","BatchMode=yes","-o","StrictHostKeyChecking=yes","-o","ConnectTimeout=10","--",host,shlex.join(args)]
    return json.loads(subprocess.check_output(args,timeout=30,text=True))
def cpuset(value):
    if not value: return set()
    out=set()
    for part in value.split(","):
        a,sep,b=part.partition("-")
        lo=int(a);hi=int(b) if sep else lo
        if lo<0 or hi<lo or hi>65535: fail("invalid CPU/port range")
        out.update(range(lo,hi+1))
    return out
def slots(p):
    lo,hi=p["ports"]
    return len(set(range(lo,hi+1))-cpuset(p["reserved"]))
def server_descriptor_guard(hard, nr_open=None):
    required=N+4096
    if (hard!=resource.RLIM_INFINITY and hard<required) or (nr_open is not None and nr_open<required):
        fail(f"server descriptor hard limit insufficient: need {required:,}, hard nofile={hard:,}, fs.nr_open={nr_open}")
def host_guard(p, conns, cap, reserve, name):
    if not p["boot_id"] or not p["cgroup_v2"] or not p["user_systemd"]:
        fail(f"{name}: dedicated Linux cgroup v2 user service required")
    # File descriptions are distinct from RAM and per-process descriptor limits.
    # SCM_RIGHTS duplicates references to existing descriptions, so reserve
    # headroom for controls and unrelated files, not another million sockets.
    if p["file_max"] is None or p["file_allocated"] + conns + max(4096, conns//20) > p["file_max"]:
        fail(f"{name}: insufficient system-wide file-handle headroom")
    if p["available"] < cap+reserve:
        fail(f"{name}: available memory below cap + reserve")
    # Conservative planning floor, not a claimed measured requirement.
    # Retain the stock TCP watchdog threshold and reserve at least 6 KiB
    # of TCP accounting headroom per planned socket.
    needed=(conns*6144+p["page_size"]-1)//p["page_size"]
    if p["tcp_pages"]+needed >= p["tcp_high"]*9//10:
        fail(f"{name}: TCP memory headroom below planning floor")
    if p["ct_max"] and p["ct_count"]+conns+max(4096,conns//20)>=p["ct_max"]:
        fail(f"{name}: insufficient conntrack headroom")
def plan(inventory, local, remotes, server_ip, server_cpus, reactors, cap, reserve, digest):
    if server_ip not in local["ips"]: fail("server listen IP is not assigned")
    if not server_cpus <= set(local["cpus"]) or len(server_cpus)<reactors:
        fail("server CPU plan does not fit available CPUs")
    if local["nr_open"] is None:
        fail("server fs.nr_open is unavailable")
    server_descriptor_guard(local["nofile"][1],local["nr_open"])
    host_guard(local,N,cap,reserve,"server")
    if not inventory: fail("empty verifier inventory")
    hosts={}
    used_ips=set()
    used_admin=set()
    for i,(shard,p) in enumerate(zip(inventory,remotes)):
        n=N//len(inventory)+(i<N%len(inventory))
        if p["boot_id"]==local["boot_id"]: fail("verifier is on the server host")
        if p["sha256"]!=digest: fail(f"shard {i}: verifier binary hash differs")
        if p["nofile"][0]!=-1 and p["nofile"][0]<n+1024: fail(f"shard {i}: soft nofile too low")
        if p["nr_open"]<n+1024: fail(f"shard {i}: nr_open too low")
        src=set(shard["source_ips"])
        if not src or len(src)!=len(shard["source_ips"]) or src&used_ips or not src<=set(p["ips"]):
            fail(f"shard {i}: source IPs must be assigned and disjoint")
        for ip in src:
            a=ipaddress.ip_address(ip)
            if a.version!=4 or a.is_loopback or a.is_unspecified or a.is_multicast: fail("invalid verifier IPv4")
        used_ips|=src
        if len(src)*slots(p)*3//4<n: fail(f"shard {i}: source port capacity insufficient")
        cpus=cpuset(shard.get("cpus",""))
        if not cpus or not cpus<=set(p["cpus"]) or shard.get("procs")!=1: fail(f"shard {i}: explicit CPU set and one verifier P required")
        memory=shard.get("memory_max_bytes",0);res=shard.get("reserve_bytes",0)
        if memory<512<<20 or res<2*GIB: fail(f"shard {i}: memory cap/reserve missing")
        admin=shard.get("admin_port",0) or 19001+i
        key=(p["boot_id"],admin)
        if admin<1024 or admin>65535 or key in used_admin: fail(f"shard {i}: duplicate or invalid admin endpoint")
        used_admin.add(key)
        h=hosts.setdefault(p["boot_id"],{"connections":0,"memory":0,"reserve":0,"cpus":set(),"probe":p})
        if h["cpus"]&cpus: fail(f"shard {i}: CPU set overlaps another verifier on same host")
        h["cpus"]|=cpus;h["connections"]+=n;h["memory"]+=memory;h["reserve"]=max(h["reserve"],res)
    if len(remotes)!=len(inventory): fail("missing verifier preflight results")
    for key,h in hosts.items(): host_guard(h["probe"],h["connections"],h["memory"],h["reserve"],key)
    return {"server_connections":N,"server_cpus":sorted(server_cpus),"server_memory_max":cap,
            "verifier_hosts":len(hosts),"verifier_shards":len(inventory),
            "planned_connections_per_host":[h["connections"] for h in hosts.values()],
            "estimated_tcp_headroom_per_socket":6144}
def current_resources():
    mem=next(int(s.split()[1])*1024 for s in pathlib.Path("/proc/meminfo").read_text().splitlines() if s.startswith("MemAvailable:"))
    tcp=next(s.split() for s in pathlib.Path("/proc/net/sockstat").read_text().splitlines() if s.startswith("TCP:"))
    f=pathlib.Path("/proc/sys/net/netfilter/nf_conntrack_count")
    return mem,int(tcp[tcp.index("mem")+1]),int(f.read_text()) if f.exists() else None
# Feature flags verified together on the 250K all-gate steady-state run and in
# the independent protocol/smoke workflows. COMBINE_DUE_DATA is essential: it
# lets the server merge a deferred ACK with its own due DATA in one TCP write.
FEATURE_ENV = {
    "CONTINUUM_DEDICATED_TEST_HOST": "1",
    "CONTINUUM_SNAPSHOT_ARENA": "1",
    "CONTINUUM_COMBINE_DUE_DATA": "1",
    "CONTINUUM_PIPELINE_PREPARE": "1",
    "CONTINUUM_INDEXED_SESSIONS": "1",
    "CONTINUUM_SHORT_READ": "1",
    "CONTINUUM_DYNAMIC_OUT": "1",
    "CONTINUUM_BUCKET_TIMERS": "1",
    "CONTINUUM_VERIFIER_BUCKETS": "1",
    "CONTINUUM_BATCH_COUNTERS": "1",
    "CONTINUUM_REACTOR_THREAD": "locked",
}
def feature_env(reactors):
    env=dict(FEATURE_ENV)
    env["CONTINUUM_MIGRATION_WORKERS"]=str(min(8,reactors))
    env["CONTINUUM_MIGRATION_BATCH"]="253"
    return env
ENTRY=r'''set -eu
cg=$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)
test -n "$cg"
test "$(cat "/sys/fs/cgroup$cg/memory.max")" -le "$1"
test "$(cat "/sys/fs/cgroup$cg/memory.swap.max")" = 0
test "$(ulimit -n)" -ge 1004096
shift
exec "$@"'''
def run(args, local, cap, reserve, bin_dir, out):
    unit=f"continuum-million-{os.getpid()}-{int(time.time())}"
    bench=[str(bin_dir/"bench"),"-require-million","-conns","1000000","-rate","1","-interval","1s","-payload","128","-duration","5m","-warmup","20s","-upgrades","10",
           "-reactors",str(args.reactors),"-server-procs",str(args.reactors),"-server-cpus",args.server_cpus,"-connect-rate","4000",
           "-defer-traffic","-loadgen-epoll","-remote-loadgens",str(pathlib.Path(args.inventory).resolve()),"-listen",args.listen,
           "-admin","127.0.0.1:9601","-loadgen-admin","127.0.0.1:9701","-server-bin",str(bin_dir/"continuum"),"-loadgen-bin",str(bin_dir/"loadgen"),"-out",str(out),"-tag","million"]
    env=feature_env(args.reactors)
    if os.environ.get("SSH_AUTH_SOCK"): env["SSH_AUTH_SOCK"]=os.environ["SSH_AUTH_SOCK"]
    cmd=["systemd-run","--user","--wait","--pipe","--collect","--unit="+unit,"--property=MemoryMax="+str(cap),"--property=MemorySwapMax=0","--property=MemoryAccounting=yes","--property=LimitNOFILE=1004096","--property=RuntimeMaxSec=1200","--property=KillMode=control-group","--property=TimeoutStopSec=5"]
    cmd += ["--setenv="+k+"="+v for k,v in env.items()]
    cmd += ["/bin/sh","-c",ENTRY,"guard",str(cap),*bench]
    def cleanup():
        subprocess.run(["systemctl","--user","stop",unit+".service"],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=15,check=False)
    with (out/"console.log").open("w") as log,(out/"watchdog.jsonl").open("w") as watch:
        proc=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT)
        try:
            while proc.poll() is None:
                mem,tcp,ct=current_resources()
                row={"at":time.time(),"available":mem,"tcp_pages":tcp,"conntrack":ct}
                watch.write(json.dumps(row)+"\n");watch.flush()
                if mem<reserve or tcp>=local["tcp_high"]*9//10 or (local["ct_max"] and ct is not None and ct>=local["ct_max"]-2048):
                    fail("resource watchdog aborted: "+json.dumps(row))
                time.sleep(1)
            return proc.returncode
        finally:
            cleanup()
            try: proc.wait(timeout=15)
            except subprocess.TimeoutExpired: proc.kill();proc.wait()
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--inventory",required=True)
    ap.add_argument("--listen",required=True,help="concrete IPv4:port on the single server")
    ap.add_argument("--binary-dir",required=True)
    ap.add_argument("--out",required=True)
    ap.add_argument("--server-cpus",required=True)
    ap.add_argument("--reactors",type=int,required=True)
    ap.add_argument("--memory-gib",type=int,default=24)
    ap.add_argument("--reserve-gib",type=int,default=8)
    ap.add_argument("--run",action="store_true")
    ap.add_argument("--dedicated",action="store_true",help="confirm this host and verifier hosts are dedicated test machines")
    a=ap.parse_args()
    if a.run and not a.dedicated: fail("--run requires --dedicated")
    if a.reactors<1 or a.memory_gib<8 or a.reserve_gib<4: fail("invalid resource guard")
    host,port=a.listen.rsplit(":",1)
    if not 1024<=int(port)<=65535: fail("invalid data port")
    ip=ipaddress.IPv4Address(host)
    if ip.is_loopback or ip.is_unspecified or ip.is_multicast: fail("concrete server address required")
    # Check this before probing networking/systemd or opening remote SSH sessions.
    server_descriptor_guard(resource.getrlimit(resource.RLIMIT_NOFILE)[1])
    inv=json.loads(pathlib.Path(a.inventory).read_text())
    if not isinstance(inv,list) or not inv or len(inv)>1000: fail("invalid inventory")
    bin_dir=pathlib.Path(a.binary_dir).resolve();out=pathlib.Path(a.out).resolve();out.mkdir(parents=True,exist_ok=True)
    for name in ("bench","continuum","loadgen"):
        if not os.access(bin_dir/name,os.X_OK): fail("missing executable "+name)
    local=probe(bin_dir/"loadgen")
    cap=a.memory_gib*GIB;reserve=a.reserve_gib*GIB
    # Fail on unsuitable local hardware before opening any SSH connections.
    host_guard(local,N,cap,reserve,"server")
    remotes=[]
    for s in inv:
        if not isinstance(s,dict) or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.@-]*",s["host"]) or not s["binary"].startswith("/"):
            fail("invalid SSH host/binary")
        remotes.append(probe(s["binary"],s["host"]))
    report=plan(inv,local,remotes,host,cpuset(a.server_cpus),a.reactors,cap,reserve,local["sha256"])
    report["mode"]="run" if a.run else "preflight only"
    (out/"preflight.json").write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps(report,indent=2),flush=True)
    if not a.run: return 0
    rc=run(a,local,cap,reserve,bin_dir,out)
    if rc: return rc
    result=json.loads((out/"million-report.json").read_text())
    if not result["config"]["million_acceptance"] or not result["summary"]["all_pass"]: fail("canonical gates did not all pass")
    return 0
if __name__=="__main__":
    try: sys.exit(main())
    except (ValueError,OSError,subprocess.SubprocessError,KeyError,IndexError,TypeError) as exc:
        print("FAIL:",exc,file=sys.stderr);sys.exit(1)
