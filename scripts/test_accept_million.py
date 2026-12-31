import unittest
from unittest.mock import patch
from accept_million import FEATURE_ENV,cpuset,feature_env,slots,host_guard,main,plan,server_descriptor_guard,GIB,N
def fake(boot,ips):
    return dict(boot_id=boot,cpus=list(range(32)),available=64*GIB,page_size=4096,tcp_pages=100,tcp_high=5000000,ct_count=50,ct_max=3000000,ports=[10000,59999],reserved="",nofile=[2000000,2000000],nr_open=2000000,file_max=3000000,file_allocated=100,cgroup_v2=True,user_systemd=True,ips=ips,sha256="abc")
class Preflight(unittest.TestCase):
    def test_descriptor_limits(self):
        server_descriptor_guard(N+4096,N+4096)
        server_descriptor_guard(-1,N+4096)
        with self.assertRaisesRegex(ValueError,"fs.nr_open"):
            server_descriptor_guard(-1,N+4095)
    def test_local_fd_blocker_precedes_host_probe(self):
        args=["accept_million.py","--inventory","not-read.json","--listen","192.0.2.1:9000",
              "--binary-dir","not-read","--out","not-created","--server-cpus","0","--reactors","1"]
        with patch("sys.argv",args), patch("accept_million.resource.getrlimit",return_value=(16384,16384)), patch("accept_million.probe") as probe:
            with self.assertRaisesRegex(ValueError,"need 1,004,096, hard nofile=16,384"):
                main()
            probe.assert_not_called()
    def test_canonical_runner_enables_verified_features(self):
        env=feature_env(24)
        for key in ("CONTINUUM_DEDICATED_TEST_HOST","CONTINUUM_SNAPSHOT_ARENA","CONTINUUM_COMBINE_DUE_DATA",
                    "CONTINUUM_PIPELINE_PREPARE","CONTINUUM_INDEXED_SESSIONS","CONTINUUM_SHORT_READ",
                    "CONTINUUM_DYNAMIC_OUT","CONTINUUM_BUCKET_TIMERS","CONTINUUM_VERIFIER_BUCKETS",
                    "CONTINUUM_BATCH_COUNTERS"):
            self.assertEqual(env[key],"1",key)
        self.assertEqual(env["CONTINUUM_REACTOR_THREAD"],"locked")
        self.assertEqual(env["CONTINUUM_MIGRATION_WORKERS"],"8")
        self.assertEqual(env["CONTINUUM_MIGRATION_BATCH"],"253")
        self.assertEqual(feature_env(2)["CONTINUUM_MIGRATION_WORKERS"],"2")
        # Callers get a private copy; the shared feature set is immutable here.
        env["CONTINUUM_COMBINE_DUE_DATA"]="0"
        self.assertEqual(FEATURE_ENV["CONTINUUM_COMBINE_DUE_DATA"],"1")
        self.assertEqual(feature_env(24)["CONTINUUM_COMBINE_DUE_DATA"],"1")
    def test_port_capacity(self):
        self.assertEqual(cpuset("0-2,5"),{0,1,2,5})
        p=fake("x",[]);p["ports"]=[10,20];p["reserved"]="9-12,20";self.assertEqual(slots(p),7)
    def test_global_file_handle_guard(self):
        p=fake("x",[]);p["file_max"]=606476
        with self.assertRaisesRegex(ValueError,"system-wide file-handle"):
            host_guard(p,N,24*GIB,8*GIB,"server")
        p["file_max"]=1100000;p["file_allocated"]=60000
        with self.assertRaisesRegex(ValueError,"system-wide file-handle"):
            host_guard(p,N,24*GIB,8*GIB,"server")
    def test_memory_guard(self):
        p=fake("x",[]);p["available"]=10*GIB
        with self.assertRaises(ValueError): host_guard(p,N,24*GIB,8*GIB,"server")
    def test_reject_same_server_host(self):
        p=fake("same",["10.0.0.1","10.0.0.2"])
        inv=[dict(host="x",binary="/x",source_ips=["10.0.0.2"],cpus="0",procs=1,memory_max_bytes=GIB,reserve_bytes=2*GIB)]
        with self.assertRaisesRegex(ValueError,"server host"):
            plan(inv,p,[p],"10.0.0.1",{0},1,24*GIB,8*GIB,"abc")
    def test_full_plan(self):
        p=fake("server",["10.0.0.1"])
        inv=[];remote=[]
        for i in range(40):
            ips=[f"10.1.{i}.1"]
            inv.append(dict(host=f"h{i}",binary="/x",source_ips=ips,cpus="0",procs=1,memory_max_bytes=GIB,reserve_bytes=2*GIB))
            remote.append(fake(f"boot{i}",ips))
        out=plan(inv,p,remote,"10.0.0.1",set(range(24)),24,24*GIB,8*GIB,"abc")
        self.assertEqual(sum(out["planned_connections_per_host"]),N)
        remote[2]["sha256"]="wrong"
        with self.assertRaisesRegex(ValueError,"hash differs"):
            plan(inv,p,remote,"10.0.0.1",set(range(24)),24,24*GIB,8*GIB,"abc")
