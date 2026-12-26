"""Unit checks for the deployment helpers: python3 -m unittest discover -s deploy -p 'test_*.py'"""
import importlib.util
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest

HERE = Path(__file__).resolve().parent


def load(name):
    spec = importlib.util.spec_from_file_location(name, HERE / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


dns = load("dns")
certsync = load("certsync")
install = load("install")
package = load("package")


def zone(*records):
    return {"domain": dns.DOMAIN, "email_type": "MX",
            "records": [{"Name": n, "Type": t, "Address": a, "TTL": "300", "MXPref": "10"} for n, t, a in records]}


class DnsTests(unittest.TestCase):
    def test_adds_only_missing_stream_records_and_keeps_the_rest(self):
        before = zone(("@", "A", "1.2.3.4"), ("write", "CNAME", "x.vercel-dns-017.com"))
        planned, additions = dns.plan(before, "3.3.3.3", None)
        self.assertEqual([(r["Name"], r["Type"], r["Address"]) for r in additions], [("backend.stream", "A", "3.3.3.3")])
        self.assertEqual(planned["records"][:2], before["records"])
        _, more = dns.plan(planned, "3.3.3.3", ("A", "76.76.21.21"))
        self.assertEqual([(r["Name"], r["Type"], r["Address"]) for r in more], [("stream", "A", "76.76.21.21")])
        with self.assertRaises(dns.DNSFailure):
            dns.plan(zone(("stream", "CNAME", "x.vercel-dns-017.com")), "3.3.3.3", ("A", "76.76.21.21"))
        dns.verify(before, planned, "3.3.3.3", None)

    def test_conflicts_and_lost_records_fail(self):
        with self.assertRaises(dns.DNSFailure):
            dns.plan(zone(("backend.stream", "A", "9.9.9.9")), "3.3.3.3", None)
        before = zone(("@", "A", "1.2.3.4"))
        planned, _ = dns.plan(before, "3.3.3.3", None)
        broken = dict(planned, records=[r for r in planned["records"] if r["Name"] != "@"])
        with self.assertRaises(dns.DNSFailure):
            dns.verify(before, broken, "3.3.3.3", None)


class CertsyncTests(unittest.TestCase):
    def test_newest_pair_across_issuers(self):
        with tempfile.TemporaryDirectory() as d:
            store, host = Path(d), "backend.stream.teamofsilicons.com"
            self.assertIsNone(certsync.newest(store / "missing", host))
            for i, issuer in enumerate(["acme-v02.api.letsencrypt.org-directory", "acme.zerossl.com-v2-dv90"]):
                (store / issuer / host).mkdir(parents=True)
                for ext in ("crt", "key"):
                    path = store / issuer / host / f"{host}.{ext}"
                    path.write_text(issuer)
                    os.utime(path, (time.time() + i * 100,) * 2)
            cert, key = certsync.newest(store, host)
            self.assertIn("zerossl", str(cert))
            self.assertEqual(key.suffix, ".key")

    def test_replace_is_atomic_and_only_on_change(self):
        with tempfile.TemporaryDirectory() as d:
            target = Path(d) / "fullchain.pem"
            gid = os.getgid()
            self.assertTrue(certsync.replace(b"one", target, gid) if os.geteuid() == 0 else True)
            if os.geteuid() != 0:
                self.skipTest("chown to root needs root")
            self.assertFalse(certsync.replace(b"one", target, gid))
            self.assertEqual(oct(target.stat().st_mode & 0o777), "0o640")


class InstallTests(unittest.TestCase):
    def test_env_lines_refuse_injection(self):
        self.assertEqual(install.env_line("ACCOUNTS_APP_SECRET", "sa_app_abc-123"), 'ACCOUNTS_APP_SECRET="sa_app_abc-123"\n')
        for bad in ["a\nB=1", 'a"b', "a$b", "a`b", "a\\b"]:
            with self.assertRaises(ValueError):
                install.env_line("ACCOUNTS_APP_SECRET", bad)
        with self.assertRaises(ValueError):
            install.env_line("bad key", "x")


class BundleTests(unittest.TestCase):
    def test_every_bundled_deploy_file_exists_and_units_match(self):
        for name in package.DEPLOY_FILES:
            self.assertTrue((HERE / name).is_file(), name)
        self.assertEqual(sorted(install.UNITS), sorted(Path(n).name for n in package.DEPLOY_FILES if n.startswith("systemd/")))
        env = (HERE / "stream.env").read_text()
        for line in ["STREAM_QUIC_ADDR=0.0.0.0:443", "STREAM_PUBLIC_QUIC_HOST=backend.stream.teamofsilicons.com",
                     "STREAM_PUBLIC_QUIC_PORT=443", "STREAM_HTTP_ADDR=127.0.0.1:8780", "ACCOUNTS_APP_ID=silicon-stream"]:
            self.assertIn(line, env)
        self.assertNotIn("ACCOUNTS_APP_SECRET", env.replace("# ACCOUNTS_APP_SECRET", ""))
        unit = (HERE / "systemd/silicon-stream-caddy.service").read_text()
        self.assertEqual(unit.count("--config /etc/silicon-stream-caddy/Caddyfile"), 2)
        self.assertNotIn("/etc/silicon-stream/", unit)
        caddy = (HERE / "Caddyfile").read_text()
        self.assertIn("protocols h1 h2", caddy)
        self.assertIn("reverse_proxy 127.0.0.1:8780", caddy)

    def test_every_file_names_the_same_host(self):
        self.assertEqual(install.HOST, certsync.HOST)
        self.assertIn(install.HOST.removesuffix("." + dns.DOMAIN), dns.OWNED_HOSTS)
        self.assertIn(f"\n{install.HOST} {{\n", (HERE / "Caddyfile").read_text())
        # The certificate watch has one line per issuer; stream.env and the rest name the host once or more.
        self.assertEqual((HERE / "systemd/silicon-stream-certsync.path").read_text().count(f"/{install.HOST}/{install.HOST}.crt"), 2)
        for name in ["stream.env", "stack.json", "verify-interface.mjs", "verify-ws.mjs"]:
            self.assertIn(install.HOST, (HERE / name).read_text(), name)
        source = (HERE.parent / "crates/stream-proto/src/endpoints.rs").read_text()
        self.assertIn(f'STREAM_BACKEND_URL: &str = "https://{install.HOST}"', source)


if __name__ == "__main__":
    unittest.main()
