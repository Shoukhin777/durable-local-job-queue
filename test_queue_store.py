# Created and owned by Shoukhin.
import concurrent.futures
import pathlib
import tempfile
import unittest
from queue_store import Queue

class Tests(unittest.TestCase):
    def setUp(self):
        self.t=tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.path=pathlib.Path(self.t.name)/"queue.db"
        self.now=100.0
        self.q=Queue(self.path,clock=lambda:self.now)
    def test_idempotent(self):
        self.assertTrue(self.q.enqueue("a",{"x":1}))
        self.assertFalse(self.q.enqueue("a",{"x":1}))
        with self.assertRaises(ValueError): self.q.enqueue("a",{"x":2})
    def test_reopen_and_ack(self):
        self.q.enqueue("a",{"x":1})
        reopened=Queue(self.path,clock=lambda:self.now)
        lease=reopened.claim()
        self.assertEqual(lease["payload"],{"x":1})
        self.assertTrue(reopened.acknowledge("a",lease["token"]))
        self.assertFalse(self.q.acknowledge("a",lease["token"]))
        self.assertEqual(self.q.status("a")["state"],"done")
        self.assertIsNone(reopened.claim())
    def test_expiry_and_stale_ack(self):
        self.q.enqueue("a",{})
        old=self.q.claim(1)
        self.now+=1
        self.assertFalse(self.q.acknowledge("a",old["token"]))
        new=self.q.claim(5)
        self.assertEqual(new["attempt"],2)
        self.assertNotEqual(old["token"],new["token"])
        self.assertFalse(self.q.acknowledge("a",old["token"]))
        self.assertTrue(self.q.acknowledge("a",new["token"]))
    def test_delayed_retry(self):
        self.q.enqueue("a",{},delay=2)
        self.assertIsNone(self.q.claim())
        self.now+=2
        lease=self.q.claim()
        self.assertTrue(self.q.retry("a",lease["token"],delay=3))
        self.assertIsNone(self.q.claim())
        self.now+=3
        self.assertEqual(self.q.claim()["attempt"],2)
    def test_exhausted(self):
        self.q.enqueue("a",{},max_attempts=1)
        self.q.claim(1)
        self.now+=1
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.status("a")["state"],"failed")
    def test_explicit_retry_exhausted(self):
        self.q.enqueue("a",{},max_attempts=1)
        lease=self.q.claim()
        self.assertTrue(self.q.retry("a",lease["token"]))
        self.assertEqual(self.q.status("a")["state"],"failed")
        self.assertIsNone(self.q.claim())
    def test_simultaneous_workers(self):
        for n in range(12):
            self.q.enqueue(str(n),{"number":n})
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            leases=list(pool.map(lambda _: Queue(self.path,clock=lambda:self.now).claim(), range(18)))
        ids=[x["id"] for x in leases if x]
        self.assertEqual(len(ids),12)
        self.assertEqual(len(set(ids)),12)
    def test_private_status(self):
        self.q.enqueue("a",{"private":"synthetic"})
        lease=self.q.claim()
        self.assertFalse(self.q.acknowledge("a","wrong"))
        self.assertFalse(self.q.acknowledge("a","\u2603"))
        self.assertNotIn("payload",self.q.status("a"))
        self.assertNotIn("token",self.q.status("a"))
        self.assertIsNone(self.q.status("missing"))
    def test_invalid(self):
        for payload in ([],{1:"a"},{"bad":float("nan")},{"nested":{1:"a"}},{"huge":"x"*70000}):
            with self.assertRaises(ValueError): self.q.enqueue("a",payload)
        for count in (0,True,101):
            with self.assertRaises(ValueError): self.q.enqueue("a",{},max_attempts=count)
        with self.assertRaises(ValueError): self.q.claim(0)
        with self.assertRaises(ValueError): Queue(":memory:")
