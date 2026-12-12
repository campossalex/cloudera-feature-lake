"""Job groups in the engine: one job for every running member, redeployed when a member
joins or stops, stopped with the last one. Flink is faked: jobs live in a dict."""
import copy
import itertools
import threading
import unittest

from helpers import ENV, fresh_db_url, seed

from featurelake import engine as eng, registry, sqlgen

GROUP_JOB = "fl-player_feature_store-g-bets_10min"


class FakeEngine(eng.Engine):
    def __init__(self, reg):
        self.reg, self.env = reg, ENV
        self.lock = threading.RLock()
        self.jobs_cache, self.last_error, self.alerted, self.restarts = {}, None, {}, {}
        self.history_columns, self.history_missing = {}, {}
        self.live = {}                        # job name -> {jid, name, state, script}
        self.ids = itertools.count(1)
        self.submitted, self.stopped = [], []

    def flink_jobs(self, max_age=3):
        return list(self.live.values())

    def _submit(self, name, script, restore=None):
        jid = f"j{next(self.ids)}"
        self.live[name] = {"jid": jid, "name": name, "state": "RUNNING", "script": script}
        self.submitted.append(name)
        return jid

    def stop(self, name, savepoint=True, timeout=120):
        was = self.live.pop(name, None)
        dep = self.reg.latest_deployment(name)
        if dep:
            self.reg.update_deployment(dep["id"], state="STOPPED")
        self.stopped.append(name)
        return {"job_name": name, "savepoint": None, "was_running": bool(was)}

    def ensure_store(self, store_name):
        return []

    def ensure_materialized(self, source_name):
        pass

    def check_slots(self, name, runtime, live):
        pass


class GroupDeployTest(unittest.TestCase):
    def setUp(self):
        self.reg = registry.Registry(fresh_db_url())
        self.reg.import_(seed())
        self.e = FakeEngine(self.reg)

    def script(self):
        return self.e.live[GROUP_JOB]["script"]

    def test_members_join_and_leave_one_job(self):
        e = self.e
        out = e.deploy("feature", "player_feature_store.bets_last_10min")
        self.assertEqual((out["job_name"], out["members"]), (GROUP_JOB, ["bets_last_10min"]))
        self.assertNotIn("stake_sum_10min", self.script())

        # The second member joins: the same job is replaced, with both columns.
        out = e.deploy("feature", "player_feature_store.stake_sum_10min")
        self.assertEqual(out["members"], ["bets_last_10min", "stake_sum_10min"])
        self.assertEqual(list(e.live), [GROUP_JOB])
        self.assertIn("bets_last_10min, stake_sum_10min, last_updated_at", self.script())
        self.assertEqual(self.reg.latest_deployment(GROUP_JOB)["kind"], "group")

        # Deploying it again changes nothing.
        self.assertEqual(e.deploy("feature", "player_feature_store.stake_sum_10min")["skipped"], "already running")

        # Status: both members follow the shared job.
        for n in ("bets_last_10min", "stake_sum_10min"):
            self.assertEqual(e.feature_status(self.reg.feature("player_feature_store", n))["state"], "RUNNING")

        # One member stops: the job comes back without it, the other keeps running.
        e.stop_feature("player_feature_store", "stake_sum_10min")
        self.assertNotIn("stake_sum_10min", self.script())
        self.assertIn("bets_last_10min", self.script())
        st = e.feature_status(self.reg.feature("player_feature_store", "stake_sum_10min"))
        self.assertEqual((st["state"], st["group_state"]), ("STOPPED", "RUNNING"))

        # The last one stops: the job stops.
        e.stop_feature("player_feature_store", "bets_last_10min")
        self.assertEqual(e.live, {})
        self.assertEqual(e.stopped[-1], GROUP_JOB)

    def test_solo_jobs_are_replaced_when_joining(self):
        # bets_last_10min ran alone before the group existed; deploying the new member
        # stake_sum_10min moves it into the group's job and stops its solo job.
        e = self.e
        solo = "fl-player_feature_store-bets_last_10min"
        e.live[solo] = {"jid": "old", "name": solo, "state": "RUNNING", "script": ""}
        self.reg.set_desired("player_feature_store", "bets_last_10min", "running")
        out = e.deploy("feature", "player_feature_store.stake_sum_10min")
        self.assertEqual(out["members"], ["bets_last_10min", "stake_sum_10min"])
        self.assertIn(solo, e.stopped)
        self.assertEqual(list(e.live), [GROUP_JOB])

    def test_leaving_the_group_redeploys_it(self):
        e = self.e
        e.deploy("feature", "player_feature_store.bets_last_10min")
        e.deploy("feature", "player_feature_store.stake_sum_10min")
        f = copy.deepcopy(self.reg.feature("player_feature_store", "stake_sum_10min"))
        f["spec"].pop("job_group")
        self.reg.save_feature(f)
        out = e.deploy("feature", "player_feature_store.stake_sum_10min")
        self.assertEqual(out["job_name"], "fl-player_feature_store-stake_sum_10min")
        self.assertIn(GROUP_JOB, out["groups"])                  # the group went on without it
        self.assertNotIn("stake_sum_10min", self.script())
        self.assertEqual(sorted(e.live), [GROUP_JOB, "fl-player_feature_store-stake_sum_10min"])

    def test_deploy_all_deploys_a_group_once(self):
        e = self.e
        report = e.deploy_all("all")
        self.assertEqual(report["errors"], {})
        self.assertEqual(e.submitted.count(GROUP_JOB), 1)
        self.assertIn("bets_last_10min, stake_sum_10min", self.script())
        self.assertEqual(report["features"]["player_feature_store.stake_sum_10min"]["skipped"], "deployed with its job group")
        names = e.job_names()
        self.assertEqual(names[GROUP_JOB], ("group", "player_feature_store.bets_10min"))
        self.assertNotIn("fl-player_feature_store-bets_last_10min", names)

    def test_delete_member(self):
        e = self.e
        e.deploy_all("all")
        e.delete_feature("player_feature_store", "stake_sum_10min")
        self.assertNotIn("stake_sum_10min", self.script())
        self.assertEqual([m["name"] for m in self.reg.group_members("player_feature_store", "bets_10min")],
                         ["bets_last_10min"])


if __name__ == "__main__":
    unittest.main()
