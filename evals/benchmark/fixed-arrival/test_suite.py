import unittest
from datetime import datetime,timezone
from suite import recovery_result, stage_passed
from compare_suite import aggregate


class SuiteTests(unittest.TestCase):
    def test_strict_suite_checks_every_arm_and_uses_recovery_window(self):
        runs = {f'{i:02}-{arm}': dict(measured=150, correct=150, errors={},
                                      generator_valid=True, target_met=True,
                                      recovery={'recovered': True})
                for i in range(3) for arm in ('go', 'rust')}
        stage = dict(mode='capacity', rate=5, runs=runs, exit_code=0, failures={})
        self.assertTrue(stage_passed(stage, 3, require_targets=True))
        runs['02-go']['target_met'] = False
        self.assertTrue(stage_passed(stage, 3))
        self.assertFalse(stage_passed(stage, 3, require_targets=True))
        stage['mode'] = 'fixed'
        self.assertFalse(stage_passed(stage, 3, require_targets=True))
        stage['mode'] = 'recovery'
        self.assertTrue(stage_passed(stage, 3, require_targets=True))
        runs['01-rust']['generator_valid'] = False
        self.assertFalse(stage_passed(stage, 3, require_targets=True))

    def test_both_arms_and_complete_recovery_are_required(self):
        runs = {f'{i:02}-{arm}': dict(measured=150, correct=150, errors={},
                                      recovery={'recovered': True})
                for i in range(3) for arm in ('go', 'rust')}
        stage = dict(mode='recovery', rate=5, runs=runs, exit_code=0, failures={})
        self.assertTrue(stage_passed(stage, 1))
        runs['00-rust']['recovery']['recovered'] = False
        self.assertFalse(stage_passed(stage, 1))
        stage['mode'] = 'capacity'
        runs['00-rust']['target_met'] = False
        self.assertTrue(stage_passed(stage, 3))
        runs['00-other'] = runs.pop('00-go')
        self.assertFalse(stage_passed(stage, 3))

    def rows(self):
        return [{'scheduled':datetime.fromtimestamp(100+i/5,timezone.utc).isoformat(),
                 'correct':True,'completion_ms':50} for i in range(60)]

    def test_recovery_requires_full_healthy_window(self):
        rows=self.rows()
        result=recovery_result(rows,{'restored_unix_seconds':100},5)
        self.assertTrue(result['recovered'])
        self.assertEqual(result['seconds_after_restore'],5)
        rows[0]['completion_ms']=2000
        self.assertEqual(recovery_result(rows,{'restored_unix_seconds':100},5)['seconds_after_restore'],6)

    def test_incomplete_or_unrestored_recovery_is_not_success(self):
        self.assertFalse(recovery_result(self.rows()[:10],{'restored_unix_seconds':100},5)['recovered'])
        self.assertFalse(recovery_result(self.rows(),{},5)['recovered'])

    def test_final_window_needs_no_extra_arrival(self):
        rows = self.rows()[:25]
        fault = {"restored_unix_seconds": 100}
        self.assertTrue(recovery_result(rows, fault, 5)["recovered"])
        self.assertFalse(recovery_result(rows[:-1], fault, 5)["recovered"])
        rows[-1] = rows[0]
        self.assertFalse(recovery_result(rows, fault, 5)["recovered"])

    def test_partial_fixed_run_not_marked_complete(self):
        stage={'rate':5,'runs':{'00-rust':{'measured':150,'correct':150,'errors':{},'completions_per_second':5}}}
        self.assertFalse(aggregate(stage,'rust')['complete'])

if __name__=='__main__':unittest.main()
