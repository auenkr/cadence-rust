import copy
import subprocess
import unittest
from unittest.mock import Mock
from datetime import datetime, timezone, timedelta
from report import summarize, percentiles, persistence_summary, backlog_series
from run import check_generator, cpu_order, deployments, mysql_template, verify_mysql_config, worker_ready


class PipelineTests(unittest.TestCase):
    def test_cpu_comparison_preserves_budget_and_flips_service_siblings(self):
        cpus = [1, 3, 5, 7]
        for layout in ('aabb', 'abab', 'abba'):
            siblings = dict(zip(cpus, layout))
            self.assertEqual(cpu_order(cpus, siblings), cpus)
            order = cpu_order(cpus, siblings, True)
            self.assertEqual(order[0], cpus[0])
            self.assertEqual(sorted(order), cpus)
            self.assertNotEqual(siblings[order[2]] == siblings[order[3]], layout[2] == layout[3])
        unique = dict(zip(cpus, 'abcd'))
        self.assertEqual(cpu_order(cpus, unique), cpus)
        with self.assertRaisesRegex(RuntimeError, 'two pairs'):
            cpu_order(cpus, unique, True)

    def setUp(self):
        now=datetime.now(timezone.utc).isoformat()
        self.row=dict(run_id='r1',expected_result_sha256='hash',observed_result_sha256='hash',activity_completion_unix_nano=[int(datetime.now(timezone.utc).timestamp()*1e9)],workflow_id='w1',phase='measure',correct=True,start_ok=True,
                      generator_dropped=False,scheduled=now,started=now,completed=(datetime.fromisoformat(now)+timedelta(milliseconds=2)).isoformat(),
                      start_rpc_ms=1,completion_ms=2,generator_lag_ms=0,
                      activity_ms=[1],activity_schedule_to_start_ms=[1],
                      decision_schedule_to_start_ms=[1,1])
        self.manifest=dict(rate=1,duration=1)

    def test_failed_measurement_flushes_resources_and_stays_failed(self):
        end, collector = Mock(), Mock()
        end.exists.return_value = True
        collector.wait.return_value = 0
        with self.assertRaisesRegex(RuntimeError, '00-rust-generate failed'):
            check_generator(1, '00-rust', end, collector)
        collector.wait.assert_called_once_with(timeout=30)
        collector.wait.side_effect = subprocess.TimeoutExpired('collector', 30)
        with self.assertRaisesRegex(RuntimeError, 'generate failed.*collector did not finish'):
            check_generator(1, '00-rust', end, collector)

    def test_failed_warmup_does_not_wait_for_unstarted_collection(self):
        end, collector = Mock(), Mock()
        end.exists.return_value = False
        with self.assertRaisesRegex(RuntimeError, '00-go-generate failed'):
            check_generator(1, '00-go', end, collector)
        collector.wait.assert_not_called()

    def test_mysql_template_changes_only_selected_stores(self):
        sql = '                pluginName: "mysql"\n'
        template = ('        default:\n' + sql + '        visibility:\n' + sql
                    + '        {{- else if eq $db "postgres" }}\n                maxIdleConns: 20\n')
        self.assertEqual(mysql_template(template, '', ''), template)
        tuned = mysql_template(template, '20', '8')
        self.assertEqual(tuned, template.replace(sql, sql + '                maxIdleConns: 20\n', 1)
                         .replace('visibility:\n' + sql, 'visibility:\n' + sql + '                maxIdleConns: 8\n'))
        self.assertEqual(mysql_template(template, '12', ''),
                         template.replace(sql, sql + '                maxIdleConns: 12\n', 1))
        for value in ('0', '-1', '1000', '2\n  maxConns: 90'):
            with self.assertRaises(ValueError):
                mysql_template(template, value, '')
        with self.assertRaises(ValueError):
            mysql_template(template.replace(sql, ''), '20', '')
        with self.assertRaises(ValueError):
            mysql_template(tuned, '20', '8')

    def test_matching_and_history_require_their_own_rendered_limits(self):
        sql = '                pluginName: "mysql"\n'
        base = '        default:\n' + sql + '        visibility:\n' + sql
        matching = mysql_template(base, '12', None)
        history = mysql_template(base, '20', '8')
        self.assertNotEqual(verify_mysql_config(matching, ('12', None)),
                            verify_mysql_config(history, ('20', '8')))
        for rendered, limits in [(matching, ('12', '8')), (history, ('2', None)),
                                 (base, ('12', None)), (sql, ('12', None))]:
            with self.assertRaises(RuntimeError):
                verify_mysql_config(rendered, limits)

    def test_matching_only(self):
        go,rust=deployments('go'),deployments('rust')
        self.assertEqual([k for k in go if go[k]!=rust[k]],['matching'])

    def test_all_rust_includes_system_worker(self):
        deployment=deployments('rust','all')
        self.assertEqual(deployment,{'frontend':'cadence-rust:ci','matching':'cadence-rust:ci','history':'cadence-rust-history:ci','worker':'cadence-rust-worker:ci'})
        self.assertTrue(all(v=='cadence-go:ci' for v in deployments('go','all').values()))

    def test_worker_readiness_is_specific_to_image(self):
        rust = 'worker-1 | worker started'
        go = 'Started Activity Worker "Domain":"cadence-batcher" Refreshed consumers'
        for arm, ready, wrong in [('rust', rust, go), ('go', go, rust)]:
            image = deployments(arm, 'all')['worker']
            self.assertTrue(worker_ready(ready, image))
            self.assertFalse(worker_ready(wrong, image))
            self.assertFalse(worker_ready('worker-1 | worker starting', image))

    def test_frontend_only(self):
        go,rust=deployments('go','frontend'),deployments('rust','frontend')
        self.assertEqual([k for k in go if go[k]!=rust[k]],['frontend'])

    def test_history_only(self):
        go,rust=deployments('go','history'),deployments('rust','history')
        self.assertEqual([k for k in go if go[k]!=rust[k]],['history'])
        self.assertEqual(rust['matching'],'cadence-go:ci')
        self.assertEqual(rust['frontend'],'cadence-go:ci')

    def test_missing_duplicate_or_wrong_results_rejected(self):
        for rows in ([],[self.row,self.row],[dict(self.row,correct=False)],
                     [dict(self.row,generator_dropped=True)],[dict(self.row,error='timeout')]):
            with self.assertRaises(ValueError):summarize(rows,self.manifest)

    def test_generator_lag_and_bad_metrics_rejected(self):
        for change in (dict(generator_lag_ms=2000),dict(start_rpc_ms=float('nan')),
                       dict(activity_ms=[]),dict(activity_schedule_to_start_ms=[-1])):
            with self.assertRaises(ValueError):summarize([dict(self.row,**change)],self.manifest)

    def test_percentiles_and_correct_count(self):
        self.assertEqual(percentiles(list(range(1,1001)))['p999'],999)
        self.assertEqual(summarize([self.row],self.manifest)['correct'],1)

    def test_warmup_failure_invalidates_measurement(self):
        bad=copy.deepcopy(self.row);bad.update(workflow_id='warm',phase='warmup',correct=False)
        with self.assertRaises(ValueError):summarize([bad,self.row],self.manifest)

    def test_persistence_reset_rejected(self):
        before=dict(Questions=10,Connections=1,statement_count=10,statement_wait_ps=100,Threads_connected=1)
        after=dict(before,Questions=9)
        with self.assertRaises(ValueError):
            persistence_summary({'mysql_samples':[{'elapsed_seconds':0,'counters':before},{'elapsed_seconds':1,'counters':after}]})

    def test_missing_identity_and_digest_rejected(self):
        for change in (dict(run_id=''),dict(observed_result_sha256='wrong')):
            with self.assertRaises(ValueError):summarize([dict(self.row,**change)],self.manifest)


class CollectorProbeTests(unittest.TestCase):
    def test_stalled_mysql_probe_is_recorded_gap(self):
        import subprocess
        from unittest import mock
        import collect_resources
        errors=[]
        with mock.patch.object(collect_resources,'mysql_snapshot',side_effect=subprocess.TimeoutExpired('mysql',10)):
            self.assertIsNone(collect_resources.mysql_sample('db',5.0,errors))
        self.assertEqual(errors[0]['elapsed_seconds'],5.0)
        self.assertIn('TimeoutExpired',errors[0]['error'])
