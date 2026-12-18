import hashlib
import io
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from logplane import bus
from logplane.artifacts import ArtifactStore
from logplane.cli import main
from logplane.pm_agent import plan_next_emission
from logplane.projection_store import load_projection, save_projection
from logplane.recovery import RecoveryError, audit, backup, restore, verify_bundle


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.previous = bus.DB_PATH
        self.database = bus.DB_PATH = self.root / 'events.db'
        bus.init_db()
        self.store = ArtifactStore(self.root / 'blobs')
        self.ref = self.store.put_text('must survive recovery', kind='output')
        self.task = bus.append_event('task.created', 'human', {'title': 'recovery fixture'})
        bus.append_event('custom.result', 'test', {'nested': [{'artifact': self.ref}]})
        self.bundle = self.root / 'backup'

    def tearDown(self):
        bus.DB_PATH = self.previous
        self.temp.cleanup()

    def test_audit_protects_nested_refs_and_never_deletes_orphans(self):
        orphan = self.store.put_text('old unattached', kind='input')
        fresh = self.store.put_text('new pending publication', kind='input')
        path = self.store.path_for(orphan)
        os.utime(path, (1, 1))
        report = audit(self.database, [self.store.root])
        self.assertTrue(report['ok'])
        self.assertEqual(1, report['referenced_artifacts'])
        self.assertEqual([str(path)], [r['path'] for r in report['unreferenced_candidates']])
        self.assertFalse(report['deletion_performed'])
        self.assertTrue(path.exists())
        self.assertTrue(self.store.path_for(fresh).exists())

    def test_file_checksums_need_no_store_and_survive_a_round_trip(self):
        database = self.root / 'file-metadata.db'
        digest = hashlib.sha256(b'ordinary file').hexdigest()
        with patch.object(bus, 'DB_PATH', database):
            bus.init_db()
            task = bus.append_event('task.created', 'human', {
                'title': 'verify copy', 'context': {'file': 'file.txt', 'sha256': digest},
            })
            bus.append_event('task.completed', 'worker', {
                'task_id': 1, 'assignment_id': 'task:1:attempt:1', 'worker_instance_id': 'w',
                'result': {'entries': [{'path': 'file.txt', 'source': {
                    'kind': 'file', 'size_bytes': 13, 'sha256': digest,
                }}]},
            }, caused_by=task['id'])
            original = bus.fetch_after(0, None)
        report = audit(database, [])
        self.assertTrue(report['ok'])
        self.assertEqual(0, report['referenced_artifacts'])
        self.assertEqual(0, backup(database, self.bundle)['artifact_count'])
        self.assertEqual({}, verify_bundle(self.bundle)[1])
        restored = self.root / 'restored'
        restore(self.bundle, restored)
        with patch.object(bus, 'DB_PATH', restored / 'events.db'):
            self.assertEqual(original, bus.fetch_after(0, None))

    def test_checksum_metadata_does_not_hide_nested_or_extended_references(self):
        other = self.store.put_text('second artifact', kind='file')
        nested = self.store.put_text('nested artifact', kind='result')
        bus.append_event('custom.report', 'test', {
            'file': 'ordinary.txt', 'sha256': '1' * 64,
            'report': [{**other, 'file': 'stored.txt', 'extra': {'artifact': nested}},
                       {'same': other}],
        })
        report = audit(self.database, [self.store.root], min_age_days=0)
        self.assertTrue(report['ok'])
        self.assertEqual(3, report['referenced_artifacts'])
        self.assertEqual([], report['unreferenced_candidates'])
        manifest = backup(self.database, self.bundle, [self.store.root])
        self.assertEqual(3, manifest['artifact_count'])
        restored = self.root / 'recovered'
        restore(self.bundle, restored)
        store = ArtifactStore(restored / 'artifacts')
        self.assertEqual(b'second artifact', store.get_bytes(other))
        self.assertEqual(b'nested artifact', store.get_bytes(nested))

    def test_backup_restore_preserve_events_and_rebuild_disposable_state(self):
        before = bus.fetch_after(0, None)
        expected = load_projection(self.database, use_snapshot=False)
        save_projection(self.database, expected)
        manifest = backup(self.database, self.bundle, [self.store.root])
        self.assertEqual(1, manifest['artifact_count'])
        verify_bundle(self.bundle)
        restored = self.root / 'restored'
        restore(self.bundle, restored)
        replayed = load_projection(restored / 'events.db')
        self.assertEqual(vars(expected.state), vars(replayed.state))
        self.assertIsNone(replayed.snapshot_event_id)
        with sqlite3.connect(restored / 'events.db') as conn:
            self.assertEqual([(1, self.task['id'])], list(conn.execute('SELECT * FROM task_identity')))
            restored_events = list(conn.execute('SELECT * FROM events ORDER BY id'))
        with sqlite3.connect(self.database) as conn:
            self.assertEqual(list(conn.execute('SELECT * FROM events ORDER BY id')), restored_events)
        restored_store = ArtifactStore(restored / 'artifacts')
        self.assertEqual(b'must survive recovery', restored_store.get_bytes(self.ref))
        self.assertEqual(before, bus.fetch_after(0, None))
        for file in (self.bundle / 'events.db', self.bundle / 'manifest.json'):
            self.assertEqual(0o600, file.stat().st_mode & 0o777)

    def test_missing_and_corrupt_artifacts_fail_closed(self):
        self.assertFalse(audit(self.database, [])['ok'])
        with self.assertRaises(RecoveryError):
            backup(self.database, self.bundle, [])
        self.assertTrue((self.bundle / '.incomplete').exists())
        with self.assertRaises(RecoveryError):
            verify_bundle(self.bundle)
        self.store.path_for(self.ref).write_bytes(b'corrupt')
        self.assertFalse(audit(self.database, [self.store.root])['ok'])

    def test_no_existing_destination_is_overwritten(self):
        backup(self.database, self.bundle, [self.store.root])
        with self.assertRaises(FileExistsError):
            backup(self.database, self.bundle, [self.store.root])
        destination = self.root / 'existing'
        destination.mkdir()
        with self.assertRaises(FileExistsError):
            restore(self.bundle, destination)
        self.assertEqual([], list(destination.iterdir()))

    def test_database_tampering_refused_before_restore_destination_created(self):
        backup(self.database, self.bundle, [self.store.root])
        with (self.bundle / 'events.db').open('ab') as target:
            target.write(b'tampered')
        destination = self.root / 'refused'
        with self.assertRaisesRegex(RecoveryError, 'checksum'):
            restore(self.bundle, destination)
        self.assertFalse(destination.exists())

    def test_bundle_is_standalone_and_unhashed_sidecars_are_rejected(self):
        backup(self.database, self.bundle, [self.store.root])
        self.assertFalse((self.bundle / 'events.db-wal').exists())
        verify_bundle(self.bundle)
        self.assertFalse((self.bundle / 'events.db-wal').exists())
        (self.bundle / 'events.db-wal').write_bytes(b'unexpected history')
        with self.assertRaisesRegex(RecoveryError, 'sidecar'):
            verify_bundle(self.bundle)

    def test_artifact_store_rejects_symlinked_hash_directory(self):
        root = self.root / 'unsafe-store'
        root.mkdir()
        (root / 'sha256').symlink_to(self.store.root / 'sha256', target_is_directory=True)
        with self.assertRaises(ValueError):
            ArtifactStore(root).get_bytes(self.ref)

    def test_artifact_tampering_and_symlinks_are_refused(self):
        backup(self.database, self.bundle, [self.store.root])
        path = self.bundle / 'artifacts' / 'sha256' / self.ref['sha256'][:2] / self.ref['sha256']
        path.unlink()
        path.symlink_to(self.store.path_for(self.ref))
        with self.assertRaisesRegex(RecoveryError, 'symlink'):
            verify_bundle(self.bundle)

    def test_bad_history_is_not_misclassified_as_unreferenced(self):
        self._insert_historical('custom.ambiguous', {'sha256': self.ref['sha256']})
        with self.assertRaisesRegex(RecoveryError, 'event 3'):
            audit(self.database, [self.store.root])
        with self.assertRaises(RecoveryError):
            backup(self.database, self.bundle, [self.store.root])

    def _insert_historical(self, topic, payload):
        # Emulate a pre-upgrade publisher independently of today's validation.
        with bus.db() as conn:
            conn.execute("INSERT INTO events(ts,topic,actor,schema_version,correlation_id,payload) "
                         "VALUES (1,?,'test',2,?,?)",
                         (topic, self.task['correlation_id'], json.dumps(payload)))

    def test_legacy_telemetry_missing_a_digest_still_fails_closed(self):
        broken = {k: v for k, v in self.ref.items() if k != 'sha256'}
        self._insert_historical('telemetry.model.completed', {'artifacts': [broken]})
        with self.assertRaisesRegex(RecoveryError, 'event 3'):
            audit(self.database, [self.store.root])
        with self.assertRaisesRegex(RecoveryError, 'event 3'):
            backup(self.database, self.bundle, [self.store.root])

    def test_legacy_telemetry_with_wrapper_fields_still_verifies_the_blob(self):
        extra = self.store.put_text('captured', kind='model_output')
        self._insert_historical('telemetry.model.completed', {
            'artifacts': [{**extra, 'file': 'output.txt'}],
        })
        self.assertEqual(2, backup(self.database, self.bundle, [self.store.root])['artifact_count'])
        self.assertIn(extra['sha256'], verify_bundle(self.bundle)[1])

    def test_legacy_task_cannot_wedge_the_pm_when_it_copies_old_context(self):
        old = {'task_id': 2, 'title': 'legacy', 'priority': 'urgent',
               'context': {'sha256': self.ref['sha256']}}
        self._insert_historical('task.created', old)
        bus.rebuild_task_index()
        worker = bus.append_event('agent.registered', 'alice', {
            'name': 'alice', 'instance_id': 'alice-1', 'capacity': 1, 'capabilities': [],
        })
        plan = plan_next_emission(load_projection(self.database).state, now=worker['ts'])
        self.assertEqual(old['context'], plan['payload']['context'])
        with self.assertRaises(bus.EventValidationError):
            bus.append_event(actor='pm', **{**plan, 'payload': {
                **plan['payload'], 'context': {'sha256': '2' * 64},
            }})
        bus.append_event(actor='pm', **plan)
        self.assertEqual('assigned', load_projection(self.database).state.tasks[2].status)
        with self.assertRaisesRegex(RecoveryError, 'event 3'):
            audit(self.database, [self.store.root])

    def test_non_reference_artifact_wrappers_remain_usable(self):
        bus.append_event('custom.wrapper', 'test', {
            'artifact': {'kind': 'report', 'attachments': [self.ref]},
        })
        self.assertEqual(1, backup(self.database, self.bundle, [self.store.root])['artifact_count'])

    def test_legacy_decision_is_carried_only_from_the_original_event(self):
        answer = {'sha256': self.ref['sha256']}
        self._insert_historical('decision.made', {'task_id': 1, 'decision': answer})
        assignment = {
            'task_id': 1, 'assignment_id': 'task:1:attempt:2', 'attempt': 2,
            'assignee': 'alice', 'worker_instance_id': 'alice-1',
            'decisions': [{'actor': 'test', 'assignment_id': 'task:1:attempt:1',
                           'decision_id': 'decision:task:1:attempt:1',
                           'event_id': 3, 'decision': answer}],
        }
        with self.assertRaises(bus.EventValidationError):
            wrong = {**assignment['decisions'][0], 'event_id': 2}
            bus.append_event('task.assigned', 'pm', {**assignment, 'decisions': [wrong]})
        self.assertEqual(assignment, bus.append_event('task.assigned', 'pm', assignment)['payload'])

    def test_a_materialized_reference_cannot_change_its_size_to_a_boolean(self):
        ref = self.store.put_text('x', kind='data')
        task = bus.append_event('task.created', 'human',
                                {'title': 'copy', 'context': {'artifact': ref}})
        with self.assertRaises(bus.EventValidationError):
            bus.append_event('task.assigned', 'pm', {
                'task_id': task['payload']['task_id'], 'assignment_id': 'task:2:attempt:1',
                'attempt': 1, 'assignee': 'alice', 'worker_instance_id': 'alice-1',
                'context': {'artifact': {**ref, 'size_bytes': True}},
            }, caused_by=task['id'])

    def test_checksum_label_cannot_hide_invalid_references(self):
        for payload in (
            {'sha256': self.ref['sha256']},
            {'artifact': {'file': 'x', 'sha256': self.ref['sha256']}},
            {'artifacts': [{'kind': 'file', 'size_bytes': 5, 'sha256': self.ref['sha256']}]},
            {**self.ref, 'file': 'x', 'sha256': 'invalid'},
            {**self.ref, 'kind': 'file', 'size_bytes': -1},
            {'both': [self.ref, {**self.ref, 'size_bytes': 999}]},
        ):
            with self.subTest(payload=payload), self.assertRaises(bus.EventValidationError):
                bus.append_event('task.created', 'human', {'title': 'bad', 'context': payload})
        self.assertEqual(2, len(bus.fetch_after(0, None)))
        self.assertEqual(2, bus.append_event('task.created', 'human',
                                           {'title': 'next'})['payload']['task_id'])

    def test_interrupted_copy_leaves_unusable_marked_bundle(self):
        with patch('logplane.recovery._copy', side_effect=OSError('injected disk failure')):
            with self.assertRaises(OSError):
                backup(self.database, self.bundle, [self.store.root])
        self.assertTrue((self.bundle / '.incomplete').exists())
        with self.assertRaises(RecoveryError):
            restore(self.bundle, self.root / 'restore')

    def test_sqlite_backup_excludes_an_uncommitted_writer(self):
        with bus.db() as writer:
            writer.execute('BEGIN IMMEDIATE')
            writer.execute("INSERT INTO events(ts,topic,actor,payload) VALUES (1,'custom.uncommitted','test','{}')")
            manifest = backup(self.database, self.bundle, [self.store.root])
            self.assertEqual(2, manifest['event_count'])
            writer.rollback()
        verify_bundle(self.bundle)

    def test_cli_verification_and_restore_need_no_existing_config(self):
        backup(self.database, self.bundle, [self.store.root])
        for args in (['verify-backup', str(self.bundle)],
                     ['restore', str(self.bundle), str(self.root / 'restored')]):
            output = io.StringIO()
            self.assertEqual(0, main(args + ['--json'], stdout=output))
            self.assertTrue(json.loads(output.getvalue())['ok'])


if __name__ == '__main__':
    unittest.main()
