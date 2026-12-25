import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from scripts.check_release import clean_environment, stop_process, check, guide_example


class ReleaseCheckTests(unittest.TestCase):
    def test_guide_example_uses_the_documented_module_and_submission(self):
        guide = (Path(__file__).resolve().parents[1] / 'docs/integration.md').read_text(encoding='utf-8')
        source, args = guide_example(guide)
        self.assertIn('class WordCounter:', source)
        self.assertIn('logplane adapter check --python-target word_worker:WordCounter', guide)
        self.assertEqual(['Count words', '--capability', 'word-count', '--context'], args[:-1])
        self.assertEqual({'text': 'durable logs survive restarts'}, json.loads(args[-1]))
        for invalid in ('', guide + '\n' + guide):
            with self.assertRaises(ValueError):
                guide_example(invalid)

    def test_environment_does_not_inherit_developer_bus_or_import_targets(self):
        with patch.dict(os.environ, {'LOGPLANE_URL': 'http://production',
                                    'LOGPLANE_TOKEN': 'secret', 'PYTHONPATH': '/checkout',
                                    'PIP_TARGET': '/checkout', 'VIRTUAL_ENV': '/host'}):
            env = clean_environment()
        for key in ('LOGPLANE_URL', 'LOGPLANE_TOKEN', 'PYTHONPATH', 'PIP_TARGET', 'VIRTUAL_ENV'):
            self.assertNotIn(key, env)
        self.assertIn('127.0.0.1', env['NO_PROXY'])
        self.assertEqual(env['NO_PROXY'], env['no_proxy'])

    def test_missing_wheel_is_rejected_without_creating_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / 'results'
            with self.assertRaisesRegex(ValueError, 'wheel not found'):
                check(Path(tmp) / 'missing.whl', output)
            self.assertFalse(output.exists())

    def test_existing_evidence_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            wheel = Path(tmp) / 'fake.whl'
            wheel.touch()
            output = Path(tmp) / 'results'
            output.mkdir()
            with self.assertRaises(FileExistsError):
                check(wheel, output)

    def test_owned_process_is_stopped_and_repeated_cleanup_is_safe(self):
        process = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],
                                   start_new_session=True)
        try:
            stop_process(process)
            self.assertIsNotNone(process.poll())
            stop_process(process)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()


if __name__ == '__main__':
    unittest.main()
