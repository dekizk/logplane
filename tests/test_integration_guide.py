"""Run this file with python -I against the installed wheel as well as in CI."""

import ast
import importlib
import json
from pathlib import Path
import re
import tempfile
import unittest

from logplane.adapters import IntegrationConfig
from logplane.protocol import CURRENT_PROTOCOL_VERSION, parse_assignment_message, parse_outcome_message


GUIDE = (Path(__file__).resolve().parents[1] / 'docs/integration.md').read_text(encoding='utf-8')


class IntegrationGuideTests(unittest.TestCase):
    def test_python_imports(self):
        blocks = re.findall(r'^```python\n(.*?)^```$', GUIDE, re.M | re.S)
        self.assertTrue(blocks)
        for source in blocks:
            with self.subTest(snippet=source.splitlines()[0]):
                compile(source, 'docs/integration.md', 'exec')
                for node in ast.walk(ast.parse(source)):
                    if isinstance(node, ast.ImportFrom):
                        self.assertIn(node.module, ('logplane', 'logplane.protocol',
                                                   'logplane.adapters', 'logplane.approvals'))
                        module = importlib.import_module(node.module)
                        for name in node.names:
                            self.assertIn(name.name, module.__all__)
                            self.assertTrue(hasattr(module, name.name))

    def test_protocol_messages_and_adapter_configs(self):
        checked = set()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'adapter.json'
            for source in re.findall(r'^```json\n(.*?)^```$', GUIDE, re.M | re.S):
                value = json.loads(source)
                if 'adapter' in value:
                    path.write_text(source, encoding='utf-8')
                    IntegrationConfig.from_file(path)
                    checked.add(value['adapter']['type'])
                elif 'assignment' in value:
                    parse_assignment_message(value, CURRENT_PROTOCOL_VERSION)
                    checked.add('assignment')
                else:
                    parse_outcome_message(value, CURRENT_PROTOCOL_VERSION)
                    checked.add('outcome')
        self.assertEqual({'cli', 'http', 'assignment', 'outcome'}, checked)


if __name__ == '__main__':
    unittest.main()
