"""Host-only Compose regression check; does not need the Docker daemon."""
import json
import subprocess
import unittest
from pathlib import Path


class ComposeSetupTests(unittest.TestCase):
    def test_a_shared_image_has_only_one_builder(self):
        compose = Path(__file__).resolve().parents[1] / 'docker-compose.yml'
        result = subprocess.run(
            ['docker', 'compose', '-f', str(compose), 'config', '--format', 'json'],
            check=True, capture_output=True, text=True,
        )
        services = json.loads(result.stdout)['services']
        builders = {}
        for name, service in services.items():
            if 'build' in service:
                image = service.get('image', name)
                self.assertNotIn(image, builders, f'{name} races with {builders.get(image)}')
                builders[image] = name
        self.assertIn('kestrel-m2-python:local', builders)


if __name__ == '__main__':
    unittest.main()
