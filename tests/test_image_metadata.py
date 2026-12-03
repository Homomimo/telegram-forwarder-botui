import runpy
import unittest
from pathlib import Path


REPOSITORY = Path(__file__).resolve().parents[1]
SCRIPT = REPOSITORY / '.github/scripts/image_metadata.py'


@unittest.skipUnless(SCRIPT.is_file(), 'requires the release workflow source')
class ImageMetadataTests(unittest.TestCase):
    def test_dispatch_version_must_match_checked_out_source(self):
        metadata = runpy.run_path(str(SCRIPT))['metadata']
        version = (REPOSITORY / 'VERSION').read_text('ascii').strip()
        result = metadata('Owner/Project', version, version)
        self.assertEqual(result['tags'], f'ghcr.io/owner/project:{version},ghcr.io/owner/project:latest')
        with self.assertRaisesRegex(ValueError, 'differs from VERSION'):
            metadata('Owner/Project', '999.0.0', version)

    def test_published_tag_cannot_be_reused_by_another_commit(self):
        check = runpy.run_path(str(SCRIPT))['check_existing']
        with self.assertRaisesRegex(ValueError, 'already exists'):
            check('1.1.11', ['1.1.11', 'latest'])
        with self.assertRaisesRegex(ValueError, 'newer stable version'):
            check('1.1.9', ['1.1.11', 'latest'])
        check('1.1.12', ['1.1.11', 'latest'])
