import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cirro.auth.device_code import _build_token_persistence


class TestTokenPersistence(unittest.TestCase):
    @unittest.skipIf(os.name == 'nt', 'Windows does not replace a file that is open')
    def test_saving_without_a_keyring_never_truncates_the_login_being_read(self):
        with tempfile.TemporaryDirectory() as tmp:
            location = Path(tmp, 'saved-login')
            with patch('sys.platform', 'no-keyring'):
                persistence = _build_token_persistence(str(location), fallback_to_plaintext=True)
            persistence.save('old login')

            with location.open() as other_process:
                persistence.save('new login')
                self.assertEqual(other_process.read(), 'old login')

            self.assertEqual(persistence.load(), 'new login')
            self.assertEqual(stat.S_IMODE(location.stat().st_mode), 0o600)
            self.assertEqual(os.listdir(tmp), ['saved-login'])
