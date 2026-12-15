import os
import stat
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from cirro.auth import get_auth_info_from_config
from cirro.auth.device_code import _build_token_persistence, _PlainTokenFile
from cirro.config import Constants, UserConfig, load_user_config, save_user_config


class TestTokenStore(unittest.TestCase):
    def test_file_store_saves_atomically_and_privately(self):
        with tempfile.TemporaryDirectory() as tmp:
            location = str(Path(tmp, 'client.token.dat'))
            store = _build_token_persistence(location, 'file')
            self.assertIsInstance(store, _PlainTokenFile)
            store.save('{"access_token": "x"}')
            self.assertEqual(store.load(), '{"access_token": "x"}')
            self.assertEqual(stat.S_IMODE(os.stat(location).st_mode), 0o600)
            self.assertEqual(os.listdir(tmp), ['client.token.dat'])

    def test_unknown_store_in_the_config_is_refused(self):
        user_config = SimpleNamespace(auth_method='DeviceCodeAuth', auth_method_config={'token_store': 'cloud'})
        app_config = SimpleNamespace(user_config=user_config, region='r', client_id='c', auth_endpoint='e')
        with self.assertRaisesRegex(ValueError, 'token_store'):
            get_auth_info_from_config(app_config)

    def test_configuring_again_keeps_the_store(self):
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp, 'config.ini')
            config_path.write_text('[General]\nauth_method = ClientAuth\nbase_url = old.cirro.bio\n\n'
                                   '[ClientAuth]\nenable_cache = True\ntoken_store = file\n')
            with patch.object(Constants, 'config_path', config_path):
                save_user_config(UserConfig(auth_method='ClientAuth', auth_method_config={'enable_cache': True},
                                            base_url='new.cirro.bio', transfer_max_retries=None))
                saved = load_user_config()
        self.assertEqual(saved.base_url, 'new.cirro.bio')
        self.assertEqual(saved.auth_method_config, {'enable_cache': 'True', 'token_store': 'file'})
