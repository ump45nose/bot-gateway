import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from bot_gateway import config, router


class UrlHostRoutingTests(unittest.TestCase):
    def _cfg(self, tmp):
        root = Path(tmp)
        for name, val in [
            ('admin', 'admin-secret'),
            ('bot', '12345:REAL_BOT_TOKEN'),
            ('hook', 'hook-secret'),
            ('fav', '12345:FAV_KEY'),
            ('mp', '12345:MP_KEY'),
        ]:
            (root / name).write_text(val)
        cfg_path = root / 'gateway.toml'
        cfg_path.write_text(f'''
admin_token_file = "{root / 'admin'}"
[bots.notice]
token_file = "{root / 'bot'}"
allowed_users = [100]
[apps.favsync]
mode = "webhook"
endpoint = "http://127.0.0.1:18082/v1/telegram/crawl/webhook"
secret_file = "{root / 'hook'}"
[apps.moviepilot]
mode = "poll"
[[bindings]]
name = "notice-favsync"
bot = "notice"
app = "favsync"
credential_file = "{root / 'fav'}"
command_prefix = "tg"
commands = ["crawl", "laowang", "laowang_status", "laowang_pwd", "laowang_retry"]
telegram_links = true
date_ranges = true
url_hosts = ["laowang.vip", "www.laowang.vip"]
[[bindings]]
name = "notice-moviepilot"
bot = "notice"
app = "moviepilot"
credential_file = "{root / 'mp'}"
command_prefix = "mp"
default = true
''')
        return config.load(cfg_path)

    def _msg(self, text):
        return {'update_id': 1, 'message': {'message_id': 1, 'from': {'id': 100}, 'chat': {'id': 100}, 'text': text}}

    def test_bare_laowang_urls_route_to_favsync_not_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = self._cfg(tmp)
            store = Mock()
            store.conversation.return_value = None
            store.bot.return_value = {}
            for text in (
                'https://laowang.vip/thread-3436919-1-1.html',
                'https://laowang.vip/thread-3436919-1-1.html mypass123',
                'https://www.laowang.vip/forum.php?mod=viewthread&tid=3436919',
            ):
                binding, reason, _ = router.choose(cfg, store, 'notice', self._msg(text))
                self.assertEqual((binding, reason), ('notice-favsync', 'content_route'), text)
            # Normal URLs still go to default route; t.me still goes to favsync
            binding, reason, _ = router.choose(cfg, store, 'notice', self._msg('https://example.com/a'))
            self.assertEqual((binding, reason), ('notice-moviepilot', 'default_route'))
            binding, reason, _ = router.choose(cfg, store, 'notice', self._msg('https://t.me/somechan'))
            self.assertEqual((binding, reason), ('notice-favsync', 'content_route'))
            # Credentials or bare root rejected from url_hosts
            binding, reason, _ = router.choose(cfg, store, 'notice', self._msg('https://user@laowang.vip/thread-1-1-1.html'))
            self.assertEqual((binding, reason), ('notice-moviepilot', 'default_route'))


if __name__ == '__main__':
    unittest.main()
