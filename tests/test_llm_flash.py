"""仅用测试数据，禁止读取部署配置或发起真实 HTTP 请求。"""
import importlib.util
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from pydantic import BaseModel


ROOT = Path(__file__).resolve().parents[1]


def _load(path):
    spec = importlib.util.spec_from_file_location("isolated_module", ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Result(BaseModel):
    reason: str


class IsolatedTest(unittest.TestCase):
    def setUp(self):
        legacy = dict(OPENAI_API_KEY="legacy", OPENAI_MODEL="other",
                      OPENAI_API_BASE="https://legacy.invalid/v1",
                      OPENAI_BASE_URL="https://legacy.invalid/v1",
                      OPENAI_ORG_ID="legacy", OPENAI_PROJECT_ID="legacy")
        self.enterContext(patch.dict(os.environ, legacy, clear=True))
        with patch("dotenv.load_dotenv"):
            self.llm = _load("core/llm.py")
        self.env = Path(self.enterContext(TemporaryDirectory())) / "deepseek.env"
        self.llm._DEEPSEEK_ENV = self.env


class FlashTests(IsolatedTest):
    def setUp(self):
        super().setUp()
        self.sdk = self.enterContext(patch.object(self.llm, "OpenAI"))
        self.http = self.enterContext(patch("httpx.Client"))
        self.create = self.sdk.return_value.chat.completions.create
        self.create.return_value.choices = [Mock()]
        self.create.return_value.choices[0].message.content = '{"reason":"ok"}'

    def test_config_beats_environment_and_constructor(self):
        os.environ["DEEPSEEK_API_KEY"] = "from-process"
        self.env.write_text("DEEPSEEK_API_KEY=from-file\n", encoding="utf-8")
        client = self.llm.LLMClient("legacy", "https://other.invalid", "other")
        args = self.sdk.call_args.kwargs
        self.assertEqual(args["api_key"], "from-file")
        self.assertEqual(args["base_url"], "https://api.deepseek.com")
        self.assertEqual(args["max_retries"], 0)
        self.http.assert_called_once_with(trust_env=False, follow_redirects=False)
        self.assertIs(args["http_client"], self.http.return_value)
        self.assertEqual(os.getenv("DEEPSEEK_API_KEY"), "from-process")
        client.chat([], temperature=0, max_tokens=12)
        self.assertEqual(self.create.call_args.kwargs["temperature"], 0)
        self.assertEqual(self.create.call_args.kwargs["max_tokens"], 12)

    def test_process_key_all_entrypoints(self):
        os.environ["DEEPSEEK_API_KEY"] = "from-process"
        self.llm.chat([])
        self.llm.simple_prompt("news")
        self.assertEqual(self.llm.structured_output([], Result).reason, "ok")
        self.sdk.assert_called_once()
        self.assertEqual(self.sdk.call_args.kwargs["api_key"], "from-process")
        self.assertEqual(self.create.call_count, 3)
        for call in self.create.call_args_list:
            self.assertEqual(call.kwargs["model"], "deepseek-flash")
            self.assertEqual(call.kwargs["extra_body"], {"thinking": {"type": "disabled"}})
        self.assertEqual(self.create.call_args.kwargs["response_format"], {"type": "json_object"})

    def test_invalid_config_never_uses_legacy(self):
        os.environ["DEEPSEEK_API_KEY"] = "  "
        for data in (None, b"", b"WRONG=value", b"DEEPSEEK_API_KEY= ", b"\xff"):
            if data is not None:
                self.env.write_bytes(data)
            with self.assertRaises(RuntimeError):
                self.llm.LLMClient().simple_prompt("news")
        self.sdk.assert_not_called()

    def test_production_pin_and_limit(self):
        os.environ["DEEPSEEK_FLASH_ONLY"] = "1"
        self.assertFalse(self.llm.LLMClient("old").is_available())
        self.sdk.assert_not_called()
        self.env.write_text("DEEPSEEK_API_KEY=placeholder", encoding="utf-8")
        client = self.llm.LLMClient()
        client.model = "other"
        client.chat([])
        self.assertEqual(self.create.call_args.kwargs["model"], "deepseek-flash")
        self.assertEqual(self.create.call_args.kwargs["max_tokens"], 2048)
        client.chat([], max_tokens=14000)
        self.assertEqual(self.create.call_args.kwargs["max_tokens"], 4096)

    def test_legacy_unchanged_when_absent(self):
        self.llm.simple_prompt("news")
        self.assertEqual(self.sdk.call_args.kwargs["api_key"], "legacy")
        self.assertEqual(self.sdk.call_args.kwargs["base_url"], "https://legacy.invalid/v1")
        self.assertEqual(self.create.call_args.kwargs["model"], "other")
        self.assertNotIn("max_retries", self.sdk.call_args.kwargs)
        self.assertNotIn("extra_body", self.create.call_args.kwargs)

    def test_errors_do_not_expose_provider_text_or_retry(self):
        os.environ["DEEPSEEK_API_KEY"] = "private"
        self.create.return_value.choices[0].message.content = '{"reason":["private"]}'
        with self.assertRaisesRegex(RuntimeError, r"^Invalid DeepSeek Flash structured response\.$"):
            self.llm.structured_output([], Result)
        self.create.side_effect = ValueError("private")
        with self.assertRaisesRegex(RuntimeError, r"^DeepSeek Flash request failed \(ValueError\)\.$"):
            self.llm.simple_prompt("private")
        self.assertEqual(self.create.call_count, 2)
        self.sdk.assert_called_once()

    def test_scanner_uses_local_news_after_failure(self):
        modules = {name: Mock() for name in ("core.db", "core.agent", "modules.monitor.repository",
                                            "modules.monitor.notifier", "modules.monitor.news_intel")}
        modules["core.llm"] = self.llm
        with patch.dict(sys.modules, modules):
            scanner = _load("modules/monitor/scanner.py")
        scanner.Tools.web_search.return_value = "news"
        scanner.build_fallback_reason.return_value = "local reason"
        scanner.summarize_symbol_news.return_value = {}
        self.create.side_effect = RuntimeError("failed")
        os.environ["DEEPSEEK_API_KEY"] = "from-process"
        with self.assertLogs(scanner.logger, "ERROR"):
            scanner.MonitorService._analyze_and_report(
                dict(symbol="ABC", name="ABC", market="US", chat_id=1),
                dict(pct_chg=4, price=1), "up")
        self.create.assert_called_once()
        self.assertIn("local reason", scanner.Notifier.send_telegram.call_args.args[1])


class SDKTests(IsolatedTest):
    def test_request_wire_format_no_retries_or_redirects(self):
        import httpx
        self.env.write_text("DEEPSEEK_API_KEY=synthetic\n", encoding="utf-8")
        client = self.llm.get_llm_client()
        self.addCleanup(client.client.close)
        for status in (503, 307):
            reply = httpx.Response(status, headers={"Location": "https://other.invalid"})
            with patch.object(httpx.HTTPTransport, "handle_request", return_value=reply) as transport:
                with self.assertRaises(RuntimeError):
                    self.llm.simple_prompt("test")
            transport.assert_called_once()
            request = transport.call_args.args[0]
            self.assertEqual(str(request.url), "https://api.deepseek.com/chat/completions")
            self.assertEqual(request.headers["authorization"], "Bearer synthetic")
            self.assertNotIn("legacy", str(request.headers))
            body = json.loads(request.content)
            self.assertEqual(body["model"], "deepseek-flash")
            self.assertEqual(body["thinking"], {"type": "disabled"})


if __name__ == "__main__":
    unittest.main()
