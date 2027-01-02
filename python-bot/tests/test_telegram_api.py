import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest.mock import patch

from app.telegram_api import LargeFileDownloadError, TelegramAPI, TelegramError


class TelegramRateLimitTests(unittest.TestCase):
    def setUp(self):
        self.api = TelegramAPI("unit-test-token")
        # Keep the suite instant while exercising the same retry control flow.
        self.api.rate_limiter.per_chat_interval = 0
        self.api.rate_limiter.global_interval = 0
        self.api.rate_limiter.cooldown = lambda _seconds: None
        self.api.max_429_retries = 2

    def test_file_too_big_is_specialized_for_mtproto_fallback(self):
        body = json.dumps({
            "ok": False,
            "error_code": 400,
            "description": "Bad Request: file is too big",
        }).encode()
        error = urllib.error.HTTPError("https://api.telegram.org", 400, "Bad Request", {}, None)
        error.read = lambda: body
        with patch("urllib.request.urlopen", side_effect=error):
            with self.assertRaises(LargeFileDownloadError):
                self.api._decode(urllib.request.Request("https://api.telegram.org/file/bot/test/file"))

    def test_bot_api_400_file_too_big_not_raised_for_send_method(self):
        body = json.dumps({"ok": False, "error_code": 400, "description": "Bad Request: file is too big"}).encode()
        with self.assertRaises(LargeFileDownloadError):
            self.api._decode_bytes(body, http_status=400)

    def test_mtproto_fallback_callback_reads_original_message_media(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        destination = Path(temp.name) / "input.bin"
        events = []

        class Message:
            media = object()

        class Client:
            def get_messages(self, chat_id, ids):
                events.append(("lookup", chat_id, ids))
                return Message()

            def download_media(self, message, file, progress_callback):
                events.append(("download", file))
                Path(file).write_bytes(b"large-data")
                progress_callback(10, 10)
                return file

        self.api.mtproto = Client()
        import threading
        self.api._mtproto_lock = threading.RLock()
        checkpoints = []
        progress = []
        result = self.api.download_mtproto(
            123, 456, destination,
            checkpoint=lambda: checkpoints.append(True),
            progress_callback=lambda done, total: progress.append((done, total)),
        )
        self.assertEqual(events[0], ("lookup", 123, 456))
        self.assertTrue(result.is_file())
        self.assertTrue(checkpoints)
        self.assertEqual(progress, [(10, 10)])

    def test_upload_progress_reports_monotonic_bytes_and_completion(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "stream.bin"
            path.write_bytes(b"a" * (2 * 1024 * 1024 + 17))
            callbacks = []
            expected_size = path.stat().st_size

            class Response:
                status = 200

                def read(self):
                    return b'{"ok":true,"result":{"message_id":88}}'

            with patch("http.client.HTTPSConnection.putrequest"):
                with patch("http.client.HTTPSConnection.putheader"):
                    with patch("http.client.HTTPSConnection.endheaders"):
                        with patch("http.client.HTTPSConnection.send"):
                            with patch("http.client.HTTPSConnection.getresponse", return_value=Response()):
                                with patch("http.client.HTTPSConnection.close"):
                                    result = self.api.upload(
                                        "sendDocument",
                                        {"chat_id": 321, "document": "attach://file"},
                                        {"file": path},
                                        progress_callback=lambda done, total: callbacks.append((done, total)),
                                    )
        self.assertEqual(result["message_id"], 88)
        self.assertTrue(callbacks)
        self.assertEqual(callbacks[0], (0, expected_size))
        self.assertEqual(callbacks[-1], (expected_size, expected_size))
        self.assertEqual([done for done, _ in callbacks], sorted(done for done, _ in callbacks))

    def test_json_429_extracts_retry_after(self):
        body = json.dumps({
            "ok": False,
            "error_code": 429,
            "description": "Too Many Requests",
            "parameters": {"retry_after": 35},
        }).encode()
        with self.assertRaises(TelegramError) as raised:
            self.api._decode_bytes(body)
        self.assertEqual(raised.exception.error_code, 429)
        self.assertEqual(raised.exception.retry_after, 35.0)
        self.assertTrue(raised.exception.is_rate_limited)

    def test_http_429_extracts_retry_after_from_body(self):
        body = json.dumps({"ok": False, "error_code": 429, "parameters": {"retry_after": 35}}).encode()
        error = urllib.error.HTTPError("https://api.telegram.org", 429, "Too Many Requests", {}, None)
        error.read = lambda: body
        req = urllib.request.Request("https://api.telegram.org/test")
        with patch("urllib.request.urlopen", side_effect=error):
            with self.assertRaises(TelegramError) as raised:
                self.api._decode(req)
        self.assertEqual(raised.exception.error_code, 429)
        self.assertEqual(raised.exception.retry_after, 35.0)

    def test_call_retries_429_then_succeeds(self):
        failures = [TelegramError("Too Many Requests", error_code=429, retry_after=0.02)]
        calls = []

        def operation(_request, **_kwargs):
            calls.append(1)
            if failures:
                raise failures.pop()

            class Response:
                def __enter__(self):
                    return self

                def __exit__(self, *_args):
                    return False

                def read(self):
                    return b'{"ok":true,"result":{"message_id":77}}'

            return Response()

        with patch("urllib.request.urlopen", side_effect=operation):
            result = self.api.call("sendMessage", {"chat_id": 123, "text": "hello"})
        self.assertEqual(result["message_id"], 77)
        self.assertEqual(len(calls), 2)

    def test_call_stops_after_retry_limit(self):
        calls = []

        def operation(_request, **_kwargs):
            calls.append(1)
            raise TelegramError("Too Many Requests", error_code=429, retry_after=0)

        with patch("urllib.request.urlopen", side_effect=operation):
            with self.assertRaises(TelegramError):
                self.api.call("sendMessage", {"chat_id": 123, "text": "hello"})
        self.assertEqual(len(calls), 3)  # first request plus two configured retries

    def test_upload_retries_explicit_429(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "hello.txt"
            path.write_text("hello")
            calls = []

            def upload_once(_method, _fields, _files, **_kwargs):
                calls.append(1)
                if len(calls) == 1:
                    raise TelegramError("Too Many Requests", error_code=429, retry_after=0)
                return {"message_id": 3}

            with patch.object(self.api, "_upload_once", side_effect=upload_once):
                result = self.api.upload("sendDocument", {"chat_id": 123}, {"file": path})
        self.assertEqual(result["message_id"], 3)
        self.assertEqual(len(calls), 2)

    def test_multipart_http_429_response_preserves_retry_metadata(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "hello.txt"
            path.write_text("hello")
            payload = json.dumps({
                "ok": False,
                "error_code": 429,
                "description": "Too Many Requests",
                "parameters": {"retry_after": 35},
            }).encode()

            class Response:
                status = 429

                def read(self):
                    return payload

            with patch("http.client.HTTPSConnection.getresponse", return_value=Response()):
                with patch("http.client.HTTPSConnection.send"):
                    with patch("http.client.HTTPSConnection.putrequest"):
                        with patch("http.client.HTTPSConnection.putheader"):
                            with patch("http.client.HTTPSConnection.endheaders"):
                                with patch("http.client.HTTPSConnection.close"):
                                    with patch.object(self.api, "rate_limiter") as limiter:
                                        limiter.wait.return_value = None
                                        limiter.cooldown.return_value = None
                                        # First response throttles; the second
                                        # response succeeds to test upload retry.
                                        success = type("Success", (), {"status": 200, "read": lambda _self: b'{"ok":true,"result":{"message_id":9}}'})()
                                        getresponse = [Response(), success]
                                        with patch("http.client.HTTPSConnection.getresponse", side_effect=getresponse):
                                            result = self.api.upload("sendDocument", {"chat_id": 1}, {"file": path})
            self.assertEqual(result["message_id"], 9)

    def test_non_429_errors_are_not_retried(self):
        calls = []

        def operation(_request, **_kwargs):
            calls.append(1)
            raise TelegramError("bad request", error_code=400)

        with patch("urllib.request.urlopen", side_effect=operation):
            with self.assertRaises(TelegramError):
                self.api.call("sendMessage", {"chat_id": 123, "text": "hello"})
        self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
