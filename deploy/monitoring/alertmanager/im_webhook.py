"""Alertmanager → IM 机器人的适配器（只依赖标准库）。

Alertmanager 原生 webhook 的报文是它自己的格式，飞书 / 企业微信 / 钉钉机器人各要各的格式，这里做转换：
    IM_TYPE         feishu / wecom / dingtalk；不设则不转发，只记录
    IM_WEBHOOK_URL  机器人地址（含 token，放在 .env，不要提交）
    IM_KEYWORD      钉钉 / 飞书机器人的「自定义关键词」安全设置，会加在消息开头

接口：
    POST /alert[?urgent=1]   Alertmanager webhook（urgent=1 的消息 @所有人）
    GET  /messages           最近 200 条格式化后的消息（演练脚本核对告警是否送达）
    GET  /-/healthy
"""
import collections
import datetime as dt
import json
import os
import sys
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

IM_TYPE = os.environ.get("IM_TYPE", "").lower()
IM_URL = os.environ.get("IM_WEBHOOK_URL", "")
IM_KEYWORD = os.environ.get("IM_KEYWORD", "")
TZ = dt.timezone(dt.timedelta(hours=8))

history = collections.deque(maxlen=200)
lock = threading.Lock()


def fmt_time(s):
    try:
        return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(TZ).strftime("%m-%d %H:%M:%S")
    except Exception:  # noqa: BLE001
        return s


def render(payload):
    """一个分组（同 alertname + voucher）渲染成一条消息。"""
    status = payload.get("status", "firing")
    common = payload.get("commonLabels", {})
    ann = payload.get("commonAnnotations", {})
    alerts = payload.get("alerts", [])
    head = "【已恢复】" if status == "resolved" else "【告警】"
    lines = [f"{IM_KEYWORD}{head}[{common.get('severity', '?')}] {common.get('alertname', '?')}（{len(alerts)} 条）"]
    for a in alerts[:10]:
        summary = a.get("annotations", {}).get("summary") or ann.get("summary", "")
        when = fmt_time(a.get("endsAt") if status == "resolved" else a.get("startsAt", ""))
        lines.append(f"- {summary}（{'恢复' if status == 'resolved' else '开始'}于 {when}）")
    if len(alerts) > 10:
        lines.append(f"- ……另有 {len(alerts) - 10} 条")
    if ann.get("description") and status != "resolved":
        lines.append(ann["description"])
    if ann.get("runbook_url"):
        lines.append(f"处理手册：{ann['runbook_url']}")
    return "\n".join(lines)


def im_body(text, urgent):
    if IM_TYPE == "feishu":
        if urgent:
            text = '<at user_id="all">所有人</at> ' + text
        return {"msg_type": "text", "content": {"text": text}}
    if IM_TYPE == "wecom":
        return {"msgtype": "text", "text": {"content": text, "mentioned_list": ["@all"] if urgent else []}}
    if IM_TYPE == "dingtalk":
        return {"msgtype": "text", "text": {"content": text}, "at": {"isAtAll": urgent}}
    return None


def forward(text, urgent):
    body = im_body(text, urgent)
    if not body or not IM_URL:
        return "skipped"
    req = urllib.request.Request(IM_URL, data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return f"HTTP {resp.status}"
    except Exception as e:  # noqa: BLE001
        return f"failed: {e}"


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, obj):
        data = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/-/healthy":
            return self._send(200, {"status": "ok"})
        if path == "/messages":
            with lock:
                return self._send(200, list(history))
        return self._send(404, {"error": "not found"})

    def do_POST(self):
        u = urlparse(self.path)
        if u.path != "/alert":
            return self._send(404, {"error": "not found"})
        n = int(self.headers.get("Content-Length", 0))
        try:
            payload = json.loads(self.rfile.read(n) or b"{}")
        except json.JSONDecodeError:
            return self._send(400, {"error": "bad json"})
        urgent = parse_qs(u.query).get("urgent") == ["1"]
        text = render(payload)
        result = forward(text, urgent)
        rec = {"receivedAt": dt.datetime.now(TZ).isoformat(timespec="seconds"), "urgent": urgent,
               "status": payload.get("status"), "alertname": payload.get("commonLabels", {}).get("alertname"),
               "severity": payload.get("commonLabels", {}).get("severity"), "text": text, "forward": result}
        with lock:
            history.append(rec)
        print(json.dumps(rec, ensure_ascii=False), flush=True)
        return self._send(200, {"ok": True})

    def log_message(self, *args):  # 访问日志由上面的 print 代替
        pass


def main():
    port = int(os.environ.get("PORT", "9095"))
    print(f"im-webhook 监听 :{port}，IM_TYPE={IM_TYPE or '未配置（只记录）'}", flush=True)
    sys.stdout.reconfigure(encoding="utf-8")
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
