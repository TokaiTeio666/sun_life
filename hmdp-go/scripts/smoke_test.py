"""5 个 Go 微服务的端到端冒烟测试：全部经 nginx 网关调用，覆盖每个服务的主要链路与服务间调用（含 WebSocket 私信）。

用法（需要 docker compose 已启动全套服务）：
    python hmdp-go/scripts/smoke_test.py --base http://localhost:8081 \
        --redis-container hmdp-redis --pg-container hmdp-postgres

只依赖标准库。验证码从 Redis 读取（模拟短信），点赞回写 / 库存结果从 PostgreSQL 核对。
"""
import argparse
import base64
import datetime as dt
import json
import os
import random
import socket
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

args = None
failures = []


def call(method, path, token=None, body=None, raw=None, headers=None):
    data = None
    hdrs = dict(headers or {})
    if body is not None:
        data = json.dumps(body).encode()
        hdrs["Content-Type"] = "application/json"
    if raw is not None:
        data = raw
    if token:
        hdrs["authorization"] = token
    req = urllib.request.Request(args.base + path, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            text = resp.read().decode()
            return resp.status, (json.loads(text) if text else None)
    except urllib.error.HTTPError as e:
        text = e.read().decode()
        try:
            return e.code, json.loads(text) if text else None
        except ValueError:
            return e.code, text


def check(name, cond, detail=""):
    print(("  [OK]   " if cond else "  [FAIL] ") + name + ("" if cond else f"  -> {detail}"))
    if not cond:
        failures.append(name)


def sh(container, *cmd):
    return subprocess.run(["docker", "exec", container, *cmd], capture_output=True, text=True, check=True).stdout.strip()


def redis(*cmd):
    return sh(args.redis_container, "redis-cli", *cmd)


def sql(q):
    return sh(args.pg_container, "psql", "-U", "postgres", "-d", "hmdp", "-tAc", q)


def login(phone):
    redis("DEL", f"limit:code:phone:{phone}")
    status, r = call("POST", f"/user/code?phone={phone}")
    assert status == 200 and r["success"], r
    code = redis("GET", f"login:code:{phone}")
    status, r = call("POST", "/user/login", body={"phone": phone, "code": code})
    assert r["success"], r
    token = r["data"]
    _, me = call("GET", "/user/me", token)
    return token, me["data"]["id"]


class WSClient:
    """最小 WebSocket 客户端（标准库实现），只用于冒烟测试：握手 + 文本帧 + ping。"""

    def __init__(self, base, token, timeout=5):
        u = urllib.parse.urlsplit(base)
        host = u.hostname
        port = u.port or (443 if u.scheme == "https" else 80)
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.f = self.sock.makefile("rb")
        key = base64.b64encode(os.urandom(16)).decode()
        path = "/im/ws?token=" + urllib.parse.quote(token)
        req = (f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
               "Upgrade: websocket\r\nConnection: Upgrade\r\n"
               f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n")
        self.sock.sendall(req.encode())
        status = self.f.readline().decode()
        if "101" not in status:
            raise RuntimeError(f"WebSocket 握手失败: {status.strip()}")
        while self.f.readline() not in (b"\r\n", b""):
            pass

    def send_text(self, obj):
        payload = json.dumps(obj).encode()
        n = len(payload)
        head = bytearray([0x81])
        if n <= 125:
            head.append(0x80 | n)
        elif n <= 0xFFFF:
            head += bytes([0x80 | 126]) + struct.pack(">H", n)
        else:
            head += bytes([0x80 | 127]) + struct.pack(">Q", n)
        mask = os.urandom(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(head) + mask + masked)

    def _send_frame(self, opcode, payload=b""):
        n = len(payload)
        head = bytearray([0x80 | opcode])
        if n <= 125:
            head.append(0x80 | n)
        else:
            head += bytes([0x80 | 126]) + struct.pack(">H", n)
        mask = os.urandom(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(head) + mask + masked)

    def recv_json(self):
        while True:
            h = self.f.read(2)
            if len(h) < 2:
                raise RuntimeError("WebSocket 已断开")
            opcode = h[0] & 0x0F
            n = h[1] & 0x7F
            if n == 126:
                n = struct.unpack(">H", self.f.read(2))[0]
            elif n == 127:
                n = struct.unpack(">Q", self.f.read(8))[0]
            if h[1] & 0x80:
                mask = self.f.read(4)
            else:
                mask = None
            payload = self.f.read(n)
            if mask:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if opcode == 0x9:  # ping → pong
                self._send_frame(0xA, payload)
                continue
            if opcode == 0x8:  # close
                raise RuntimeError("WebSocket 被服务端关闭")
            if opcode == 0x1:
                return json.loads(payload.decode())

    def close(self):
        try:
            self.f.close()
        finally:
            self.sock.close()


def main():
    print("== 网关")
    status, _ = call("GET", "/internal/users?ids=1")
    check("/internal/** 不对外暴露（404）", status == 404, status)
    status, _ = call("GET", "/no-such-service/x")
    check("未知路径 404", status == 404, status)

    print("== shop-service")
    _, r = call("GET", "/shop-type/list")
    check("商铺类型列表", r["success"] and len(r["data"]) > 0, r)
    _, r1 = call("GET", "/shop/1")
    _, r2 = call("GET", "/shop/1")
    check("商铺详情（回源 + 缓存命中）", r1["success"] and r1["data"]["id"] == 1 and r1 == r2, r1)
    check("缓存已写入 Redis", redis("EXISTS", "cache:shop:1") == "1")
    _, r = call("GET", "/shop/987654321")
    check("不存在的商铺被布隆过滤器拦截", not r["success"] and r["errorMsg"] == "店铺不存在！", r)
    check("布隆拦截不写空值缓存", redis("EXISTS", "cache:shop:987654321") == "0")
    _, r = call("GET", "/shop/of/type?typeId=1&current=1")
    check("按类型分页", r["success"] and len(r["data"]) > 0, r)
    redis("GEOADD", "shop:geo:1", "120.149192", "30.316078", "1")
    _, r = call("GET", "/shop/of/type?typeId=1&current=1&x=120.149993&y=30.334229")
    check("附近商铺（GEO，带距离）", r["success"] and r["data"] and "distance" in r["data"][0], r)
    _, r = call("GET", "/shop/of/name?name=%E8%8C%B6&current=1")
    check("按名称搜索", r["success"], r)
    name = "冒烟测试店-" + uuid.uuid4().hex[:6]
    _, r = call("PUT", "/shop", body={"id": 1, "name": name})
    _, r = call("GET", "/shop/1")
    check("更新店铺后缓存失效（读到新值）", r["data"]["name"] == name, r)

    print("== user-service")
    phone1 = "138" + str(random.randint(10000000, 99999999))
    phone2 = "139" + str(random.randint(10000000, 99999999))
    status, _ = call("GET", "/user/me")
    check("未登录访问受保护接口 401", status == 401, status)
    _, r = call("POST", "/user/code?phone=123")
    check("手机号格式校验", not r["success"], r)
    t1, u1 = login(phone1)
    t2, u2 = login(phone2)
    check("验证码登录 + 登录态", u1 > 0 and u2 > 0 and u1 != u2)
    _, r = call("POST", "/user/sign", t1)
    _, r = call("GET", "/user/sign/count", t1)
    check("签到 + 连续签到天数", r["success"] and r["data"] >= 1, r)
    _, r = call("GET", f"/user/{u1}", t2)
    check("查询用户", r["data"]["id"] == u1, r)

    print("== blog-service（含调用 user-service）")
    _, r = call("PUT", f"/follow/{u1}/true", t2)
    check("关注", r["success"], r)
    _, r = call("GET", f"/follow/or/not/{u1}", t2)
    check("是否关注（GET，前端用法）", r["data"] is True, r)
    _, r = call("POST", "/blog", t1, body={"shopId": 1, "title": "冒烟测试", "images": "/imgs/blogs/blog1.jpg", "content": "正文"})
    check("发布笔记", r["success"], r)
    blog_id = r["data"]
    _, r = call("GET", f"/blog/{blog_id}", t2)
    check("笔记详情带作者（user-service 内部接口）", r["success"] and r["data"].get("name") and r["data"]["isLike"] is False, r)
    _, r = call("PUT", f"/blog/like/{blog_id}", t2)
    _, r = call("GET", f"/blog/{blog_id}", t2)
    check("点赞后 isLike=true", r["data"]["isLike"] is True, r)
    _, r = call("GET", f"/blog/likes/{blog_id}", t1)
    check("点赞用户 Top5", [u["id"] for u in r["data"]] == [u2], r)
    liked = ""
    for _ in range(20):
        liked = sql(f"SELECT liked FROM tb_blog WHERE id = {blog_id}")
        if liked == "1":
            break
        time.sleep(0.5)
    check("点赞数异步回写 DB", liked == "1", liked)
    items = []
    for _ in range(20):  # Kafka 异步分发
        _, r = call("GET", f"/blog/of/follow?lastId={int(time.time() * 1000) + 1000}", t2)
        items = (r.get("data") or {}).get("list") or []
        if any(b["id"] == blog_id for b in items):
            break
        time.sleep(0.5)
    check("关注 Feed 收到笔记（Kafka 分发）", any(b["id"] == blog_id for b in items), r)
    _, r = call("GET", "/blog/hot?current=1")
    check("热门笔记（匿名）", r["success"] and isinstance(r["data"], list), r)
    _, r = call("GET", f"/blog/uv/{blog_id}", t1)
    check("笔记 UV", r["data"] >= 1, r)
    _, r = call("GET", f"/follow/common/{u1}", t2)
    check("共同关注", r["success"] and isinstance(r["data"], list), r)
    boundary = "----smoke" + uuid.uuid4().hex
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.png\"\r\n"
            f"Content-Type: image/png\r\n\r\n").encode() + b"\x89PNG\r\n" + f"\r\n--{boundary}--\r\n".encode()
    _, r = call("POST", "/upload/blog", t1, raw=body, headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
    check("上传图片", r["success"] and r["data"].startswith("/blogs/"), r)
    _, r2 = call("GET", f"/upload/blog/delete?name={r['data']}", t1)
    check("删除图片", r2["success"], r2)

    print("== im-service（私信 + WebSocket）")
    ws2 = WSClient(args.base, t2)
    try:
        ready = ws2.recv_json()
        check("WebSocket 连接就绪", ready.get("type") == "ready" and ready.get("userId") == u2, ready)
        cid = "smoke-" + uuid.uuid4().hex
        _, r = call("POST", "/im/messages", t1,
                    body={"toUserId": u2, "content": "冒烟私信", "clientMsgId": cid})
        check("发送私信", r["success"] and r["data"]["message"]["toId"] == u2, r)
        msg_id = r["data"]["message"]["id"]
        _, dup = call("POST", "/im/messages", t1,
                      body={"toUserId": u2, "content": "冒烟私信", "clientMsgId": cid})
        check("clientMsgId 幂等（重复提交不重复落库）",
              dup["success"] and dup["data"]["duplicate"] is True and dup["data"]["message"]["id"] == msg_id, dup)
        check("DB 只有一条消息", sql(
            f"SELECT count(*) FROM tb_im_message WHERE from_id = {u1} AND to_id = {u2} AND client_msg_id = '{cid}'") == "1")
        frame = ws2.recv_json()
        check("接收方 WebSocket 实时收到（Redis Pub/Sub 投递）",
              frame.get("type") == "message" and frame["message"]["id"] == msg_id, frame)
        _, r = call("GET", "/im/conversations", t2)
        convs = r.get("data") or []
        conv = next((c for c in convs if c["peer"]["id"] == u1), None)
        check("会话列表：对方昵称 + 最近消息 + 未读数",
              conv is not None and conv["peer"].get("nickName") and conv["lastContent"] == "冒烟私信"
              and conv["unread"] >= 1, convs)
        _, r = call("GET", f"/im/messages?peerId={u1}", t2)
        check("历史消息", any(m["id"] == msg_id for m in (r.get("data") or {}).get("list") or []), r)
        _, r = call("GET", "/im/unread", t2)
        check("未读总数", (r.get("data") or {}).get("total", 0) >= 1, r)
        _, r = call("POST", f"/im/conversations/{u1}/read", t2)
        _, r = call("GET", "/im/unread", t2)
        check("标记已读后未读清零", r["success"] and r["data"]["total"] == 0, r)
        _, r = call("POST", "/im/messages", t1, body={"toUserId": u1, "content": "x"})
        check("不能给自己发私信", not r["success"], r)
        _, r = call("POST", "/im/messages", t1, body={"toUserId": u2, "content": "   "})
        check("空消息被拒绝", not r["success"], r)
        cid2 = "smoke-" + uuid.uuid4().hex
        ws2.send_text({"type": "send", "toUserId": u1, "content": "WebSocket 回复", "clientMsgId": cid2})
        # 之前标记已读的广播（type=read）可能先到，跳过非 ack 帧
        ack = ws2.recv_json()
        while ack.get("type") != "ack":
            ack = ws2.recv_json()
        check("WebSocket 发送并收到 ack",
              ack.get("message", {}).get("toId") == u1, ack)
        _, r = call("GET", f"/im/messages?peerId={u2}", t1)
        check("WebSocket 发出的消息已落库",
              any(m["content"] == "WebSocket 回复" for m in (r.get("data") or {}).get("list") or []), r)
    finally:
        ws2.close()

    print("== im-service（500 人群 + 群已读）")
    group_name = "冒烟群-" + uuid.uuid4().hex[:6]
    _, r = call("POST", "/im/groups", t1, body={"name": group_name, "memberIds": [u2, u2, 0]})
    check("建群（自动去重并包含群主）",
          r["success"] and r["data"]["id"] > 0 and r["data"]["memberCount"] == 2
          and r["data"]["ownerId"] == u1 and r["data"]["myRole"] == "owner", r)
    gid = r["data"]["id"]
    check("DB 成员行正确", sql(
        f"SELECT count(*) FROM tb_im_group_member WHERE group_id = {gid} AND status = 1") == "2"
        and sql(f"SELECT owner_id FROM tb_im_group WHERE id = {gid}") == str(u1))

    _, r = call("POST", "/im/groups", t1,
                body={"name": group_name + "-上限", "memberIds": list(range(200001, 200501))})
    check("建群超过 500 人（创建者 + 500 成员 = 501）被拒绝", not r["success"], r)
    _, r = call("POST", f"/im/groups/{gid}/members", t1, body={"userIds": list(range(200001, 200500))})
    check("批量加人超过 500 上限整批拒绝且不落库", not r["success"] and sql(
        f"SELECT count(*) FROM tb_im_group_member WHERE group_id = {gid}") == "2", r)

    cid1 = "smoke-g-" + uuid.uuid4().hex
    _, g1 = call("POST", f"/im/groups/{gid}/messages", t1, body={"content": "群消息1", "clientMsgId": cid1})
    check("发送群消息", g1["success"] and g1["data"]["message"]["groupId"] == gid
          and g1["data"]["message"]["fromId"] == u1, g1)
    msg1_id = g1["data"]["message"]["id"]
    _, dup = call("POST", f"/im/groups/{gid}/messages", t1, body={"content": "群消息1", "clientMsgId": cid1})
    check("群消息 clientMsgId 幂等", dup["success"] and dup["data"]["duplicate"] is True
          and dup["data"]["message"]["id"] == msg1_id, dup)
    check("DB 群消息只有一条", sql(
        f"SELECT count(*) FROM tb_im_group_message WHERE group_id = {gid} AND client_msg_id = '{cid1}'") == "1")

    ws_g2 = WSClient(args.base, t2)
    try:
        ready = ws_g2.recv_json()
        check("群成员 WS ready 带 groupUnread",
              ready.get("type") == "ready" and ready.get("userId") == u2 and ready.get("groupUnread", 0) >= 1, ready)
        _, g2 = call("POST", f"/im/groups/{gid}/messages", t1,
                     body={"content": "群消息2", "clientMsgId": "smoke-g-" + uuid.uuid4().hex})
        msg2_id = g2["data"]["message"]["id"]
        frame = ws_g2.recv_json()
        while frame.get("type") != "group_message":
            frame = ws_g2.recv_json()
        check("群成员 WS 实时收到 group_message",
              frame["message"]["id"] == msg2_id and frame["message"]["groupId"] == gid, frame)

        _, r = call("GET", "/im/groups", t2)
        gl = next((g for g in (r.get("data") or []) if g["id"] == gid), None)
        check("群列表：最近消息 + 未读", gl is not None and gl["lastContent"] == "群消息2" and gl["unread"] >= 2, gl)
        _, r = call("GET", f"/im/groups/{gid}/messages", t2)
        msgs = r["data"]["list"]
        check("群历史含两条消息且非发送者不附回执",
              [m["id"] for m in msgs[-2:]] == [msg1_id, msg2_id] and "readCount" not in msgs[-1], r)
        _, r = call("GET", f"/im/groups/{gid}/messages", t1)
        own_msg = next(m for m in r["data"]["list"] if m["id"] == msg2_id)
        check("发送者历史消息初始 readCount=0 / audienceCount=1",
              own_msg.get("readCount") == 0 and own_msg.get("audienceCount") == 1, own_msg)

        _, r = call("POST", f"/im/groups/{gid}/read", t2, body={"lastReadMessageId": msg2_id})
        check("成员标记群已读", r["success"] and r["data"]["advanced"] is True
              and r["data"]["lastReadMessageId"] == msg2_id, r)
        frame = ws_g2.recv_json()
        while frame.get("type") != "group_read":
            frame = ws_g2.recv_json()
        check("同账号其他设备收到 group_read 同步",
              frame.get("userId") == u2 and frame.get("lastReadMessageId") == msg2_id, frame)
        _, r = call("GET", "/im/unread", t2)
        check("群未读清零，/im/unread 返回 total/private/group",
              r["data"]["group"] == 0 and r["data"]["total"] == r["data"]["private"], r)
        _, r = call("GET", f"/im/groups/{gid}/messages", t1)
        own_msg = next(m for m in r["data"]["list"] if m["id"] == msg2_id)
        check("已读后 readCount=1", own_msg.get("readCount") == 1 and own_msg.get("audienceCount") == 1, own_msg)

        _, r = call("POST", f"/im/groups/{gid}/read-counts", t1, body={"messageIds": [msg1_id, msg2_id]})
        counts = {x["messageId"]: x for x in (r.get("data") or [])}
        check("批量已读数量接口", counts.get(msg2_id, {}).get("readCount") == 1
              and counts.get(msg2_id, {}).get("audienceCount") == 1, r)
        _, r = call("POST", f"/im/groups/{gid}/read", t2, body={"lastReadMessageId": msg1_id})
        check("已读游标单调不回退", r["success"] and r["data"]["advanced"] is False
              and r["data"]["lastReadMessageId"] == msg2_id, r)
        check("DB 已读水位正确", sql(
            f"SELECT last_read_message_id FROM tb_im_group_member WHERE group_id = {gid} AND user_id = {u2}")
              == str(msg2_id))
        _, r = call("POST", f"/im/groups/{gid}/read", t2, body={"lastReadMessageId": 999999999})
        check("已读目标不存在/不属于本群被拒绝", not r["success"], r)

        _, r = call("GET", f"/im/groups/{gid}/messages/{msg2_id}/reads?type=read", t1)
        check("已读名单：发送者可查看且只含 u2",
              r["success"] and r["data"]["readCount"] == 1 and len(r["data"]["list"]) == 1
              and r["data"]["list"][0]["userId"] == u2, r)
        _, r = call("GET", f"/im/groups/{gid}/messages/{msg2_id}/reads?type=unread", t1)
        check("未读名单为空", r["success"] and len(r["data"]["list"]) == 0, r)
        _, r = call("GET", f"/im/groups/{gid}/messages/{msg2_id}/reads?type=read", t2)
        check("非发送者查看他人消息名单被拒绝", not r["success"], r)

        cid3 = "smoke-g-" + uuid.uuid4().hex
        ws_g2.send_text({"type": "group_send", "groupId": gid, "content": "WS群消息", "clientMsgId": cid3})
        ack = ws_g2.recv_json()
        while ack.get("type") != "ack":
            ack = ws_g2.recv_json()
        msg3_id = ack["message"]["id"]
        check("WS group_send 返回 ack", ack["message"]["groupId"] == gid
              and ack["message"]["content"] == "WS群消息", ack)
        _, r = call("GET", f"/im/groups/{gid}/messages", t1)
        check("WS 发出的群消息已落库", any(m["id"] == msg3_id for m in r["data"]["list"]), r)

        # 成员管理：u2 非群主不能加人；群主不能退群；加/踢/重新入群重置边界
        _, r = call("POST", f"/im/groups/{gid}/members", t2, body={"userIds": [u1]})
        check("普通成员无加人权限", not r["success"], r)
        _, r = call("POST", f"/im/groups/{gid}/leave", t1)
        check("群主不能直接退群", not r["success"], r)
        t3, u3 = login("137" + str(random.randint(10000000, 99999999)))
        _, r = call("POST", f"/im/groups/{gid}/members", t1, body={"userIds": [u3]})
        check("群主加人成功", r["success"] and r["data"]["memberCount"] == 3, r)
        _, r = call("DELETE", f"/im/groups/{gid}/members/{u3}", t1)
        check("踢人成功", r["success"] and r["data"]["memberCount"] == 2, r)
        _, r = call("GET", f"/im/groups/{gid}/messages", t3)
        check("被踢成员无法访问群历史", not r["success"], r)
        _, r = call("POST", f"/im/groups/{gid}/members", t1, body={"userIds": [u3]})
        check("重新入群成功且成员数正确", r["success"] and r["data"]["memberCount"] == 3, r)
        bounds = sql(
            f"SELECT join_message_id || '|' || last_read_message_id FROM tb_im_group_member "
            f"WHERE group_id = {gid} AND user_id = {u3}")
        check("重新入群边界/游标重置为当前最新消息",
              bounds == f"{msg3_id}|{msg3_id}", bounds)
        _, r = call("GET", f"/im/groups/{gid}/messages", t1)
        own_msg = next(m for m in r["data"]["list"] if m["id"] == msg2_id)
        check("新成员不进入旧消息的已读分母", own_msg.get("audienceCount") == 1, own_msg)
        _, r = call("GET", "/im/unread", t3)
        check("新成员不把旧消息算未读", r["data"]["group"] == 0, r)

        _, r = call("POST", f"/im/groups/{gid}/owner", t1, body={"userId": u2})
        check("转让群主", r["success"] and r["data"]["ownerId"] == u2 and r["data"]["myRole"] == "member", r)
        _, r = call("POST", f"/im/groups/{gid}/dissolve", t2)
        check("新群主解散群聊", r["success"], r)
        _, r = call("GET", f"/im/groups/{gid}/messages", t1)
        check("解散后拒绝访问群", not r["success"], r)

        _, r = call("GET", "/im/conversations", t2)
        check("/im/conversations 仍只返回私信", all("peerId" in c for c in (r.get("data") or [])), r)
    finally:
        ws_g2.close()

    print("== seckill-service")
    # 活动时间用数据库时钟：服务与 PG 都按 TZ=Asia/Shanghai 解释不带时区的时间，
    # 用运行脚本机器的本地时间（CI 上是 UTC）会差 8 小时，导致券已结束、下单失败。
    now = dt.datetime.strptime(sql("SELECT to_char(LOCALTIMESTAMP, 'YYYY-MM-DD\"T\"HH24:MI:SS')"), "%Y-%m-%dT%H:%M:%S")
    _, r = call("POST", "/voucher/seckill", body={
        "shopId": 1, "title": "冒烟秒杀券", "payValue": 100, "actualValue": 200, "stock": 2,
        "beginTime": (now - dt.timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S"),
        "endTime": (now + dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S")})
    check("新增秒杀券", r["success"], r)
    vid = r["data"]
    _, r = call("GET", "/voucher/list/1")
    check("店铺优惠券列表含库存", any(v["id"] == vid and v["stock"] == 2 for v in r["data"]), r)
    _, a = call("POST", f"/voucher-order/seckill/{vid}", t1)
    _, b = call("POST", f"/voucher-order/seckill/{vid}", t1)
    check("秒杀下单成功", a["success"] and a["data"] > 0, a)
    check("一人一单", not b["success"] and b["errorMsg"] == "不能重复下单", b)
    _, c = call("POST", f"/voucher-order/seckill/{vid}", t2)
    t3, _ = login("137" + str(random.randint(10000000, 99999999)))
    _, d = call("POST", f"/voucher-order/seckill/{vid}", t3)
    check("库存售罄", c["success"] and not d["success"] and d["errorMsg"] == "库存不足", d)
    if not a.get("success"):
        print(f"秒杀下单失败，后续订单检查无法进行。失败 {len(failures)} 项: {failures}")
        sys.exit(1)
    order_id = a["data"]
    status = 0
    for _ in range(20):
        _, r = call("GET", f"/voucher-order/status/{order_id}", t1)
        status = r["data"]
        if status == 1:
            break
        time.sleep(0.5)
    check("Kafka 异步落库，订单状态=1（未支付）", status == 1, status)
    _, r = call("POST", f"/voucher-order/pay/{order_id}", t1)
    _, r = call("GET", f"/voucher-order/status/{order_id}", t1)
    check("支付后状态=2", r["data"] == 2, r)
    check("DB 库存扣到 0（不超卖）", sql(f"SELECT stock FROM tb_seckill_voucher WHERE voucher_id = {vid}") == "0")
    orders = sql(f"SELECT count(*) FROM tb_voucher_order WHERE voucher_id = {vid}")
    check("DB 订单数 = 2", orders == "2", orders)

    # 超时关单：把 user2 的订单创建时间改到 1 小时前，等定时任务关单并回补库存
    sql(f"UPDATE tb_voucher_order SET create_time = LOCALTIMESTAMP - interval '1 hour' WHERE voucher_id = {vid} AND status = 1")
    st = ""
    # 关单任务每 60s 扫一轮（ORDER_TIMEOUT_SCAN_MS），要等满一个周期加余量，否则任务刚跑完时会误报失败
    for _ in range(160):
        st = sql(f"SELECT status FROM tb_voucher_order WHERE voucher_id = {vid} AND user_id = {u2}")
        if st == "4":
            break
        time.sleep(0.5)
    check("超时关单（status=4）", st == "4", st)
    time.sleep(0.5)
    check("关单回补 DB 与 Redis 库存", sql(f"SELECT stock FROM tb_seckill_voucher WHERE voucher_id = {vid}") == "1"
          and redis("GET", f"seckill:stock:{vid}") == "1")
    _, r = call("POST", f"/voucher-order/seckill/{vid}", t3)
    check("回补后售罄标记已清除，可再次下单", r["success"], r)

    print("== 退出登录（广播让其他服务的本地登录态失效）")
    call("GET", f"/blog/of/me", t1)  # blog-service 缓存一次 t1 的登录态
    call("POST", "/user/logout", t1)
    time.sleep(0.3)
    status, _ = call("GET", "/blog/of/me", t1)
    check("退出后其他服务立即拒绝该 token（401）", status == 401, status)

    print()
    if failures:
        print(f"失败 {len(failures)} 项: {failures}")
        sys.exit(1)
    print("全部通过")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="http://localhost:8081")
    p.add_argument("--redis-container", default="hmdp-redis")
    p.add_argument("--pg-container", default="hmdp-postgres")
    args = p.parse_args()
    main()
