"""并发自测：同一张薄片同时「登记圈注」与「启用新组」。

覆盖需求：
1. 圈注先入库 -> 启用新组必须核对它；盖不全则报圈注号并留用原组。
2. 换组先完成 -> 登记按新组核对；盖不全的圈注不得入库。
3. 并发启用同一组只算一次切换；仍在用再启用返回未切换；已退役拒绝启用。
4. 核对覆盖期间学生照常取图；其他薄片的登记不被阻塞。

TestClient 的门户把所有请求串行到单条事件循环线程，无法制造真实竞争，
故这里在后台线程启动真实 uvicorn，用多线程 HTTP 打并发。
"""
from __future__ import annotations

import io
import json
import random
import socket
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
import uvicorn
from PIL import Image

from app.main import create_app

# 仅原 active 组能盖全、新组盖不全的圈注（新组只覆盖 0..500）
FAR_RECT = {"x_min": 700, "y_min": 700, "x_max": 850, "y_max": 850}
# 新旧两组都能盖全的圈注
NEAR_RECT = {"x_min": 100, "y_min": 100, "x_max": 200, "y_max": 200}


def make_png(width: int, height: int, seed: int) -> bytes:
    im = Image.new("RGB", (width, height))
    px = im.load()
    for y in range(height):
        for x in range(width):
            px[x, y] = (x % 256, y % 256, seed % 256)
    buf = io.BytesIO()
    im.save(buf, format="PNG")
    return buf.getvalue()


# ---------------- 极简 multipart 上传（不引第三方依赖） ----------------

def _multipart(fields: dict, file_field: str, filename: str, content: bytes):
    boundary = f"----petro{uuid.uuid4().hex}"
    body = bytearray()
    for name, value in fields.items():
        body += f"--{boundary}\r\n".encode()
        body += f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode()
        body += f"{value}\r\n".encode()
    body += f"--{boundary}\r\n".encode()
    body += (
        f'Content-Disposition: form-data; name="{file_field}"; '
        f'filename="{filename}"\r\n'
        "Content-Type: image/png\r\n\r\n"
    ).encode()
    body += content
    body += f"\r\n--{boundary}--\r\n".encode()
    return boundary, bytes(body)


class Http:
    def __init__(self, base: str):
        self.base = base

    def _request(self, method: str, path: str, data=None, headers=None):
        req = urllib.request.Request(
            self.base + path, data=data, headers=headers or {}, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                # 保留 HTTPMessage：其 .get() 对头部名大小写不敏感
                return resp.status, resp.read(), resp.headers
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read(), exc.headers

    def post_json(self, path: str, payload: dict):
        raw = json.dumps(payload).encode()
        return self._request(
            "POST", path, data=raw, headers={"Content-Type": "application/json"}
        )

    def get(self, path: str):
        return self._request("GET", path)

    def post_empty(self, path: str):
        return self._request("POST", path, data=b"", headers={})

    def upload(self, group_id, x0, y0, scale, rotation, w, h, seed):
        boundary, body = _multipart(
            {"x0": x0, "y0": y0, "scale": scale, "rotation": rotation},
            "file", "p.png", make_png(w, h, seed),
        )
        status, raw, _ = self._request(
            "POST", f"/api/groups/{group_id}/images", data=body,
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        )
        assert status == 201, raw
        return json.loads(raw)


@pytest.fixture(scope="module")
def http(tmp_path_factory):
    from app import db as db_mod

    data_dir = tmp_path_factory.mktemp("petro") / "data"
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    config = uvicorn.Config(
        create_app(data_dir=str(data_dir)),
        host="127.0.0.1", port=port, log_level="warning",
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(
        target=server.run, kwargs={"sockets": [sock]}, daemon=True
    )
    thread.start()
    base = f"http://127.0.0.1:{port}"
    for _ in range(100):
        if server.started:
            break
        time.sleep(0.05)
    for _ in range(50):
        try:
            urllib.request.urlopen(base + "/health", timeout=1)
            break
        except Exception:
            time.sleep(0.1)
    yield Http(base)
    db_mod._coverage_gate = None
    server.should_exit = True
    thread.join(timeout=5)
    sock.close()


def section_with_active(http: Http, sid: str) -> str:
    """建薄片 + 一个覆盖 (0,0)..(1000,1000) 的 active 图组，返回组 id。"""
    status, _, _ = http.post_json("/api/sections", {"section_id": sid})
    assert status == 201
    _, raw, _ = http.post_empty(f"/api/sections/{sid}/groups")
    g = json.loads(raw)["group_id"]
    http.upload(g, 0, 0, 5.0, 0, 200, 200, 11)  # 全片
    status, raw, _ = http.post_empty(f"/api/groups/{g}/activate")
    assert status == 200 and json.loads(raw)["switched"] is True
    return g


def new_group(http: Http, sid: str) -> str:
    _, raw, _ = http.post_empty(f"/api/sections/{sid}/groups")
    return json.loads(raw)["group_id"]


def run_concurrently(fn_a, fn_b, rng: random.Random):
    """两个任务真正并行起跑，随机调换启动顺序，返回各自结果。

    各自使用独立单线程执行器（而非共享双线程池 + barrier），避免其中一个
    任务在 barrier 上空占服务器工作线程，导致另一个请求排队、竞争被串行化。
    """
    tasks = [fn_a, fn_b]
    rng.shuffle(tasks)
    with ThreadPoolExecutor(max_workers=1) as pa, ThreadPoolExecutor(max_workers=1) as pb:
        f1 = pa.submit(tasks[0])
        # 极小交错后再提交第二个，保留随机性又保证几乎同时在途
        time.sleep(0.002)
        f2 = pb.submit(tasks[1])
        return f1.result(30), f2.result(30)


def test_annotation_commits_first_blocks_switch(http):
    """圈注先入库：新组必须核对到它，盖不全 -> 422 报圈注号，原组留用。

    确定性构造「登记先提交」：圈注先按原 active 组入库，随后启用新组时
    必须把它纳入核对；并发层面的两种先后由压力测试随机覆盖。
    """
    sid = f"sec-first-{uuid.uuid4().hex[:8]}"
    g_old = section_with_active(http, sid)
    g_new = new_group(http, sid)
    http.upload(g_new, 0, 0, 2.0, 0, 250, 250, 66)  # 只盖 0..500

    status, raw, _ = http.post_json(
        f"/api/sections/{sid}/annotations",
        {"annotation_no": "M-FAR", **FAR_RECT},
    )
    assert status == 201, raw

    status, raw, _ = http.post_empty(f"/api/groups/{g_new}/activate")
    assert status == 422
    assert json.loads(raw)["annotation_nos"] == ["M-FAR"]

    # 原组保持 active，新组仍 staging，M-FAR 照常能取图
    status, raw, _ = http.get(f"/api/sections/{sid}")
    statuses = {g["group_id"]: g["status"] for g in json.loads(raw)["groups"]}
    assert statuses[g_old] == "active" and statuses[g_new] == "staging"
    status, _, headers = http.get(f"/api/sections/{sid}/annotations/M-FAR/image")
    assert status == 200 and headers["X-Group-Id"] == g_old


def test_switch_commits_first_annotation_validated_against_new_group(http):
    """换组先完成：登记按新组核对，盖不全 -> 422，圈注不得入库。

    确定性构造：先成功切换到只盖 0..500 的新组，再登记远处圈注必被拒。
    并发层面由压力测试保证两种先后都被覆盖。
    """
    sid = f"sec-second-{uuid.uuid4().hex[:8]}"
    section_with_active(http, sid)
    g_new = new_group(http, sid)
    http.upload(g_new, 0, 0, 2.0, 0, 250, 250, 66)  # 只盖 0..500

    status, raw, _ = http.post_empty(f"/api/groups/{g_new}/activate")
    assert status == 200 and json.loads(raw)["switched"] is True

    # 并发登记：远处圈注盖不全必被拒，近处圈注可入新组
    def register_far():
        return http.post_json(
            f"/api/sections/{sid}/annotations",
            {"annotation_no": "M-FAR", **FAR_RECT},
        )

    def register_near():
        return http.post_json(
            f"/api/sections/{sid}/annotations",
            {"annotation_no": "M-NEAR", **NEAR_RECT},
        )

    (c1, raw1, _), (c2, raw2, _) = run_concurrently(
        register_far, register_near, random.Random(2)
    )
    far_status = c1 if b"M-FAR" in raw1 else c2
    assert far_status == 422

    status, raw, _ = http.get(f"/api/sections/{sid}/annotations")
    nos = [a["annotation_no"] for a in json.loads(raw)]
    assert "M-FAR" not in nos and "M-NEAR" in nos

    status, raw, _ = http.post_json(
        f"/api/sections/{sid}/annotations",
        {"annotation_no": "M-NEAR2", **NEAR_RECT},
    )
    assert status == 201
    assert json.loads(raw)["active_group_id"] == g_new


def test_race_stress_both_orderings_never_leave_uncoverable(http):
    """并发风暴：随机提交顺序制造两种先后；任何已入库圈注必须始终能取到图。"""
    rng = random.Random(20261202)
    outcomes = {"switched": 0, "rejected": 0, "registered": 0, "refused": 0}
    lock = threading.Lock()
    stored: list[str] = []

    for i in range(30):
        sid = f"sec-stress-{i}-{uuid.uuid4().hex[:6]}"
        section_with_active(http, sid)
        g_new = new_group(http, sid)
        http.upload(g_new, 0, 0, 2.0, 0, 250, 250, 66)  # 只盖 0..500

        def activate():
            status, raw, _ = http.post_empty(f"/api/groups/{g_new}/activate")
            body = json.loads(raw)
            with lock:
                if status == 200 and body["switched"]:
                    outcomes["switched"] += 1
                elif status == 422:
                    outcomes["rejected"] += 1
                else:  # pragma: no cover
                    raise AssertionError(f"意外启用响应: {status} {raw}")

        def register():
            status, raw, _ = http.post_json(
                f"/api/sections/{sid}/annotations",
                {"annotation_no": "M-FAR", **FAR_RECT},
            )
            with lock:
                if status == 201:
                    outcomes["registered"] += 1
                    stored.append(sid)
                elif status == 422:
                    outcomes["refused"] += 1
                else:  # pragma: no cover
                    raise AssertionError(f"意外登记响应: {status} {raw}")

        run_concurrently(activate, register, rng)

    # 30 轮中两种先后都应实际出现过
    assert outcomes["switched"] > 0 and outcomes["rejected"] > 0
    assert outcomes["registered"] > 0 and outcomes["refused"] > 0

    # 不变式：所有入库圈注现在都必须能取到图（不会再出现缺图）
    assert stored
    for sid in stored:
        status, _, _ = http.get(f"/api/sections/{sid}/annotations/M-FAR/image")
        assert status == 200, sid


def test_concurrent_activation_of_same_group_switches_once(http):
    """并发启用同一 staging 组：只有一次 switched=True，其余看到已在用。"""
    sid = f"sec-act-{uuid.uuid4().hex[:8]}"
    section_with_active(http, sid)
    g_new = new_group(http, sid)
    http.upload(g_new, 0, 0, 5.0, 0, 200, 200, 77)  # 全片，可切换

    def activate(_):
        status, raw, _ = http.post_empty(f"/api/groups/{g_new}/activate")
        assert status == 200, raw
        return json.loads(raw)

    # 每个请求一个独立线程，全部同时发出，避免屏障空占服务器工作线程
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(activate, i) for i in range(4)]
        bodies = [f.result(30) for f in futures]

    assert sum(1 for b in bodies if b["switched"] is True) == 1
    assert sum(1 for b in bodies if b["switched"] is False) == 3

    # 已 active 再启用：明确返回未切换
    status, raw, _ = http.post_empty(f"/api/groups/{g_new}/activate")
    assert status == 200 and json.loads(raw)["switched"] is False

    # 旧组已退役：拒绝启用
    _, raw, _ = http.get(f"/api/sections/{sid}")
    old = next(
        g["group_id"]
        for g in json.loads(raw)["groups"]
        if g["group_id"] != g_new
    )
    status, _, _ = http.post_empty(f"/api/groups/{old}/activate")
    assert status == 409


def test_coverage_check_does_not_block_reads_or_other_sections(http):
    """核对覆盖期间：本薄片取图不阻塞，其他薄片的登记也不等待。"""
    from app import db as db_mod

    sid_a = f"sec-a-{uuid.uuid4().hex[:8]}"
    section_with_active(http, sid_a)
    http.post_json(
        f"/api/sections/{sid_a}/annotations",
        {"annotation_no": "M-01", **NEAR_RECT},
    )
    g_new = new_group(http, sid_a)
    http.upload(g_new, 0, 0, 5.0, 0, 200, 200, 88)

    sid_b = f"sec-b-{uuid.uuid4().hex[:8]}"
    section_with_active(http, sid_b)

    # 让激活的覆盖核对在服务器侧停住，制造确定的在途窗口
    entered = threading.Event()
    release = threading.Event()

    def gate():
        entered.set()
        assert release.wait(10), "覆盖核对卡住超时"

    db_mod._coverage_gate = gate
    try:
        with ThreadPoolExecutor(max_workers=3) as pool:
            f_act = pool.submit(
                lambda: http.post_empty(f"/api/groups/{g_new}/activate")
            )
            assert entered.wait(10), "激活未进入覆盖核对"

            # 核对进行中：本薄片学生照常取图（读路径不持薄片锁、WAL 不阻塞）
            f_img = pool.submit(
                lambda: http.get(f"/api/sections/{sid_a}/annotations/M-01/image")
            )
            # 其他薄片的登记不等待本薄片的核对
            f_other = pool.submit(
                lambda: http.post_json(
                    f"/api/sections/{sid_b}/annotations",
                    {"annotation_no": "M-B", **NEAR_RECT},
                )
            )
            status_img, _, _ = f_img.result(10)
            status_other, _, _ = f_other.result(10)

            release.set()
            status_act, raw_act, _ = f_act.result(15)
    finally:
        db_mod._coverage_gate = None

    assert status_img == 200
    assert status_other == 201
    assert status_act == 200 and json.loads(raw_act)["switched"] is True
