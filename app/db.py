"""SQLite 持久层：薄片、图组（staging/active/retired）、图片、圈注。

并发模型（修复同薄片「登记圈注」与「启用新组」竞争）：
- 每张薄片一把进程内锁，串行化该薄片上的「登记圈注 / 启用图组」；
  先提交的一方成为后到一方必须核对的状态，锁按薄片隔离，不跨薄片互斥。
- 覆盖核对走只读事务、不持 SQLite 写锁；仅最后一小段状态翻转 / 插入用
  BEGIN IMMEDIATE 写事务，杜绝两连接读锁升级写锁时相互死锁。
- 配合 WAL：读路径（取图、列表）从不加薄片锁、不阻塞写，核对覆盖期间
  学生照常取图，其他薄片的登记也无需等待。
"""
from __future__ import annotations

import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from .geometry import GeometryError, ImageFootprint, Rect, validate_rotation, validate_scale

SCHEMA = """
CREATE TABLE IF NOT EXISTS sections (
    section_id TEXT PRIMARY KEY,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS groups (
    group_id   TEXT PRIMARY KEY,
    section_id TEXT NOT NULL REFERENCES sections(section_id),
    status     TEXT NOT NULL CHECK (status IN ('staging', 'active', 'retired')),
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS images (
    image_id   TEXT PRIMARY KEY,
    group_id   TEXT NOT NULL REFERENCES groups(group_id),
    section_id TEXT NOT NULL,
    filename   TEXT NOT NULL,
    x0         REAL NOT NULL,
    y0         REAL NOT NULL,
    scale      REAL NOT NULL,
    rotation   INTEGER NOT NULL,
    width_px   INTEGER NOT NULL,
    height_px  INTEGER NOT NULL,
    seq        INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS annotations (
    section_id    TEXT NOT NULL REFERENCES sections(section_id),
    annotation_no TEXT NOT NULL,
    x_min         REAL NOT NULL,
    y_min         REAL NOT NULL,
    x_max         REAL NOT NULL,
    y_max         REAL NOT NULL,
    group_id      TEXT NOT NULL,
    image_id      TEXT,
    created_at    TEXT NOT NULL,
    PRIMARY KEY (section_id, annotation_no)
);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


# 测试钩子：覆盖核对开始前的阻塞回调（生产环境恒为 None，零开销）
_coverage_gate = None


class CoverageError(Exception):
    """启用新图组时存在无法由单张新图裁全的圈注。"""

    def __init__(self, annotation_nos: list[str]):
        self.annotation_nos = annotation_nos
        super().__init__(f"以下圈注无法由单张新图盖全: {annotation_nos}")


class Database:
    def __init__(self, db_path: str | Path, data_dir: str | Path):
        self.db_path = Path(db_path)
        self.data_dir = Path(data_dir)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        # 每张薄片一把串行锁：只串行化同薄片的登记/启用，不跨薄片互斥
        self._section_locks: dict[str, threading.RLock] = {}
        self._locks_guard = threading.Lock()
        self._init_schema()

    @contextmanager
    def _connect(self, *, immediate: bool = False):
        conn = sqlite3.connect(self.db_path, timeout=30)
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON")
            if immediate:
                # 立即取得写锁，避免 deferred 事务读锁升级写锁时的相互死锁
                conn.execute("BEGIN IMMEDIATE")
            with conn:
                yield conn
        finally:
            conn.close()

    def _section_lock(self, section_id: str) -> threading.RLock:
        with self._locks_guard:
            lock = self._section_locks.get(section_id)
            if lock is None:
                lock = threading.RLock()
                self._section_locks[section_id] = lock
            return lock

    def _init_schema(self) -> None:
        with self._connect() as conn:
            # WAL：读写不互相阻塞，覆盖核对期间取图/列表照常服务
            # （journal_mode 是数据库级持久设置，初始化一次即可）
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = NORMAL")
            conn.executescript(SCHEMA)

    # ---------- 薄片 ----------

    def create_section(self, section_id: str | None) -> dict:
        with self._connect() as conn:
            if section_id is None:
                section_id = new_id("sec")
            try:
                conn.execute(
                    "INSERT INTO sections(section_id, created_at) VALUES (?, ?)",
                    (section_id, _now()),
                )
            except sqlite3.IntegrityError as exc:
                raise ValueError(f"薄片 {section_id} 已存在") from exc
        self.data_dir.mkdir(parents=True, exist_ok=True)
        (self.data_dir / section_id).mkdir(exist_ok=True)
        return {"section_id": section_id}

    def list_sections(self) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute("SELECT section_id, created_at FROM sections ORDER BY created_at").fetchall()
        return [dict(r) for r in rows]

    def get_section_detail(self, section_id: str) -> dict | None:
        with self._connect() as conn:
            sec = conn.execute(
                "SELECT section_id, created_at FROM sections WHERE section_id = ?",
                (section_id,),
            ).fetchone()
            if sec is None:
                return None
            groups = conn.execute(
                "SELECT group_id, status, created_at FROM groups WHERE section_id = ? ORDER BY created_at",
                (section_id,),
            ).fetchall()
            annos = conn.execute(
                "SELECT annotation_no, x_min, y_min, x_max, y_max, group_id, image_id "
                "FROM annotations WHERE section_id = ? ORDER BY annotation_no",
                (section_id,),
            ).fetchall()
        return {
            "section_id": sec["section_id"],
            "created_at": sec["created_at"],
            "groups": [dict(r) for r in groups],
            "active_group_id": next((r["group_id"] for r in groups if r["status"] == "active"), None),
            "annotations": [dict(r) for r in annos],
        }

    # ---------- 图组 ----------

    def create_group(self, section_id: str) -> dict:
        with self._connect() as conn:
            exists = conn.execute(
                "SELECT 1 FROM sections WHERE section_id = ?", (section_id,)
            ).fetchone()
            if exists is None:
                raise KeyError(f"薄片 {section_id} 不存在")
            group_id = new_id("grp")
            conn.execute(
                "INSERT INTO groups(group_id, section_id, status, created_at) VALUES (?, ?, 'staging', ?)",
                (group_id, section_id, _now()),
            )
        (self.data_dir / section_id / group_id).mkdir(parents=True, exist_ok=True)
        return {"group_id": group_id, "section_id": section_id, "status": "staging"}

    def get_group(self, group_id: str) -> sqlite3.Row | None:
        with self._connect() as conn:
            return conn.execute(
                "SELECT * FROM groups WHERE group_id = ?", (group_id,)
            ).fetchone()

    def list_images(self, group_id: str) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT image_id, group_id, section_id, x0, y0, scale, rotation, "
                "width_px, height_px, seq, filename FROM images WHERE group_id = ? ORDER BY seq",
                (group_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    def image_path(self, section_id: str, group_id: str, image_id: str) -> Path:
        return self.data_dir / section_id / group_id / f"{image_id}.png"

    def add_image(
        self,
        group_id: str,
        png_bytes: bytes,
        x0: float,
        y0: float,
        scale: float,
        rotation: int,
        width_px: int,
        height_px: int,
    ) -> dict:
        validate_scale(scale)
        validate_rotation(rotation)
        with self._connect() as conn:
            group = conn.execute(
                "SELECT * FROM groups WHERE group_id = ?", (group_id,)
            ).fetchone()
            if group is None:
                raise KeyError(f"图组 {group_id} 不存在")
            if group["status"] == "retired":
                raise ValueError("已退役图组不能再添加图片")
            image_id = new_id("img")
            seq_row = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) AS m FROM images WHERE group_id = ?",
                (group_id,),
            ).fetchone()
            filename = f"{image_id}.png"
            conn.execute(
                "INSERT INTO images(image_id, group_id, section_id, filename, x0, y0, scale, "
                "rotation, width_px, height_px, seq, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    image_id, group_id, group["section_id"], filename,
                    float(x0), float(y0), float(scale), int(rotation),
                    int(width_px), int(height_px), seq_row["m"] + 1, _now(),
                ),
            )
        path = self.image_path(group["section_id"], group_id, image_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(png_bytes)
        return {"image_id": image_id, "group_id": group_id, "filename": filename}

    def _footprints(self, conn: sqlite3.Connection, group_id: str) -> list[ImageFootprint]:
        rows = conn.execute(
            "SELECT * FROM images WHERE group_id = ? ORDER BY seq", (group_id,)
        ).fetchall()
        return [
            ImageFootprint(
                x0=r["x0"], y0=r["y0"], scale=r["scale"], rotation=r["rotation"],
                width_px=r["width_px"], height_px=r["height_px"],
            )
            for r in rows
        ]

    def active_group_id(self, conn: sqlite3.Connection, section_id: str) -> str | None:
        row = conn.execute(
            "SELECT group_id FROM groups WHERE section_id = ? AND status = 'active'",
            (section_id,),
        ).fetchone()
        return row["group_id"] if row else None

    def activate_group(self, group_id: str) -> dict:
        """整组换图：核对全部圈注可由单张新图裁全后才切换，否则原样保留。

        与同薄片的圈注登记共用一把薄片锁串行，保证「先入库的圈注必被本次
        启用核对；先完成的换组决定登记的核对组」。覆盖核对走只读事务，
        不持有 SQLite 写锁，其他薄片的登记无需等待；仅最后的状态翻转在
        短暂的 IMMEDIATE 写事务内完成。
        """
        # 先查出所属薄片（读路径，不持锁）
        with self._connect() as conn:
            group = conn.execute(
                "SELECT * FROM groups WHERE group_id = ?", (group_id,)
            ).fetchone()
        if group is None:
            raise KeyError(f"图组 {group_id} 不存在")

        with self._section_lock(group["section_id"]):
            # ---- 只读阶段：状态判定 + 覆盖核对（不持写锁）----
            with self._connect() as conn:
                group = conn.execute(
                    "SELECT * FROM groups WHERE group_id = ?", (group_id,)
                ).fetchone()
                section_id = group["section_id"]
                if group["status"] == "active":
                    # 仍在用：再启用不算一次切换
                    return {"group_id": group_id, "status": "active", "switched": False}
                if group["status"] == "retired":
                    raise ValueError("已退役图组不能重新启用")

                footprints = self._footprints(conn, group_id)
                if not footprints:
                    raise ValueError("空图组不能启用")

                anno_rows = conn.execute(
                    "SELECT annotation_no, x_min, y_min, x_max, y_max "
                    "FROM annotations WHERE section_id = ?",
                    (section_id,),
                ).fetchall()
                rects = [
                    (r["annotation_no"], Rect(r["x_min"], r["y_min"], r["x_max"], r["y_max"]))
                    for r in anno_rows
                ]
                from .geometry import uncovered_annotations

                if _coverage_gate is not None:  # 测试钩子：模拟覆盖核对耗时
                    _coverage_gate()
                bad = uncovered_annotations(footprints, rects)
                if bad:
                    # 只读阶段，无任何写入，原 active 组保持不变
                    raise CoverageError(bad)

            # ---- 写入阶段：仅此处短暂持有写锁 ----
            # 薄片锁内无人能改本薄片状态，翻转前再确认一次组状态即可。
            with self._connect(immediate=True) as conn:
                fresh = conn.execute(
                    "SELECT status FROM groups WHERE group_id = ?", (group_id,)
                ).fetchone()
                if fresh is None or fresh["status"] != "staging":  # 理论不可达
                    raise RuntimeError(f"图组 {group_id} 状态在核对期间发生变化")
                previous_active = self.active_group_id(conn, section_id)
                conn.execute(
                    "UPDATE groups SET status = 'retired' "
                    "WHERE section_id = ? AND status = 'active'",
                    (section_id,),
                )
                conn.execute(
                    "UPDATE groups SET status = 'active' WHERE group_id = ?", (group_id,)
                )
        return {
            "group_id": group_id,
            "status": "active",
            "switched": True,
            "previous_group_id": previous_active,
            "checked_annotations": len(rects),
        }

    # ---------- 圈注 ----------

    def add_annotation(
        self, section_id: str, annotation_no: str, rect: Rect,
    ) -> dict:
        # 与同薄片的启用新组串行：拿到锁时看到的 active 组就是要核对的现用组，
        # 若换组先完成则按新组核对，盖不全直接拒绝、圈注不入库。
        with self._section_lock(section_id):
            # ---- 只读阶段：找现用组、核对覆盖（不持写锁）----
            with self._connect() as conn:
                sec = conn.execute(
                    "SELECT 1 FROM sections WHERE section_id = ?", (section_id,)
                ).fetchone()
                if sec is None:
                    raise KeyError(f"薄片 {section_id} 不存在")
                active_id = self.active_group_id(conn, section_id)
                if active_id is None:
                    raise RuntimeError("该薄片还没有现用（active）图组，无法登记圈注")
                footprints = self._footprints(conn, active_id)
                from .geometry import choose_best_image

                best = choose_best_image(footprints, rect)
                if best is None:
                    raise CoverageError([annotation_no])
                dup = conn.execute(
                    "SELECT 1 FROM annotations WHERE section_id = ? AND annotation_no = ?",
                    (section_id, annotation_no),
                ).fetchone()
                if dup is not None:
                    raise ValueError(f"圈注号 {annotation_no} 在该薄片下已存在")
                # 取命中图片的 image_id（按元数据顺序对应）
                img_rows = conn.execute(
                    "SELECT image_id, x0, y0, scale, rotation, width_px, height_px "
                    "FROM images WHERE group_id = ? ORDER BY seq",
                    (active_id,),
                ).fetchall()
                image_id = None
                for r, fp in zip(img_rows, footprints):
                    if fp is best:
                        image_id = r["image_id"]
                        break

            # ---- 写入阶段：薄片锁内状态不会变，短暂持写锁插入 ----
            try:
                with self._connect(immediate=True) as conn:
                    conn.execute(
                        "INSERT INTO annotations(section_id, annotation_no, x_min, y_min, x_max, y_max, "
                        "group_id, image_id, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                        (
                            section_id, annotation_no, rect.x_min, rect.y_min,
                            rect.x_max, rect.y_max, active_id, image_id, _now(),
                        ),
                    )
            except sqlite3.IntegrityError as exc:
                # 兜底：同圈注号并发登记（同薄片锁已串行，正常不可达）
                raise ValueError(f"圈注号 {annotation_no} 在该薄片下已存在") from exc
        return {
            "section_id": section_id,
            "annotation_no": annotation_no,
            "rect": rect.__dict__,
            "active_group_id": active_id,
            "covered_by_image_id": image_id,
        }

    def list_annotations(self, section_id: str) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT annotation_no, x_min, y_min, x_max, y_max, group_id, image_id "
                "FROM annotations WHERE section_id = ? ORDER BY annotation_no",
                (section_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_annotation(self, section_id: str, annotation_no: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM annotations WHERE section_id = ? AND annotation_no = ?",
                (section_id, annotation_no),
            ).fetchone()
            return dict(row) if row else None

    def resolve_crop(
        self, section_id: str, annotation_no: str,
    ) -> tuple[dict, ImageFootprint, dict, tuple[int, int, int, int]]:
        """返回 (圈注行, 命中图片行, 图片元数据 dict, 转正图上的裁剪窗口)。"""
        with self._connect() as conn:
            anno = conn.execute(
                "SELECT * FROM annotations WHERE section_id = ? AND annotation_no = ?",
                (section_id, annotation_no),
            ).fetchone()
            if anno is None:
                raise KeyError(f"圈注 {annotation_no} 不存在")
            active_id = self.active_group_id(conn, section_id)
            if active_id is None:
                raise RuntimeError("该薄片没有现用（active）图组")
            img_rows = conn.execute(
                "SELECT * FROM images WHERE group_id = ? ORDER BY seq", (active_id,)
            ).fetchall()
            footprints = [
                ImageFootprint(
                    x0=r["x0"], y0=r["y0"], scale=r["scale"], rotation=r["rotation"],
                    width_px=r["width_px"], height_px=r["height_px"],
                )
                for r in img_rows
            ]
            target = Rect(anno["x_min"], anno["y_min"], anno["x_max"], anno["y_max"])
            from .geometry import choose_best_image

            best = choose_best_image(footprints, target)
            if best is None:
                # 理论上不可达：登记与启用都已校验盖全
                raise RuntimeError(f"现用图组无法盖全圈注 {annotation_no}（数据异常）")
            window = best.crop_pixel_window(target)
            best_row = next(r for r, fp in zip(img_rows, footprints) if fp is best)
            return dict(anno), best, dict(best_row), window
