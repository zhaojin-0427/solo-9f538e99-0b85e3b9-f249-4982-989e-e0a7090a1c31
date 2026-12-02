# 薄片圈注取图服务

岩样薄片复拍后，学生凭讲义上的**圈注号**仍能取到同一块矿物的近照。

- FastAPI 提供单张薄片的登记 / 换图 / 取图接口（交互式文档：`/docs`）
- SQLite 保存圈注、图组与在用（active）图组；PNG 文件落盘到数据目录
- 每张 PNG 登记三件几何信息：
  - 原图左上角在薄片坐标系中的微米坐标 `(x0, y0)`（X 向右、Y 向下，单位 μm）
  - 每像素微米数 `scale`（μm/px，越小分辨率越高）
  - 顺时针转正角度 `rotation`，仅允许 0 / 90 / 180 / 270 度
- 教师按薄片坐标登记矩形圈注，**必须有一张现用图能整块盖全**，否则拒绝登记
- 按圈注号取图：在能盖全的现用图中选 `scale` 最小（分辨率最高）的一张，
  转正后按圈注边界**向外取整**裁 PNG
- 整组换图：新图先以 staging 图组上传，期间登记 / 取图照常走原 active 组；
  启用新组时核对当时全部圈注，任一圈注无法从单张新图裁全，就返回圈注号
  并继续照用原组
- 同一张薄片上「登记圈注」与「启用新组」并发安全：按薄片串行，先提交的
  一方决定后到一方核对的图组——圈注先入库则启用必须核对它（盖不全就报
  圈注号、留用原组）；换组先完成则登记按新组核对（盖不全的圈注不入库）。
  并发启用同一组只算一次切换，仍在用再启用返回 `switched=false`，已退役
  拒绝启用。覆盖核对期间取图不阻塞，其他薄片的登记也互不等待

## 目录

```
app/            FastAPI 服务（几何换算、SQLite、接口）
tests/          端到端自测（含像素探针验证转正/裁图几何）
scripts/        生成 /docs 演示用 PNG 与演示数据
Dockerfile
docker-compose.yml
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 服务： http://localhost:8000   交互文档： http://localhost:8000/docs
# SQLite 与 PNG 持久化在命名卷 petro-data -> /data
```

## /docs 演示流程（也可用 scripts 生成的 PNG 上传）

```bash
# 1. 生成两套演示图到 demo-images/（A 组在用、B 组可整组替换、C 组故意盖不全）
python scripts/gen_demo_images.py demo-images
```

然后在 `/docs` 依次：

1. `POST /api/sections` 建薄片（body 留 `{}` 即自动编号，或指定
   `{"section_id":"demo"}`）
2. `POST /api/groups` 给该薄片建图组，拿到 `group_id`
3. `POST /api/groups/{group_id}/images` 逐张上传 PNG，表单填
   `x0 / y0 / scale / rotation`（演示坐标见脚本输出）
4. `POST /api/groups/{group_id}/activate` 启用第一组
5. `POST /api/sections/{section_id}/annotations` 按圈注号登记矩形
   （盖不全的会被 422 拒绝）
6. `GET /api/sections/{section_id}/annotations/{annotation_no}/image`
   取裁好的 PNG（响应头带命中图片、scale、裁剪窗口）
7. 再建第二个图组并上传复拍图，`activate`：
   - 全部圈注可裁全 → 新组生效，旧组标 retired
   - 有圈注盖不全 → 422 列出圈注号，原组保持 active，登记 / 取图不受影响

## 本地自测

```bash
pip install -r requirements.txt pytest httpx
pytest -q
# tests/test_api.py          端到端功能与几何像素探针
# tests/test_concurrency.py  真实 uvicorn 上的并发竞争（两种入库先后、
#                            重复启用、核对期间不阻塞取图/其他薄片登记）
```

### 并发实现说明

- 每张薄片一把进程内锁（`Database._section_locks`），只串行化同薄片的
  登记 / 启用，不跨薄片互斥；
- 覆盖核对走只读事务、不持 SQLite 写锁，仅最后的状态翻转 / 插入用
  `BEGIN IMMEDIATE` 短写事务，避免连接间读锁升级写锁的死锁；
- SQLite 启用 WAL，读路径（取图、列表）永不阻塞写。
- 该模型面向 docker-compose 的单容器单进程部署；多进程 / 多副本横向扩展
  时需改用数据库级锁或集中式串行化（见下文「待补项」）。
