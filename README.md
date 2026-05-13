# 单节点配置中心服务

基于 Go 标准库实现的轻量级配置中心服务，无需任何第三方依赖。

## 启动方式

```bash
go run main.go
```

服务默认监听在 `:8080` 端口。

## 功能特性

- ✅ 命名空间管理（namespace/key 两级组织）
- ✅ 配置项 CRUD 操作
- ✅ 版本号自动递增
- ✅ 保留最近 10 条历史版本
- ✅ 支持版本回滚
- ✅ 长轮询变更通知
- ✅ 配置快照导出/导入
- ✅ 配置变更 Webhook 通知
- ✅ 本地 JSON 文件持久化

## API 接口文档

### 1. 命名空间管理

#### 创建命名空间
```
POST /namespace?name={namespace}
```

**响应示例：**
```json
{
  "namespace": "prod",
  "status": "created"
}
```

#### 删除命名空间
```
DELETE /namespace?name={namespace}
```

**响应示例：**
```json
{
  "namespace": "prod",
  "status": "deleted"
}
```

#### 获取所有命名空间列表
```
GET /namespace/list
```

**响应示例：**
```json
{
  "namespaces": ["default", "prod", "test"]
}
```

---

### 2. 配置项管理

#### 获取配置项
```
GET /config?namespace={namespace}&key={key}
```

**响应示例：**
```json
{
  "key": "db_host",
  "value": "localhost",
  "version": 3,
  "updated_at": "2024-01-15T10:30:00Z",
  "history": [...]
}
```

#### 创建/更新配置项
```
POST /config?namespace={namespace}&key={key}
PUT /config?namespace={namespace}&key={key}
```

**请求体：**
```json
{
  "value": "new_value"
}
```

**响应示例：**
```json
{
  "namespace": "prod",
  "key": "db_host",
  "value": "192.168.1.100",
  "version": 4,
  "status": "ok"
}
```

#### 删除配置项
```
DELETE /config?namespace={namespace}&key={key}
```

**响应示例：**
```json
{
  "namespace": "prod",
  "key": "db_host",
  "status": "deleted"
}
```

---

### 3. 版本历史与回滚

#### 获取配置项历史版本
```
GET /config/history?namespace={namespace}&key={key}
```

**响应示例：**
```json
{
  "namespace": "prod",
  "key": "db_host",
  "history": [
    {
      "version": 1,
      "value": "localhost",
      "updated_at": "2024-01-15T10:00:00Z"
    },
    {
      "version": 2,
      "value": "127.0.0.1",
      "updated_at": "2024-01-15T10:15:00Z"
    }
  ]
}
```

#### 回滚到指定版本
```
POST /config/rollback?namespace={namespace}&key={key}&version={target_version}
```

**响应示例：**
```json
{
  "namespace": "prod",
  "key": "db_host",
  "rolled_to_version": 2,
  "new_version": 4,
  "value": "127.0.0.1",
  "status": "ok"
}
```

---

### 4. 长轮询变更通知

```
GET /watch?namespace={namespace}&version={client_version}
```

- 当配置版本号大于客户端提供的版本时，立即返回变更信息
- 否则最长等待 30 秒，超时返回 304 状态码

**响应示例（有变更）：**
```json
{
  "namespace": "prod",
  "current_version": 5,
  "changed": true
}
```

**响应示例（超时）：**
```
HTTP/1.1 304 Not Modified
```

---

### 5. 配置导出与导入

#### 导出所有配置
```
GET /export
```

返回完整的配置中心数据 JSON，可用于备份。

#### 导入配置
```
POST /import?mode={merge|overwrite}
```

**参数：**
- `mode=merge`：合并模式（默认），将导入的配置与现有配置合并
- `mode=overwrite`：覆盖模式，完全替换现有配置

**请求体：** 从 `/export` 导出的 JSON 数据

**响应示例：**
```json
{
  "mode": "merge",
  "status": "ok"
}
```

---

### 6. Webhook 管理

#### 注册 Webhook
```
POST /webhook?url={webhook_url}
```

**响应示例：**
```json
{
  "url": "http://example.com/webhook",
  "status": "registered"
}
```

#### 删除 Webhook
```
DELETE /webhook?url={webhook_url}
```

**响应示例：**
```json
{
  "url": "http://example.com/webhook",
  "status": "deleted"
}
```

#### 获取所有 Webhook 列表
```
GET /webhook
```

**响应示例：**
```json
{
  "webhooks": [
    {
      "url": "http://example.com/webhook",
      "created_at": "2024-01-15T10:00:00Z"
    }
  ]
}
```

#### Webhook 通知格式

当配置发生变更时，会向所有注册的 webhook 发送 POST 请求：

```json
{
  "event_type": "config_changed",
  "namespace": "prod",
  "key": "db_host",
  "value": "192.168.1.100",
  "version": 5,
  "timestamp": "2024-01-15T10:30:00Z"
}
```

事件类型包括：
- `config_changed`：配置创建或更新
- `config_rolled_back`：配置回滚

---

## 数据持久化

所有配置数据保存在当前目录的 `config_center_data.json` 文件中，服务启动时自动加载。

## 使用示例

```bash
# 1. 创建命名空间
curl -X POST "http://localhost:8080/namespace?name=prod"

# 2. 创建配置项
curl -X POST "http://localhost:8080/config?namespace=prod&key=db_host" \
  -H "Content-Type: application/json" \
  -d '{"value":"localhost"}'

# 3. 获取配置项
curl "http://localhost:8080/config?namespace=prod&key=db_host"

# 4. 查看历史版本
curl "http://localhost:8080/config/history?namespace=prod&key=db_host"

# 5. 注册 webhook
curl -X POST "http://localhost:8080/webhook?url=http://example.com/notify"

# 6. 导出配置
curl "http://localhost:8080/export" > backup.json

# 7. 长轮询等待变更（在另一个终端执行）
curl "http://localhost:8080/watch?namespace=prod&version=0"
```
