# Service 桩代码生成工具使用说明

本文对应 `gameServer` 中的 Service 生成工具。示例以 `inventory` 服务和 `GetInventory`、`UseItem` 两个方法为例。

## 一、准备环境

进入业务工程根目录。

```sh
cd /Users/liuwei/nanoWorkSpace/nanoServer/gameServer
```

完整生成需要 Go、`protoc` 和 `protoc-gen-go`，三个命令应能通过 PATH 找到。

```sh
go version
protoc --version
command -v protoc-gen-go
```

公共协议目录默认解析为 `/Users/liuwei/nanoWorkSpace/proto`，即 `gameServer` 根目录下的 `../../proto`。完整生成会同时写入业务工程和公共协议目录。

## 二、生成完整 Service

### 控制台入口

```sh
go run . generate service inventory --methods GetInventory,UseItem
```

省略 `--methods` 时，控制台入口默认生成 `Handle` 方法。

```sh
go run . generate service inventory
```

已构建的服务端程序提供同一入口。修改生成工具源码后，先重新构建程序。

```sh
go build -o ./nano .
./nano generate service inventory --methods GetInventory,UseItem
```

### 脚本入口

```sh
sh scripts/new-service.sh inventory -methods GetInventory,UseItem
```

脚本会切换到自身所在工程的根目录，再运行独立生成工具。

### 独立工具入口

```sh
go run ./tools/scaffold -service inventory -methods GetInventory,UseItem
```

以上完整生成命令作用相同，首次创建服务时选择其中一个入口执行。

## 三、参数与命名规则

| 参数 | 控制台入口 | 脚本及独立工具入口 | 说明 |
|---|---|---|---|
| 服务名 | `service inventory` | 脚本首个参数，工具使用 `-service inventory` | 使用 `lower_snake_case` |
| 方法列表 | `--methods GetInventory,UseItem` | `-methods GetInventory,UseItem` | 逗号分隔的导出方法名 |
| 工程根目录 | `--root /path/to/gameServer` | 独立工具使用 `-root /path/to/gameServer` | 默认使用当前目录，脚本自动选择所属工程 |
| 公共协议目录 | `--proto-dir /path/to/proto` | `-proto-dir /path/to/proto` | 目录末级名称应为 `proto` |

协议目录按以下优先级选择。

1. 显式传入的 `--proto-dir` 或 `-proto-dir`。
2. 环境变量 `NANO_PROTO_DIR`。
3. 目标工程根目录下的 `../../proto`。

```sh
go run . generate service inventory \
  --methods GetInventory,UseItem \
  --proto-dir /Users/liuwei/nanoWorkSpace/proto
```

```sh
NANO_PROTO_DIR=/Users/liuwei/nanoWorkSpace/proto \
  go run ./tools/scaffold -service inventory -methods GetInventory,UseItem
```

Service 名称以小写字母开头，后续使用小写字母、数字和单个下划线分段，例如 `inventory`、`mail_box`。名称中的各段应有实际字符，并避开 Go 关键字。

方法名称以大写英文字母开头，后续使用英文字母或数字，列表中的名称应唯一。`Init`、`AfterInit`、`BeforeShutdown` 和 `Shutdown` 属于组件生命周期方法，生成器会拒绝这些名称。

## 四、生成内容

以 `inventory` 为例，完整生成新增以下十个文件。

```text
gameServer/
├─ internal/
│  ├─ domain/inventory.go
│  ├─ repository/inventory.go
│  ├─ repository/mysql/inventory.go
│  ├─ cache/inventory.go
│  ├─ cache/redis/inventory.go
│  ├─ logic/inventory.go
│  ├─ handler/inventory.go
│  └─ bootstrap/inventory.go
└─ proto/inventory/inventory.pb.go

公共 proto 目录/
└─ inventory/inventory.proto
```

同时更新业务工程中的两个注册文件。

| 文件 | 自动接入内容 |
|---|---|
| `internal/bootstrap/server.go` | 全部角色列表、Service 名称映射、组件构建注册 |
| `internal/bootstrap/profile.go` | profile 解析、全部 profile 列表 |

生成后的角色和 profile 均为 `inventory`，组件名为 `InventoryService`，客户端路由为 `InventoryService.GetInventory` 和 `InventoryService.UseItem`。

每个方法生成一个空请求消息和一个包含 `code`、`message` 字段的响应消息。Logic 方法初始返回 `INVENTORY_CODE_NOT_IMPLEMENTED`，Handler 通过 `ctx.Response()` 发送业务响应。

## 五、生成后的开发步骤

### 1. 补充公共协议字段

编辑公共目录下的 `inventory/inventory.proto`，添加请求参数、响应数据和业务状态码。公共 `.proto` 是协议源，`gameServer/proto/inventory/inventory.pb.go` 是生成产物。

修改协议后，在业务工程根目录重新生成 Go 协议代码。

```sh
sh buildpb.sh
```

使用显式公共协议目录时，生成 Go 代码也使用对应目录。

```sh
sh buildpb.sh /Users/liuwei/nanoWorkSpace/proto
```

`buildpb.sh` 会重建服务端协议生成目录中的 `.pb.go` 文件，因此应使用包含工程完整协议集的公共目录。

### 2. 实现业务逻辑

在 `internal/logic/inventory.go` 中填写 `GetInventory()` 和 `UseItem()`。根据业务需求扩充 Domain、Repository、MySQL、Cache 和 Redis 实现。

Handler 已生成请求类型、Logic 调用和响应发送流程。业务失败通过响应体的业务码表达，返回的 Go error 由框架执行系统错误兜底。

### 3. 装配业务依赖

`internal/bootstrap/inventory.go` 中的 `newInventoryComponent(services *svc.ServiceContext)` 是该服务的组件工厂。初始 Repository 和 Cache 参数为 `nil`，适合先验证桩方法调用。

业务开始使用存储时，扩展 `ServiceContext` 的依赖字段和初始化逻辑，在组件工厂中传入实际依赖，并在 `ProfileSpec.DependencyOptions()` 为 `NodeProfileInventory` 声明数据库、缓存等依赖选项。MySQL 表结构迁移接入工程现有迁移流程。

### 4. 验证与构建

```sh
go test ./...
go build -o ./nano .
```

新服务已加入 `dev` 的全部角色模式。独立部署时使用生成的 profile。例如，在使用本机 etcd 的集群中启动业务节点。

```sh
./nano node \
  --profile inventory \
  --listen 127.0.0.1:34600 \
  --registry-driver etcd \
  --etcd-endpoints 127.0.0.1:2379
```

监听地址、注册中心、配置路径和认证参数按实际环境设置。客户端通过已接入同一注册中心的网关访问新路由。

## 六、仅生成七层基础骨架

脚本和独立工具省略 `-methods` 时进入基础骨架模式。

```sh
sh scripts/new-service.sh inventory
```

```sh
go run ./tools/scaffold -service inventory
```

该模式生成 Domain、Repository、MySQL、Cache、Redis、Logic 和 Handler 七层文件。协议定义、方法实现、组件注册和 profile 接入由开发者补齐。

首次创建即需要完整服务接入时，使用带 `-methods` 的完整生成命令。

## 七、冲突与错误处理

| 提示或现象 | 处理方式 |
|---|---|
| `refusing to overwrite` | 对应路径已有文件，继续编辑已有服务，或使用新的服务名 |
| `service registration ... already exists` | 角色或 profile 已注册，检查现有服务接入代码 |
| `invalid or duplicate exported method` | 检查方法命名、空值和重复名称 |
| `conflicts with scaffold or lifecycle methods` | 使用业务方法名，避开组件生命周期名称 |
| `generate protobuf ... requires protoc and protoc-gen-go` | 检查两个工具的安装及 PATH 配置 |
| `unsupported bootstrap structure` | 检查目标工程的 bootstrap 结构与生成器适配位置 |
| `acquire scaffold lock` | 检查目标工程中的 `.scaffold.lock` 及其他生成进程；进程异常退出留下锁文件时，确认生成进程已结束后清理残留锁 |

工具先准备模板、注册变更和 protobuf 输出，再写入目标文件。常规写入错误会触发已写文件的回滚，回滚失败时错误信息会包含对应路径，需据此检查文件状态。

## 八、源码与相关文档

- [控制台命令](../../gameServer/cmd/generate.go)
- [独立工具入口](../../gameServer/tools/scaffold/main.go)
- [脚本入口](../../gameServer/scripts/new-service.sh)
- [生成流程及完整服务模板](../../gameServer/internal/scaffold/service.go)
- [七层基础模板](../../gameServer/internal/scaffold/generate.go)
- [bootstrap 注册更新](../../gameServer/internal/scaffold/bootstrap.go)
- [Nano 框架架构与核心实现](nano-framework-architecture.md)
