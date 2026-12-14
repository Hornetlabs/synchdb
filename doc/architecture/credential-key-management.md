# SynchDB 连接器密钥管理与加解密实现

连接器用源库密码 `pwd` 登录远端数据库。SynchDB 用**主口令**加密保存在配置表中的源库密码和其他凭据。同一 PostgreSQL 实例中的连接器共用一个主口令。

旧版把密码和固定主口令拼进内部 SQL，调用 `pgcrypto` 加解密。现在由 `credentials.c` 读取主口令，在写入配置表前加密，在读取配置后解密。配置表和密文格式沿用旧版，使用原口令就能直接读取已有数据。

## 主口令从哪里来

`_PG_init()` 调用 `synchdb_init_credentials()` 注册参数 `synchdb.master_key_file`。参数只保存文件路径，管理员在 `postgresql.conf` 中设置路径后，可执行 `SELECT pg_reload_conf();` 重载配置。

```ini
synchdb.master_key_file = '/etc/synchdb/connector.key'
```

`get_master_key()` 在需要口令时按以下规则取值。

- **路径为空**（默认值）时返回代码中的 `legacy_key`。这个值与旧版相同且公开，任何持有密文和该值的人都能解密。需要保密的部署应配置独立口令。
- **路径已配置**时读取一行非空文本，去掉行尾换行符。文件须为 PostgreSQL 服务账户拥有的普通文件，组和其他用户的权限位必须全部关闭，通常设为 `0600`。文件打不开、权限或内容不符合要求时直接报错。

每个 PostgreSQL 后端进程把读到的口令缓存在自己的 `TopMemoryContext` 中。重载配置并应用新路径时，参数赋值回调 `assign_key_file()` 擦除并释放旧缓存，下一次使用时再读文件。文件内容按文本参与密钥派生，例如 `openssl rand -hex 32` 生成的 64 个字符会完整参与计算。[credentials.c](../../src/backend/synchdb/credentials.c)

## 凭据如何写入和读取

| 写入入口 | `synchdb_conninfo.data` 中的加密字段 | 每个字段的字节上限 |
| --- | --- | ---: |
| `synchdb_add_conninfo` | `pwd` | 128 |
| `synchdb_add_extra_conninfo` | `ssl_keystore_pass`、`ssl_truststore_pass` | 128 |
| `synchdb_add_jmx_conninfo` | `jmx_ssl_keystore_pass`、`jmx_ssl_truststore_pass` | 128 |
| `synchdb_add_fdw_conninfo` | `fdw_ssl_cipher` | 64 |

**写入配置时**，上述入口调用 `synchdb_encrypt_password()` 得到 `bytea` 密文。`write_conninfo()` 通过 `SPI_execute_with_args()` 绑定密文参数，由 `jsonb_build_object()` 将其保存为 JSONB 字符串。可选字段的占位值 `'null'` 由 `encrypt_optional_password()` 转成空值，最终存为 JSON `null`。[synchdb.c](../../src/backend/synchdb/synchdb.c)

**启动连接器时**，`ra_getConninfoByName()` 用 `(data->>'pwd')::bytea` 取回密文，再通过 `conninfo_password()` 调用 `synchdb_decrypt_password()`。解出的密码填入 `ConnectionInfo`，可选字段为空时恢复连接器使用的 `"null"` 占位值。[replication_agent.c](../../src/backend/executor/replication_agent.c)

**准备 FDW 快照时**，初始快照和仅同步表结构两条路径都调用 `synchdb_prepare_initial_snapshot()`。它通过 SQL 函数 `synchdb_decrypt_credential()` 复用 C 解密逻辑，取出 `pwd` 创建用户映射，并按需读取 `fdw_ssl_cipher` 配置外部服务器。[prepare.sql](../../src/sql/fdw/prepare.sql)

加密保护的是配置表里的六个字段。连接器认证和创建 FDW 用户映射时仍需使用明文。为避免在打印连接参数时泄露密码，Java 端也移除了输出 SSL 密钥库和信任库密码的两条日志。[DebeziumRunner.java](../../src/backend/debezium/src/main/java/com/example/DebeziumRunner.java)

## 如何与 pgcrypto 互解

旧版使用 `pgp_sym_encrypt(text, text)` 的默认选项。SynchDB 只实现连接器用到的 OpenPGP 文本格式，支持最多 128 字节的未压缩文本，使用 AES-128 和修改检测码（MDC）。每次加密都会生成新的盐和随机前缀，同一密码通常会得到不同的密文。因此验证兼容性时要用同一口令交叉解密，比较解出的原文。[PostgreSQL 的 PGP 选项](https://www.postgresql.org/docs/18/pgcrypto.html#PGCRYPTO-PGP-ENC-FUNCS-OPTS)

对于长度为 `n` 字节的密码，`synchdb_encrypt_password()` 生成的 `bytea` 载荷共 `66 + n` 字节。即使 `n` 达到 128，加密数据包的长度字段也只需一个字节。代码用 `StaticAssertDecl` 在编译时检查这一前提。

| 组成 | 字节数 | 内容 |
| --- | ---: | --- |
| 密钥派生参数包 | 15 | 包头、版本、算法标识、8 字节随机盐和 1 字节计数编码 |
| 加密数据包头 | 3 | 包类型、长度、版本 |
| 加密的数据体 | `48 + n` | 18 字节前缀、`8 + n` 字节文本包、22 字节 MDC 包 |

`pg_strong_random()` 提供生成盐、计数编码和前缀所需的随机数。`derive_key()` 按 OpenPGP 的迭代加盐 S2K 规则，重复向 SHA-1 输入“盐 + 主口令”，累计到指定字节数后取摘要前 16 字节作为 AES 密钥。解密端从包头读取相同的盐和计数，用主口令重建这把密钥。[RFC 4880 §3.7.1.3](https://www.rfc-editor.org/rfc/rfc4880.html#section-3.7.1.3)

加密时，程序生成 16 字节随机数，再重复末尾两个字节组成前缀。它对前缀、文本包和 MDC 包头计算 SHA-1，把摘要附在末尾。`crypt_body()` 通过 OpenSSL EVP 使用全零初始向量和 AES-128-CFB 加密整个数据体。[RFC 4880 §5.13](https://www.rfc-editor.org/rfc/rfc4880.html#section-5.13)

解密时，`synchdb_decrypt_password()` 先检查包头和长度，再解密并校验 MDC、前缀、文本包和数据库字符编码。全部通过后才返回明文。口令错误或密文损坏时统一报错 `wrong key or corrupt SynchDB credential`。

## SQL 1.0 与已有数据库

构建时将 `credentials.o` 编入 SynchDB，链接 OpenSSL 的 `libcrypto`，只生成 `synchdb--1.0.sql` 安装脚本。扩展控制文件已移除对 `pgcrypto` 的依赖。[Makefile](../../Makefile) · [synchdb.control](../../synchdb.control)

新旧安装的扩展版本都显示为 `1.0`。替换共享库和安装文件后，已有数据库仍保留原先注册的 SQL 定义。若扩展所在模式在 `search_path` 中，可执行 `SELECT to_regprocedure('synchdb_decrypt_credential(bytea,text)');` 区分两者。当前安装返回函数签名，早期安装返回 `NULL`。

| 数据库中的 SQL 定义 | FDW 解密方式 | 可用主口令 |
| --- | --- | --- |
| 当前 1.0 新装 | `synchdb_decrypt_credential()` 调用 C 模块 | 旧版默认口令或自定义口令 |
| 早期 1.0 安装 | 原函数调用 `pgp_sym_decrypt()`，仍依赖 `pgcrypto` | 内置快照流程支持旧版默认口令 |

旧版 FDW 函数要求显式传入口令。为兼容这个接口，`synchdb_legacy_snapshot_key()` 在生效口令与旧版一致时传入公开的旧值，包括文件里写入相同值的情况。使用自定义口令时，C 调用方传入 SQL `NULL`，由当前的解密函数在进程内取口令。旧版 FDW 函数会拒绝这个空参数。

## 更换主口令

重载配置只改变后续加解密使用的口令。已有密文仍需要原口令解密。当前 1.0 安装脚本提供两个函数，并撤销了 `PUBLIC` 的默认执行权限。FDW 准备函数按调用者权限执行，因此调用者需要解密函数的执行权限。

- `synchdb_decrypt_credential(bytea, text DEFAULT NULL)` 用显式传入的旧口令解密。省略第二个参数或传入 `NULL` 时使用服务器当前口令。
- `synchdb_encrypt_credential(text)` 始终使用服务器当前口令加密。

轮换时暂停连接器和凭据写入，保留旧口令，将配置指向新文件并重载。随后在每个数据库中，用旧口令解开上述六个字段，再用当前口令加密并写回。每个库用一条 `UPDATE` 完成，全部提交后再启动连接器。README 中的示例通过 `pg_read_file()` 读取旧口令，执行者还需要相应的文件读取权限。[密钥轮换示例](../../README.md#connector-credential-key) · [PostgreSQL 文件访问权限](https://www.postgresql.org/docs/18/functions-admin.html#FUNCTIONS-ADMIN-GENFILE)

## 验证双向兼容

[回归测试](../../src/test/regress/sql/synchdb.sql) 内置了旧版 `pgcrypto` 生成的密文，覆盖默认口令解密、随机化、空值、错误口令和密文篡改。运行这组测试只需安装 SynchDB。

要验证两个实现可以互解，可在隔离测试实例中将主口令文件内容设为一行 `interop-test-only`，重载配置，在同一测试库安装当前 SynchDB 和用作对照的 `pgcrypto`。以扩展所有者执行下列查询，两列都应返回 `true`。

```sql
WITH sample(value, passphrase) AS (
    VALUES ('连接测试', 'interop-test-only')
)
SELECT synchdb_decrypt_credential(pgp_sym_encrypt(value, passphrase)) = value
           AS pgcrypto_to_synchdb,
       pgp_sym_decrypt(synchdb_encrypt_credential(value), passphrase) = value
           AS synchdb_to_pgcrypto
FROM sample;
```
