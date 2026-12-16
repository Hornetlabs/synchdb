# SynchDB 连接器密钥管理与加解密实现

连接器用源库密码 `pwd` 登录远端数据库。SynchDB 用**主口令**加密保存在配置表中的源库密码和其他凭据。同一 PostgreSQL 实例中的连接器共用一个主口令。

`credentials.c` 负责读取主口令，在写入配置表前加密凭据，读取配置后再解密。密文格式与 `pgp_sym_encrypt(text, text)` 的默认选项兼容。

## 主口令从哪里来

`_PG_init()` 调用 `synchdb_init_credentials()` 注册参数 `synchdb.master_key_file`。参数只保存文件路径，管理员在 `postgresql.conf` 中设置路径后，可执行 `SELECT pg_reload_conf();` 重载配置。

```ini
synchdb.master_key_file = '/etc/synchdb/connector.key'
```

`get_master_key()` 在需要口令时按以下规则取值。

- **路径为空**（默认值）时使用内置默认口令。生产环境建议配置独立口令。
- **路径已配置**时读取一行非空文本，去掉行尾换行符。文件须为 PostgreSQL 服务账户拥有的普通文件，组和其他用户的权限位必须全部关闭，通常设为 `0600`。文件打不开、权限或内容不符合要求时直接报错。

每个 PostgreSQL 后端进程把读到的口令缓存在自己的 `TopMemoryContext` 中。重载配置并应用新路径时，参数赋值回调 `assign_key_file()` 擦除并释放旧缓存，下一次使用时再读文件。文件内容按文本参与密钥派生，例如 `openssl rand -hex 32` 生成的 64 个字符会完整参与计算。[credentials.c](../../src/backend/synchdb/credentials.c)

## 凭据如何写入和读取

以一个 8 字节密码为例，可以跟踪它如何变成 74 字节密文，以及 SPI 释放查询结果后，连接器如何取回明文。详见[连接器密码的写入、SPI 查询与解密](connector-credential-flow.md)。

| 写入入口 | `synchdb_conninfo.data` 中的加密字段 | 每个字段的字节上限 |
| --- | --- | ---: |
| `synchdb_add_conninfo` | `pwd` | 128 |
| `synchdb_add_extra_conninfo` | `ssl_keystore_pass`、`ssl_truststore_pass` | 128 |
| `synchdb_add_jmx_conninfo` | `jmx_ssl_keystore_pass`、`jmx_ssl_truststore_pass` | 128 |
| `synchdb_add_fdw_conninfo` | `fdw_ssl_cipher` | 64 |

**写入配置时**，上述入口调用 `synchdb_encrypt_password()` 得到 `bytea` 密文。`write_conninfo()` 通过 `SPI_execute_with_args()` 绑定密文参数，由 `jsonb_build_object()` 将其保存为 JSONB 字符串。可选字段的占位值 `'null'` 由 `encrypt_optional_password()` 转成空值，最终存为 JSON `null`。[synchdb.c](../../src/backend/synchdb/synchdb.c)

**启动连接器时**，`ra_getConninfoByName()` 用 `(data->>'pwd')::bytea` 取回密文，再通过 `conninfo_password()` 调用 `synchdb_decrypt_password()`。解出的密码填入 `ConnectionInfo`，可选字段为空时恢复连接器使用的 `"null"` 占位值。[replication_agent.c](../../src/backend/executor/replication_agent.c)

**准备 FDW 快照时**，初始快照和结构同步都只把连接器名称传给 `synchdb_prepare_initial_snapshot()`。它调用 `synchdb_decrypt_credential(密文)`，由 C 层读取服务器当前主口令。解密后的 `pwd` 用于创建用户映射，`fdw_ssl_cipher` 用于配置 MySQL 外部服务器。[prepare.sql](../../src/sql/fdw/prepare.sql)

加密保护的是配置表里的六个字段。连接器认证和创建 FDW 用户映射时仍需使用明文。为避免在打印连接参数时泄露密码，Java 端也移除了输出 SSL 密钥库和信任库密码的两条日志。[DebeziumRunner.java](../../src/backend/debezium/src/main/java/com/example/DebeziumRunner.java)

## 如何与 pgcrypto 互解

SynchDB 只实现连接器用到的 OpenPGP 文本格式，支持最多 128 字节的未压缩文本，使用 AES-128 和修改检测码（MDC）。每次加密都会生成新的盐和随机前缀，同一密码通常会得到不同的密文。因此验证兼容性时要用同一口令交叉解密，比较解出的原文。[PostgreSQL 的 PGP 选项](https://www.postgresql.org/docs/18/pgcrypto.html#PGCRYPTO-PGP-ENC-FUNCS-OPTS)

对于长度为 `n` 字节的密码，`synchdb_encrypt_password()` 生成的 `bytea` 载荷共 `66 + n` 字节。即使 `n` 达到 128，加密数据包的长度字段也只需一个字节。代码用 `StaticAssertDecl` 在编译时检查这一前提。

| 组成 | 字节数 | 内容 |
| --- | ---: | --- |
| 密钥派生参数包 | 15 | 包头、版本、算法标识、8 字节随机盐和 1 字节计数编码 |
| 加密数据包头 | 3 | 包类型、长度、版本 |
| 加密的数据体 | `48 + n` | 18 字节前缀、`8 + n` 字节文本包、22 字节 MDC 包 |

`pg_strong_random()` 提供生成盐、计数编码和前缀所需的随机数。`derive_key()` 按 OpenPGP 的迭代加盐 S2K 规则，重复向 SHA-1 输入“盐 + 主口令”，累计到指定字节数后取摘要前 16 字节作为 AES 密钥。解密端从包头读取相同的盐和计数，用主口令重建这把密钥。[RFC 4880 §3.7.1.3](https://www.rfc-editor.org/rfc/rfc4880.html#section-3.7.1.3)

加密时，程序生成 16 字节随机数，再重复末尾两个字节组成前缀。它对前缀、文本包和 MDC 包头计算 SHA-1，把摘要附在末尾。`crypt_body()` 通过 OpenSSL EVP 使用全零初始向量和 AES-128-CFB 加密整个数据体。[RFC 4880 §5.13](https://www.rfc-editor.org/rfc/rfc4880.html#section-5.13)

解密时，`synchdb_decrypt_password()` 先检查包头和长度，再解密并校验 MDC、前缀、文本包和数据库字符编码。全部通过后才返回明文。口令错误或密文损坏时统一报错 `wrong key or corrupt SynchDB credential`。

## 构建与安装

[Makefile](../../Makefile) 将 `credentials.o` 编入 SynchDB 并链接 OpenSSL 的 `libcrypto`。[扩展控制文件](../../synchdb.control) 未声明对 `pgcrypto` 的依赖，可直接执行 `CREATE EXTENSION synchdb;`。

## 更换主口令

重载配置只改变后续加解密使用的口令。已有密文仍需要原口令解密。安装脚本提供以下两个函数，并撤销了 `PUBLIC` 的默认执行权限。FDW 准备函数按调用者权限执行，因此调用者需要解密函数的执行权限。

- `synchdb_decrypt_credential(bytea, text DEFAULT NULL)` 用显式传入的旧口令解密。省略第二个参数或传入 `NULL` 时使用服务器当前口令。
- `synchdb_encrypt_credential(text)` 始终使用服务器当前口令加密。

轮换时暂停连接器和凭据写入，保留原密钥文件，将配置指向新文件并重载。在每个数据库中执行以下语句，用原口令解密六个字段，再用当前口令加密并写回。示例中的 `pg_read_file()` 需要[服务器文件读取权限](https://www.postgresql.org/docs/18/functions-admin.html#FUNCTIONS-ADMIN-GENFILE)。

```sql
WITH previous_key AS MATERIALIZED (
    SELECT rtrim(pg_read_file('/path/to/previous.key'), E'\r\n') AS passphrase
)
UPDATE synchdb_conninfo AS c
SET data = c.data || COALESCE((
    SELECT jsonb_object_agg(field, synchdb_encrypt_credential(
               synchdb_decrypt_credential((c.data->>field)::bytea, previous_key.passphrase)))
    FROM unnest(ARRAY['pwd', 'ssl_keystore_pass', 'ssl_truststore_pass',
                      'jmx_ssl_keystore_pass', 'jmx_ssl_truststore_pass', 'fdw_ssl_cipher']) AS field
    WHERE c.data ? field
), '{}'::jsonb)
FROM previous_key;
```

所有数据库的更新提交后，再启动连接器。

## 验证双向兼容

[回归测试](../../src/test/regress/sql/synchdb.sql) 使用 `pgcrypto` 生成的密文样本，覆盖默认口令解密、随机化、空值、错误口令和密文篡改。运行这组测试只需安装 SynchDB。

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
