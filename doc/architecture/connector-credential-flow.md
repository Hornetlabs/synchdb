# SynchDB 连接器密码的写入、SPI 查询与解密

创建连接器时，SynchDB 在 C 层把源库密码加密，再将密文写入 `synchdb_conninfo.data`。启动连接器时，`ra_getConninfoByName()` 先取回密文，再解密并填入 `ConnectionInfo`。**查询条件和各列的含义都由调用者处理**，所以 `spi_execute_select_one()` 可以沿用原来的三个参数。

下面用测试连接器 `team's_sync` 和示例密码 `demo1234` 跟踪整个过程。名称中的单引号用于展示 SQL 转义，8 字节密码用于核对密文长度。

**写入看 `values[4]`，读取看 `res[3]`。** 写入时，名称是 `synchdb_add_conninfo()` 的第 1 个参数，密码是第 5 个。读取时，名称用在 `WHERE` 条件中，SELECT 从 `hostname` 开始，所以密码排在第 4 列。

```mermaid
flowchart TD
    Add["synchdb_add_conninfo()"] -->|源库密码| Enc["synchdb_encrypt_password()"]
    Key["get_master_key()"] -->|主口令| Enc
    Enc -->|绑定 bytea 参数| Store[("synchdb_conninfo.data")]
    Read["ra_getConninfoByName()"] -->|完整 SELECT| SPI["spi_execute_select_one()"]
    Store -->|查询结果| SPI
    SPI -->|"res[3] 中的密文"| Dec["synchdb_decrypt_password()"]
    Key -->|主口令| Dec
    Dec -->|校验通过后复制明文| Info["ConnectionInfo.pwd"]
    Info --> Worker["连接器工作进程"]
```

下文对照改动前的 `ab87572` 和当前实现。代码块中的 `/* … */` 表示省略的代码。

[写入配置](#创建连接器时密码如何进入配置表) · [主口令](#主口令如何参与加密) · [密文格式](#8-字节密码为什么会生成-74-字节密文) · [名称转义](#连接器名称为什么留在调用者中处理) · [SPI 查询](#spi-如何把密文交还给调用者) · [解密](#密文在哪里变回源库密码) · [实测结果](#在测试库复现)

## 创建连接器时，密码如何进入配置表

### 从第 5 个参数到 `values[4]`

[synchdb_add_conninfo()](../../src/backend/synchdb/synchdb.c#L5565) 在调用 SPI 之前完成加密，将密文作为参数传给 SQL。

```c
text *pwd_text = PG_GETARG_TEXT_P(4);
/* … */
Oid types[] = {TEXTOID, TEXTOID, INT4OID, TEXTOID, BYTEAOID, TEXTOID,
               TEXTOID, TEXTOID, TEXTOID, TEXTOID, TEXTOID};
Datum values[lengthof(types)];
/* … */
strlcpy(connInfo.pwd, text_to_cstring(pwd_text), sizeof(connInfo.pwd));
/* … */
values[4] = PointerGetDatum(synchdb_encrypt_password(connInfo.pwd));
```

- `PG_GETARG_TEXT_P(4)` 取出示例密码 `demo1234`。[长度检查](../../src/backend/synchdb/synchdb.c#L5615)允许 1 到 128 字节。[ConnectionInfo.pwd](../../src/include/synchdb/synchdb.h#L370) 定义为 `char pwd[SYNCHDB_CONNINFO_PASSWORD_SIZE + 1]`，多出的一个字节留给字符串结尾的 `\0`。
- `synchdb_encrypt_password()` 返回 `bytea *`。`PointerGetDatum()` 将指针放进 `values[4]`，对应的 `types[4]` 是 `BYTEAOID`，告诉 SPI 按二进制数据解释该参数。

### 内部 INSERT 如何使用密文

[写入语句](../../src/backend/synchdb/synchdb.c#L5712)的 `$1` 绑定 `values[0]` 中的连接器名称，`$5` 绑定 `values[4]` 中的密文。

```c
PG_RETURN_INT32(write_conninfo(
        "INSERT INTO " SYNCHDB_CONNINFO_TABLE " (name, isactive, data) "
        "VALUES ($1, false, jsonb_build_object("
        "'hostname', $2, 'port', $3, 'user', $4, 'pwd', $5, "
        "'srcdb', $6, 'dstdb', $7, 'srcschema', nullif($8, 'null'), "
        "'table', nullif($9, 'null'), 'snapshottable', nullif($10, 'null'), "
        "'connector', $11))", lengthof(types), types, values));
```

[write_conninfo()](../../src/backend/synchdb/synchdb.c#L5534) 把 SQL 模板、参数类型、参数值和空值标记一起交给 SPI。

```c
for (int i = 0; i < nargs; i++)
    nulls[i] = types[i] == BYTEAOID && !DatumGetPointer(values[i]) ? 'n' : ' ';

if (SPI_connect() != SPI_OK_CONNECT)
    elog(ERROR, "SPI_connect failed");
ret = SPI_execute_with_args(sql, nargs, types, values, nulls, false, 0);
```

示例中的 `values[4]` 指向有效密文，所以 `nulls[4]` 为空格。对可选凭据，[encrypt_optional_password()](../../src/backend/synchdb/synchdb.c#L5552) 将占位字符串 `"null"` 转为 `(Datum) 0`，循环将对应位置标为 `'n'`，`jsonb_build_object()` 便写入 JSON `null`。内部 INSERT 的密码位置只出现 `$5`，源库密码和主口令都无需拼入这条语句。

| 位置 | 值的形式 | 示例 |
| --- | --- | --- |
| 调用 `synchdb_add_conninfo()` | 源库密码 | `demo1234` |
| 内部 INSERT 的 `$5` | `bytea` 密文 | 74 字节 |
| `data->>'pwd'` | 从 JSONB 取出的文本 | 默认十六进制表示以 `\x` 开头 |
| `(data->>'pwd')::bytea` | 还原的二进制密文 | 同一组 74 字节 |
| `ConnectionInfo.pwd` | 解密并校验后的 C 字符串 | `demo1234` |

## 主口令如何参与加密

[_PG_init()](../../src/backend/synchdb/synchdb.c#L4259) 调用 [synchdb_init_credentials()](../../src/backend/synchdb/credentials.c#L71) 注册配置项。`master_key_file` 保存文件路径，默认值为 `""`，最后一行指定了配置生效时的回调。

```c
DefineCustomStringVariable("synchdb.master_key_file",
                           "File containing the passphrase for connector credentials.",
                           NULL, &master_key_file, "", PGC_SIGHUP, GUC_SUPERUSER_ONLY,
                           NULL, assign_key_file, NULL);
```

加解密时，[get_master_key()](../../src/backend/synchdb/credentials.c#L80) 先检查路径和缓存。

```c
if (!master_key_file[0])
    return legacy_key;
if (cached_key)
    return cached_key;

file = AllocateFile(master_key_file, PG_BINARY_R);
/* … */
cached_key = MemoryContextStrdup(TopMemoryContext, key);
explicit_bzero(key, strlen(key));
pfree(key);
return cached_key;
```

- 路径为空时，`get_master_key()` 返回内置默认口令 `legacy_key`。
- 路径已配置且缓存为空时，[文件检查](../../src/backend/synchdb/credentials.c#L92)要求文件为 PostgreSQL 服务账户拥有的普通文件，组和其他用户无权限，内容为一行非空文本。检查失败直接报错。
- `MemoryContextStrdup()` 把主口令复制到当前后端的 `TopMemoryContext`，随后擦除并释放临时副本。重载并应用新路径时，[assign_key_file()](../../src/backend/synchdb/credentials.c#L60) 清空缓存，下次使用再读文件。已有密文仍需原口令解密。

## 8 字节密码为什么会生成 74 字节密文

### 按结构体计算长度

[synchdb_encrypt_password()](../../src/backend/synchdb/credentials.c#L161) 用 `offsetof` 找到 `CredentialBody.value` 的起始位置，按实际密码长度计算数据体大小，再加上包头为返回值分配空间。

```c
size_t        len = strlen(value);
size_t        bodylen = offsetof(CredentialBody, value) + len + MDC_SIZE;
/* … */
result = palloc(VARHDRSZ + sizeof(*header) + bodylen);
SET_VARSIZE(result, VARHDRSZ + sizeof(*header) + bodylen);
header = (CredentialHeader *) VARDATA(result);
```

[CredentialHeader 和 CredentialBody](../../src/backend/synchdb/credentials.c#L35) 的成员决定了每段的长度。`offsetof(CredentialBody, value)` 为 26，`MDC_SIZE` 为 22，所以 `bodylen = 26 + 8 + 22 = 56`。`VARHDRSZ` 是 PostgreSQL 自己的长度头，`octet_length()` 只统计后面的 `18 + 56 = 74` 字节。

| 密文组成 | 字节数 | 用途 |
| --- | ---: | --- |
| 公开包头 | 18 | 15 字节密钥派生参数包和 3 字节加密数据包头 |
| 随机前缀 | 18 | 16 字节随机数，末尾再重复最后两个字节 |
| 文本包头 | 8 | 包类型、长度、文本格式、文件名长度和时间戳 |
| 密码内容 | 8 | `demo1234` 的字节 |
| 修改检测码（MDC） | 22 | 2 字节 MDC 包头和 20 字节 SHA-1 摘要 |

### 如何生成与 pgcrypto 兼容的密文

[封包代码](../../src/backend/synchdb/credentials.c#L175) 用 `pg_strong_random()` 生成盐、计数编码和随机前缀。写完密码后，程序追加 MDC 包头，对从随机前缀到 MDC 包头的全部字节计算 SHA-1，再加密整个数据体。

```c
header->count = 96 + (header->count & 31);
header->tag = 0xd2;
header->length = 1 + bodylen;
header->version = 1;
/* … */
memcpy(body.value, value, len);
memcpy(body.value + len, mdc_header, sizeof(mdc_header));
if (!EVP_Digest(&body, bodylen - SHA_DIGEST_LENGTH, body.value + len + 2,
                NULL, EVP_sha1(), NULL))
    elog(ERROR, "could not hash SynchDB credential");
crypt_body(header, NULL, true, (uint8 *) &body, (uint8 *) (header + 1), bodylen);
```

1. `header->length` 包含 1 字节版本号和 56 字节数据体，值为 57（十六进制 `39`）。因此第 16 到 18 字节固定为 `d2 39 01`。`header + 1` 跳过整个 18 字节包头，指向密文的写入位置。
2. `crypt_body()` 的第二个参数为 `NULL`，表示从服务器取主口令。第三个参数为 `true`，选择加密。解密时传 `false`，两条路径共用[相同的密钥派生和 AES 调用](../../src/backend/synchdb/credentials.c#L140)。

```c
static const uint8 iv[16] = {0};
uint8        key[SHA_DIGEST_LENGTH];    /* AES-128 uses the first 16 bytes */
const char *passphrase = key_override ? key_override : get_master_key();
/* … */
ok = ctx && derive_key(header, passphrase, key) &&
    EVP_CipherInit_ex(ctx, EVP_aes_128_cfb128(), NULL, key, iv, encrypt) == 1 &&
    EVP_CipherUpdate(ctx, output, &written, input, len) == 1 && written == len &&
    EVP_CipherFinal_ex(ctx, output + written, &written) == 1 && written == 0;
EVP_CIPHER_CTX_free(ctx);
explicit_bzero(key, sizeof(key));
```

[derive_key()](../../src/backend/synchdb/credentials.c#L116) 用下面的表达式将包头里的一个字节解码成需要散列的**字节数**。

```c
size_t        count = (16 + (header->count & 15)) << ((header->count >> 4) + 6);
```

假设包头的计数编码为 96，代入得到 `16 << 12 = 65536`。函数按顺序反复向 SHA-1 传入 8 字节盐和主口令，直到累计输入达到目标长度。`EVP_aes_128_cfb128()` 使用摘要前 16 字节作为 AES-128-CFB 的密钥，处理完毕后 `explicit_bzero()` 擦除派生密钥。解密端从包头读出盐和计数，配合同一主口令即可重新派生密钥。[OpenPGP 密钥派生规则](https://www.rfc-editor.org/rfc/rfc4880.html#section-3.7.1.3) · [加密数据包格式](https://www.rfc-editor.org/rfc/rfc4880.html#section-5.13)

SynchDB 使用与 `pgp_sym_encrypt(text, text)` 默认选项一致的未压缩文本包格式，凭据明文最长为 128 字节。随机盐和前缀让同一密码通常产生不同的密文，因此兼容性测试要比较交叉解密后的原文。[双向解密示例](credential-key-management.md#验证双向兼容)

## 连接器名称为什么留在调用者中处理

[默认启动](../../src/backend/synchdb/synchdb.c#L5000)、[指定快照模式启动](../../src/backend/synchdb/synchdb.c#L4893)和[重启](../../src/backend/synchdb/synchdb.c#L5753)都会读取连接配置。以默认启动为例，`NameStr(*name)` 取出 `team's_sync`，`&connInfo` 指向稍后接收结果的结构体。

```c
Name name = PG_GETARG_NAME(0);

ret = ra_getConninfoByName(NameStr(*name), &connInfo, &connector);
```

[ra_getConninfoByName()](../../src/backend/executor/replication_agent.c#L951) 在 `appendStringInfo()` 中构造查询。下面是与密码和名称有关的两处差异。

```diff
- "pgp_sym_decrypt((data->>'pwd')::bytea, '%s'), "
+ "(data->>'pwd')::bytea, "

- "synchdb_conninfo WHERE name = '%s'",
- SYNCHDB_SECRET, SYNCHDB_SECRET, SYNCHDB_SECRET, SYNCHDB_SECRET, SYNCHDB_SECRET, SYNCHDB_SECRET, name);
+ "synchdb_conninfo WHERE name = %s",
+ quote_literal_cstr(name));
```

- 第 4 列用 `data->>'pwd'` 取出 JSONB 字符串，再用 `::bytea` 恢复密文。其余五个加密字段做同样的转换。SQL 中的六次 `pgp_sym_decrypt()` 调用及对应的 `SYNCHDB_SECRET` 参数都已移除。
- 名称条件里剩下的 `%s` 由 `appendStringInfo()` 在 C 层替换。`quote_literal_cstr(name)` 已经添加了外层引号，并把名称内部的单引号写成两个单引号，所以格式串写 `WHERE name = %s`。[PostgreSQL 字符串引用规则](https://www.postgresql.org/docs/18/functions-string.html)

用本例跟踪 PostgreSQL 18 的 SPI 查询时，`strinfo.data` 中的 SQL 以这一行结尾。

```text
FROM synchdb_conninfo WHERE name = 'team''s_sync'
```

此时名称已经包含在 SQL 里。[下面的调用](../../src/backend/executor/replication_agent.c#L1007)沿用原来的三个参数。

```c
res = spi_execute_select_one(strinfo.data, &numcols, conninfoContext);
if (!res)
    return -1;
```

中间版本 `abf6404` 曾经写成 `spi_execute_select_one(query, name, &numcols, conninfoContext)`。当时查询保留了 `WHERE name = $1`，辅助函数需要接收 `name`，再交给 `SPI_execute_with_args()` 绑定。当前版本在调用前已处理好 `%s`，因此可以省去 `name` 参数，直接用 `SPI_execute()` 执行完整查询。前面的写入路径仍由 `SPI_execute_with_args()` 绑定 `$1`、`$5` 等参数。

## SPI 如何把密文交还给调用者

PostgreSQL 的服务器编程接口（SPI）让扩展在后端进程内执行 SQL。对比 `ab87572` 和 `da57b4e`，[spi_execute_select_one()](../../src/backend/executor/replication_agent.c#L110) 的签名和函数体都保持原样。沿着这次调用看三个参数各自的用途。

```c
static Datum *
spi_execute_select_one(const char * query, int * numcols, MemoryContext ctx)
```

| 形参 | 调用时的值 | 作用 |
| --- | --- | --- |
| `query` | `strinfo.data` | 已含名称条件的完整 SELECT |
| `numcols` | `&numcols` | 通过指针回填结果列数，本例为 41 |
| `ctx` | `conninfoContext` | 保存返回数组和引用类型的副本 |

函数复用当前事务，必要时自行开启事务并取得快照。连接 SPI 后，[SPI_execute(query, true, 1)](../../src/backend/executor/replication_agent.c#L149) 以只读方式最多取一行。`name` 是[配置表的主键](../../src/sql/core.sql#L155)。没有匹配行时返回 `NULL`，上面的 `if (!res)` 把它转换为 `-1`。[SPI_execute 参数](https://www.postgresql.org/docs/18/spi-spi-execute.html)

### 为什么要复制查询结果

对于 `bytea`，`Datum` 保存的是指针。直接把 `SPI_getbinval()` 的返回值赋给 `rowval[i]` 只会复制地址。该地址可能指向 SPI 结果行，`SPI_finish()` 释放临时内存后，再通过它读取密文就可能访问已释放的内存。[SPI_getbinval](https://www.postgresql.org/docs/18/spi-spi-getbinval.html) · [SPI 内存管理](https://www.postgresql.org/docs/18/spi-memory.html)

[调用者](../../src/backend/executor/replication_agent.c#L959)在 `TopMemoryContext` 下创建 `conninfoContext`。[查询函数](../../src/backend/executor/replication_agent.c#L182)取得首行和列数后，切换到这个上下文，再分配数组并逐列复制。

```c
ret = SPI_execute(query, true, 1);
/* … */
tuple = SPI_tuptable->vals[0];
tupdesc = SPI_tuptable->tupdesc;
*numcols = tupdesc->natts;

oldcontext = MemoryContextSwitchTo(ctx);
rowval = (Datum *) palloc0(*numcols * sizeof(Datum));

for (i = 0; i < *numcols; i++)
{
    Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
    colval = SPI_getbinval(tuple, tupdesc, i + 1, &isnull);
    if (isnull)
        rowval[i] = (Datum) 0;
    else
    {
        if (!attr->attbyval)
        {
            // Ensure detoasted, then deep copy
            Datum detoasted = PointerGetDatum(PG_DETOAST_DATUM_COPY(colval));
            rowval[i] = datumCopy(detoasted, false, attr->attlen);
        }
        else
        {
            rowval[i] = datumCopy(colval, true, attr->attlen);
        }
    }
}
MemoryContextSwitchTo(oldcontext);

/* Close the connection */
SPI_finish();
```

以 `pwd` 为例，循环走到 `i = 3` 时，`SPI_getbinval()` 读取第 4 列。`bytea` 按引用传递，`attr->attbyval` 为假，因此进入 `PG_DETOAST_DATUM_COPY()` 分支。该宏取得完整副本，`datumCopy()` 再复制到 `rowval[3]` 所指向的内存。空的可选列走 `isnull` 分支，用 `(Datum) 0` 表示。

`MemoryContextSwitchTo(oldcontext)` 恢复原来的分配位置。`SPI_finish()` 释放 SPI 的临时结果，`conninfoContext` 仍然存在。函数在成功路径上结束自己开启的事务，随后[返回 rowval](../../src/backend/executor/replication_agent.c#L220)。调用者的 `res` 就指向这个数组。

```mermaid
sequenceDiagram
    participant R as ra_getConninfoByName
    participant S as spi_execute_select_one
    participant P as PostgreSQL SPI
    participant C as conninfoContext
    R->>C: 创建结果内存上下文
    R->>S: 传入查询、列数指针和上下文
    S->>P: SPI_connect 和 SPI_execute
    P-->>S: 返回一行配置
    S->>C: 保存 Datum 数组和密文副本
    S->>P: SPI_finish 释放临时结果
    S-->>R: 返回指向数组的指针
    R->>C: 读取第 4 列的密文
    R->>R: 解密并复制到 ConnectionInfo.pwd
    R->>C: MemoryContextDelete 释放查询副本
```

### 六个加密字段分别位于哪一列

[SELECT 的列顺序](../../src/backend/executor/replication_agent.c#L961)决定[填充 ConnectionInfo 时使用的下标](../../src/backend/executor/replication_agent.c#L1011)。SQL 列号从 1 开始，数组下标从 0 开始。

| 配置字段 | SQL 列号 | C 数组元素 |
| --- | ---: | --- |
| `pwd` | 4 | `res[3]` |
| `ssl_keystore_pass` | 13 | `res[12]` |
| `ssl_truststore_pass` | 15 | `res[14]` |
| `jmx_ssl_keystore_pass` | 25 | `res[24]` |
| `jmx_ssl_truststore_pass` | 27 | `res[26]` |
| `fdw_ssl_cipher` | 41 | `res[40]` |

## 密文在哪里变回源库密码

### 第 4 列换成 `bytea` 后，调用者改了哪一行

原来的 `TextDatumGetCString()` 适用于 SQL 已经解密的文本。现在[赋值语句](../../src/backend/executor/replication_agent.c#L1015)先调用 [conninfo_password()](../../src/backend/executor/replication_agent.c#L939) 处理密文。

```diff
- strlcpy(conninfo->pwd, TextDatumGetCString(res[3]), SYNCHDB_CONNINFO_PASSWORD_SIZE);
+ strlcpy(conninfo->pwd, conninfo_password(res[3]), sizeof(conninfo->pwd));
```

```c
static const char *
conninfo_password(Datum value)
{
    return value ? synchdb_decrypt_password(DatumGetByteaPP(value), NULL) : "null";
}
```

这里的两个空值含义不同。`value == 0` 表示该列为 SQL NULL，直接返回字符串 `"null"`。有密文时，`DatumGetByteaPP(value)` 取出 `bytea`，传给解密函数的第二个参数 `NULL` 表示使用服务器当前主口令。

### 从 74 字节密文还原 8 字节密码

[synchdb_decrypt_password()](../../src/backend/synchdb/credentials.c#L201) 先按加密时的结构反推长度，再检查包头，调用 `crypt_body()` 解密并重新计算摘要。

```c
const CredentialHeader *header = (const CredentialHeader *) VARDATA_ANY(packet);
int            bodylen = (int) VARSIZE_ANY_EXHDR(packet) - (int) sizeof(*header);
int            len = bodylen - (int) offsetof(CredentialBody, value) - MDC_SIZE;
/* … */
crypt_body(header, key_override, false, (const uint8 *) (header + 1),
           (uint8 *) &body, bodylen);
if (!EVP_Digest(&body, bodylen - sizeof(digest), digest, NULL, EVP_sha1(), NULL))
    elog(ERROR, "could not hash SynchDB credential");
if (CRYPTO_memcmp(digest, body.value + len + 2, sizeof(digest)) != 0 ||
    memcmp(body.value + len, mdc_header, sizeof(mdc_header)) != 0 ||
    memcmp(body.prefix + 16, body.prefix + 14, 2) != 0 ||
    body.tag != 0xcb || body.length != 6 + len ||
    body.format != 't' || body.filename_length != 0 ||
    !pg_verify_mbstr(GetDatabaseEncoding(), (const char *) body.value, len, true))
    goto invalid;

result = pnstrdup((const char *) body.value, len);
explicit_bzero(&body, sizeof(body));
return result;
```

本例先得到 `bodylen = 74 - 18 = 56`，再得到 `len = 56 - 26 - 22 = 8`。`CRYPTO_memcmp()` 比较重新计算的摘要和包尾的 20 字节摘要。MDC 包头、随机前缀、文本格式和数据库编码也要通过检查。校验失败会进入 [invalid 分支](../../src/backend/synchdb/credentials.c#L231)，报错 `wrong key or corrupt SynchDB credential`。

校验通过后，`pnstrdup()` 复制 8 字节并补上字符串结束符。外层 `strlcpy()` 把 `demo1234` 写进 `conninfo->pwd`。这块字符数组属于调用者的 `ConnectionInfo`，所以后面的 [MemoryContextDelete(conninfoContext)](../../src/backend/executor/replication_agent.c#L1085) 可以释放查询副本。

启动时，[prepare_bgw()](../../src/backend/synchdb/synchdb.c#L1475) 将整个结构体复制到共享内存。工作进程登录源库时需要其中的明文。

```c
memcpy(&(sdb_state->connectors[connectorid].conninfo), connInfo, sizeof(ConnectionInfo));
```

### FDW 如何复用同一段解密代码

[初始快照](../../src/sql/fdw/snapshot.sql#L62)和[结构同步](../../src/sql/fdw/schema_sync.sql#L62)都调用 `synchdb_prepare_initial_snapshot(p_connector_name)`。[FDW 准备函数](../../src/sql/fdw/prepare.sql#L154) 调用 `synchdb_decrypt_credential((data->>'pwd')::bytea)`，对 `fdw_ssl_cipher` 也只传入密文。这个 [SQL 函数](../../src/sql/fdw/prepare.sql#L61) 对应的 [C 入口](../../src/backend/synchdb/credentials.c#L245) 最终也调用 `synchdb_decrypt_password()`。

```c
if (PG_ARGISNULL(0))
    PG_RETURN_NULL();
PG_RETURN_TEXT_P(cstring_to_text(synchdb_decrypt_password(PG_GETARG_BYTEA_PP(0),
                    PG_ARGISNULL(1) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(1)))));
```

`PG_ARGISNULL(0)` 检查密文是否为空。FDW 调用时省略了第二个参数，其默认值为 SQL `NULL`，因此 `PG_ARGISNULL(1)` 为真，C 层使用服务器当前主口令。密钥轮换时仍可通过通用解密函数的第二个参数指定旧口令。

## 在测试库复现

在已安装 SynchDB 的空测试库中，以扩展所有者运行下面的 SQL。第一条查询调用 C 写入入口，第二条用 SQL 解密函数核对结果，第三条直接读取二进制包头。示例最后会回滚。

```sql
BEGIN;

SELECT synchdb_add_conninfo(
    'team''s_sync', '127.0.0.1', 3306, 'tester', 'demo1234',
    'inventory', 'null', 'null', 'null', 'mysql'
);

SELECT name,
       quote_literal(name) AS sql_literal,
       jsonb_typeof(data->'pwd') AS stored_type,
       pg_typeof((data->>'pwd')::bytea) AS read_type,
       octet_length((data->>'pwd')::bytea) AS packet_bytes,
       synchdb_decrypt_credential((data->>'pwd')::bytea) = 'demo1234' AS matches
FROM synchdb_conninfo
WHERE name = 'team''s_sync';

SELECT encode(substring(packet FROM 1 FOR 6), 'hex') AS skesk,
       encode(substring(packet FROM 16 FOR 3), 'hex') AS encrypted_header
FROM (
    SELECT (data->>'pwd')::bytea AS packet
    FROM synchdb_conninfo WHERE name = 'team''s_sync'
) AS sample;

ROLLBACK;
```

| name | sql_literal | stored_type | read_type | packet_bytes | matches |
| --- | --- | --- | --- | ---: | --- |
| `team's_sync` | `'team''s_sync'` | `string` | `bytea` | 74 | `t`（真） |

包头查询返回 `c30d04070302` 和 `d23901`。前者对应 [skesk_header](../../src/backend/synchdb/credentials.c#L31)，后者对应前面计算的包类型、长度和版本。第 7 到 15 字节是随机盐和计数编码，所以示例只核对固定部分。

### 实际走一次连接器的读取路径

上面的查询直接调用 `synchdb_decrypt_credential()`。为了验证 `ra_getConninfoByName()` 的实际行为，另一次测试在隔离库里重新创建了同名配置，保持工作进程未启动。每次准备好表中的一种状态后，单独执行 `SELECT synchdb_restart_connector('team''s_sync', 'initial')`，通过[重启入口](../../src/backend/synchdb/synchdb.c#L5753)读取配置。

| 测试记录的状态 | SQLSTATE | 错误消息节选 | 执行到的位置 |
| --- | --- | --- | --- |
| 保留 `demo1234` 的正常密文 | `XX000` | `does not have connector ID assigned` | 配置读取和解密成功，随后在[查找连接器 ID](../../src/backend/synchdb/synchdb.c#L5770) 时停止 |
| 仅翻转密文偏移 20 处的一位 | `22000` | `wrong key or corrupt SynchDB credential` | 已查到行，[解密校验失败](../../src/backend/synchdb/credentials.c#L231) |
| 删除示例记录 | `22023` | `connection name does not exist` | SPI 未查到行，`ra_getConninfoByName()` [返回 -1](../../src/backend/executor/replication_agent.c#L1008) |

PostgreSQL 16.9、17.6 和 18.0 都得到以上结果。第一行中的 ID 错误符合测试条件，因为示例只创建了配置，尚未启动工作进程。

带单引号的名称在配置查询阶段能够正确匹配。启动后更新 `isactive` 的代码仍直接拼接名称，因此带单引号时，后续状态更新可能出现 SQL 语法错误。[状态更新代码](../../src/backend/synchdb/synchdb.c#L5074)

密钥文件的权限要求和主口令轮换步骤见[连接器密钥管理与加解密实现](credential-key-management.md)。
