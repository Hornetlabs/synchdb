/*
 * Connector credentials use the default pgp_sym_encrypt(text, text) format.
 * All supported credential fields fit in OpenPGP's one-octet packet lengths.
 */
#include "postgres.h"

#include <sys/stat.h>
#include <unistd.h>
#include <openssl/evp.h>
#include <openssl/sha.h>

#include "common/string.h"
#include "fmgr.h"
#include "mb/pg_wchar.h"
#include "port/pg_bswap.h"
#include "storage/fd.h"
#include "synchdb/synchdb.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "varatt.h"

PG_FUNCTION_INFO_V1(synchdb_encrypt_credential);
PG_FUNCTION_INFO_V1(synchdb_decrypt_credential);

static char *master_key_file;
static char *cached_key;
static const char legacy_key[] = "930e62fb8c40086c23f543357a023c0c";

/* RFC 4880, sections 5.3 and 5.13. AES-128, iterated salted SHA-1. */
static const uint8 skesk_header[] = {0xc3, 13, 4, 7, 3, 2};
static const uint8 mdc_header[] = {0xd3, SHA_DIGEST_LENGTH};
#define MDC_SIZE (2 + SHA_DIGEST_LENGTH)

typedef struct
{
	uint8		skesk[sizeof(skesk_header)];
	uint8		salt[8];
	uint8		count;
	uint8		tag;
	uint8		length;
	uint8		version;
} CredentialHeader;

typedef struct
{
	uint8		prefix[18];		/* AES block plus two repeated check bytes */
	uint8		tag;
	uint8		length;
	uint8		format;
	uint8		filename_length;
	uint8		timestamp[4];
	uint8		value[SYNCHDB_CONNINFO_PASSWORD_SIZE + MDC_SIZE];
} CredentialBody;

StaticAssertDecl(1 + sizeof(CredentialBody) < 192,
				 "credential packets must fit a one-octet OpenPGP length");

static void
assign_key_file(const char *path, void *extra)
{
	if (cached_key)
	{
		explicit_bzero(cached_key, strlen(cached_key));
		pfree(cached_key);
		cached_key = NULL;
	}
}

void
synchdb_init_credentials(void)
{
	DefineCustomStringVariable("synchdb.master_key_file",
							   "File containing the passphrase for connector credentials.",
							   NULL, &master_key_file, "", PGC_SIGHUP, GUC_SUPERUSER_ONLY,
							   NULL, assign_key_file, NULL);
}

static const char *
get_master_key(void)
{
	FILE	   *file;
	struct stat st;
	char	   *key;

	if (!master_key_file[0])
		return legacy_key;
	if (cached_key)
		return cached_key;

	file = AllocateFile(master_key_file, PG_BINARY_R);
	if (file == NULL || fstat(fileno(file), &st) != 0)
		ereport(ERROR, (errcode_for_file_access(),
						errmsg("could not open SynchDB master key file \"%s\": %m", master_key_file)));
	if (!S_ISREG(st.st_mode) || st.st_uid != geteuid() ||
		(st.st_mode & (S_IRWXG | S_IRWXO)) != 0)
		ereport(ERROR, (errcode(ERRCODE_CONFIG_FILE_ERROR),
						errmsg("SynchDB master key file must be a private regular file owned by the PostgreSQL service account")));

	key = pg_get_line(file, NULL);
	if (ferror(file))
		ereport(ERROR, (errcode_for_file_access(),
						errmsg("could not read SynchDB master key file: %m")));
	FreeFile(file);
	if (key == NULL || strlen(key) != st.st_size || pg_strip_crlf(key) == 0)
		ereport(ERROR, (errcode(ERRCODE_CONFIG_FILE_ERROR),
						errmsg("SynchDB master key file must contain one nonempty line")));
	cached_key = MemoryContextStrdup(TopMemoryContext, key);
	explicit_bzero(key, strlen(key));
	pfree(key);
	return cached_key;
}

/*
 * Older 1.0 FDW functions require the public legacy passphrase. Current
 * FDW functions use NULL to select the private key in the credential reader.
 */
text *
synchdb_legacy_snapshot_key(void)
{
	if (strcmp(get_master_key(), legacy_key) == 0)
		return cstring_to_text(legacy_key);
	return NULL;
}

/* RFC 4880 section 3.7.1.3 hashes repeated salt/passphrase pairs. */
static bool
derive_key(const CredentialHeader *header, const char *passphrase, uint8 *key)
{
	size_t		passlen = strlen(passphrase);
	size_t		count = (16 + (header->count & 15)) << ((header->count >> 4) + 6);
	EVP_MD_CTX *ctx = EVP_MD_CTX_new();
	bool		ok = ctx && EVP_DigestInit_ex(ctx, EVP_sha1(), NULL) == 1;

	count = Max(count, sizeof(header->salt) + passlen);
	while (ok && count > 0)
	{
		size_t		n = Min(count, sizeof(header->salt));

		ok = EVP_DigestUpdate(ctx, header->salt, n) == 1;
		count -= n;
		n = Min(count, passlen);
		ok = ok && EVP_DigestUpdate(ctx, passphrase, n) == 1;
		count -= n;
	}
	ok = ok && EVP_DigestFinal_ex(ctx, key, NULL) == 1;
	EVP_MD_CTX_free(ctx);
	return ok;
}

static void
crypt_body(const CredentialHeader *header, const char *key_override, bool encrypt,
		   const uint8 *input, uint8 *output, int len)
{
	static const uint8 iv[16] = {0};
	uint8		key[SHA_DIGEST_LENGTH];	/* AES-128 uses the first 16 bytes */
	const char *passphrase = key_override ? key_override : get_master_key();
	EVP_CIPHER_CTX *ctx = EVP_CIPHER_CTX_new();
	int			written;
	bool		ok;

	ok = ctx && derive_key(header, passphrase, key) &&
		EVP_CipherInit_ex(ctx, EVP_aes_128_cfb128(), NULL, key, iv, encrypt) == 1 &&
		EVP_CipherUpdate(ctx, output, &written, input, len) == 1 && written == len &&
		EVP_CipherFinal_ex(ctx, output + written, &written) == 1 && written == 0;
	EVP_CIPHER_CTX_free(ctx);
	explicit_bzero(key, sizeof(key));
	if (!ok)
		elog(ERROR, "could not process SynchDB credential with OpenSSL");
}

bytea *
synchdb_encrypt_password(const char *value)
{
	size_t		len = strlen(value);
	size_t		bodylen = offsetof(CredentialBody, value) + len + MDC_SIZE;
	bytea	   *result;
	CredentialHeader *header;
	CredentialBody body;
	uint32		timestamp = pg_hton32((uint32) time(NULL));

	if (len > SYNCHDB_CONNINFO_PASSWORD_SIZE)
		elog(ERROR, "SynchDB credential is too long");
	result = palloc(VARHDRSZ + sizeof(*header) + bodylen);
	SET_VARSIZE(result, VARHDRSZ + sizeof(*header) + bodylen);
	header = (CredentialHeader *) VARDATA(result);
	memcpy(header->skesk, skesk_header, sizeof(skesk_header));
	if (!pg_strong_random(header->salt, sizeof(header->salt)) ||
		!pg_strong_random(&header->count, 1) || !pg_strong_random(body.prefix, 16))
		elog(ERROR, "could not generate random bytes for SynchDB credential");
	header->count = 96 + (header->count & 31);
	header->tag = 0xd2;
	header->length = 1 + bodylen;
	header->version = 1;

	memcpy(body.prefix + 16, body.prefix + 14, 2);
	body.tag = 0xcb;			/* literal text packet */
	body.length = 6 + len;
	body.format = 't';
	body.filename_length = 0;
	memcpy(body.timestamp, &timestamp, sizeof(timestamp));
	memcpy(body.value, value, len);
	memcpy(body.value + len, mdc_header, sizeof(mdc_header));
	if (!EVP_Digest(&body, bodylen - SHA_DIGEST_LENGTH, body.value + len + 2,
					NULL, EVP_sha1(), NULL))
		elog(ERROR, "could not hash SynchDB credential");
	crypt_body(header, NULL, true, (uint8 *) &body, (uint8 *) (header + 1), bodylen);
	explicit_bzero(&body, sizeof(body));
	return result;
}

char *
synchdb_decrypt_password(bytea *packet, const char *key_override)
{
	const CredentialHeader *header = (const CredentialHeader *) VARDATA_ANY(packet);
	int			bodylen = (int) VARSIZE_ANY_EXHDR(packet) - (int) sizeof(*header);
	int			len = bodylen - (int) offsetof(CredentialBody, value) - MDC_SIZE;
	CredentialBody body;
	uint8		digest[SHA_DIGEST_LENGTH];
	char	   *result;

	if (len < 0 || len > SYNCHDB_CONNINFO_PASSWORD_SIZE ||
		memcmp(header->skesk, skesk_header, sizeof(skesk_header)) != 0 ||
		header->tag != 0xd2 || header->length != 1 + bodylen || header->version != 1)
		goto invalid;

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

invalid:
	explicit_bzero(&body, sizeof(body));
	ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
					errmsg("wrong key or corrupt SynchDB credential")));
}

Datum
synchdb_encrypt_credential(PG_FUNCTION_ARGS)
{
	PG_RETURN_BYTEA_P(synchdb_encrypt_password(text_to_cstring(PG_GETARG_TEXT_PP(0))));
}

/* The optional second argument preserves explicit-key FDW snapshot calls. */
Datum
synchdb_decrypt_credential(PG_FUNCTION_ARGS)
{
	if (PG_ARGISNULL(0))
		PG_RETURN_NULL();
	PG_RETURN_TEXT_P(cstring_to_text(synchdb_decrypt_password(PG_GETARG_BYTEA_PP(0),
						PG_ARGISNULL(1) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(1)))));
}
