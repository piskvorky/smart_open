# v11.0.0

Version 11.0.0 requires Python 3.11, reads the stored bytes of Azure and GCS blobs, raises the exceptions that you would expect from the built-in `open`, and removes a few old APIs.
Tracked under [#1061](https://github.com/piskvorky/smart_open/issues/1061).
If you only call `smart_open.open()`, the last three sections do not affect you.

## Python 3.11 and newer cloud libraries required

Tracked in [#1067](https://github.com/piskvorky/smart_open/pull/1067) and [#1094](https://github.com/piskvorky/smart_open/pull/1094).
Python 3.10 is end of life and gets no more security updates.
pip keeps installing smart_open 10 there.

The `s3` extra now requires `boto3>=1.24.84`, from September 2022.
With older versions, every `s3://` URI raised `TypeError: Got unexpected keyword argument 'tcp_keepalive'`, unless you passed your own `client`.
If you use aiobotocore or s3fs in the same environment, you need `aiobotocore>=2.5.0`.

The `azure` extra now requires `azure-storage-blob>=12.23.0`, and no longer installs `azure-common`, which smart_open does not use.
If your own code imports `azure.common`, install it yourself:

```diff
- pip install 'smart_open[azure]'
+ pip install 'smart_open[azure]' azure-common
```

The `gcs` extra now requires `google-cloud-storage>=3.0.0`, which drops the upload when a `with` block raises.

## Azure and GCS ignore the Content-Encoding of a blob

Tracked in [#1054](https://github.com/piskvorky/smart_open/pull/1054) and [#1057](https://github.com/piskvorky/smart_open/pull/1057).
Blobs without a `Content-Encoding` need no change.
smart_open used to let the Azure and GCS libraries decode blobs with a `Content-Encoding` such as `gzip`.
That worked for a single `read()` and for small blobs, but streaming a larger blob lost data without an error, `seek()` failed, and a `.gz` blob raised `BadGzipFile`.
Now smart_open returns the stored bytes, like the other transports, and the `compression` parameter decides about decompression.
If such a blob has no matching extension, smart_open warns about it. Pass the compression yourself, or `compression='disable'` to get the stored bytes without the warning:

```diff
- fin = smart_open.open('gcs://bucket/data.csv')
+ fin = smart_open.open('gcs://bucket/data.csv', compression='.gz')
```

To let the GCS library decode as before, pass `transport_params={'blob_open_kwargs': {'raw_download': False}}`.
That is only safe for blobs that fit in `chunk_size` (40 MiB by default).

## Azure and GCS keep a leading slash in the blob name

Tracked in [#1092](https://github.com/piskvorky/smart_open/pull/1092).
URIs with a single slash after the bucket or container need no change.
`gcs://bucket//data.csv` used to open the blob `data.csv`. Now it opens `/data.csv`, as S3 URIs already do.
If your code adds the second slash by accident, strip it:

```diff
- fin = smart_open.open(f'gcs://bucket/{path}')
+ fin = smart_open.open(f'gcs://bucket/{path.lstrip("/")}')
```

## A `BlobClient` must match the blob in the URI

Tracked in [#1083](https://github.com/piskvorky/smart_open/pull/1083).
If you pass a `BlobServiceClient` or a `ContainerClient`, you need no change.
smart_open used to ignore the blob name in the URI when `client` was a `BlobClient`, so it could read or overwrite another blob.
Now it raises `ValueError`, as it already did for another container.
Use the name of the client's blob:

```diff
- fin = smart_open.open('azure://container/data.csv', transport_params={'client': blob_client})
+ fin = smart_open.open(f'azure://container/{blob_client.blob_name}', transport_params={'client': blob_client})
```

## Azure reads raise when the blob changes in between

Tracked in [#1086](https://github.com/piskvorky/smart_open/pull/1086).
Blobs that nobody writes to while you read them need no change.
smart_open downloads a blob in several requests, so when it was replaced in between, you got the start of the old version and the rest of the new one, without an error.
Now reading on raises `azure.core.exceptions.ResourceModifiedError`.
Every write to the blob counts, also new metadata or the same content uploaded again.
Only append blobs, such as logs, are not checked between the requests, because their existing bytes never change.
To read the current version, open the blob again.
To keep reading one version of a blob that changes often, pass the `BlobClient` of a snapshot as the `client`.

## HDFS URIs need an absolute path

Tracked in [#1039](https://github.com/piskvorky/smart_open/pull/1039).
`hdfs:///path/file` and `hdfs://host/path/file` need no change.
`hdfs:` and `viewfs:` URIs without a host now raise `RuntimeError: invalid HDFS URI` when their path does not start with `/`.
smart_open used to pass such a path to the `hdfs` command as is, so `hdfs:file:///etc/passwd` read a local file.
If you relied on a path relative to your HDFS home directory, write it out:

```diff
- fin = smart_open.open('hdfs:data/file.csv')
+ fin = smart_open.open('hdfs:///user/alice/data/file.csv')
```

## SSH, FTP and WebHDFS paths are no longer percent decoded

Tracked in [#1104](https://github.com/piskvorky/smart_open/pull/1104).
Paths without a percent sign need no change.
smart_open used to percent decode the path in SSH, FTP and WebHDFS URIs, so `my%20file.csv` opened the file `my file.csv`.
Now it opens the file `my%20file.csv`, as S3, GCS, Azure and local paths already do.
User names and passwords are still percent decoded, so keep writing `%40` for an `@` there.
If you encode the path, pass the plain name instead:

```diff
- fin = smart_open.open('sftp://user@host/my%20file.csv')
+ fin = smart_open.open('sftp://user@host/my file.csv')
```

Writing to an encoded path raises no error, but creates a file with that literal name.
A WebHDFS file name with a `?` no longer fits in a `webhdfs://` URI, so open it with `smart_open.webhdfs.open('http://host:port/webhdfs/v1/report%3F2.csv', 'rb')`.

## WebHDFS does not upload the rest of a failed `with` block

Tracked in [#1060](https://github.com/piskvorky/smart_open/pull/1060).
Blocks that end without an exception need no change.
When a `with` block raised, also through `sys.exit()` or Ctrl+C, smart_open used to upload the buffered bytes anyway, which stored a truncated file or the same part twice.
Now it drops them, like the S3, GCS, Azure and HDFS transports.
Parts of `min_part_size` bytes (50 MB by default) that were already uploaded stay, so a smaller file is left empty.
To keep what was written before an error, close the file yourself:

```diff
- with smart_open.open('webhdfs://host:port/path/file.txt', 'wb') as fout:
-     write_rows(fout)
+ fout = smart_open.open('webhdfs://host:port/path/file.txt', 'wb')
+ try:
+     write_rows(fout)
+ finally:
+     fout.close()
```

## Failed S3 writes raise `OSError`

Tracked in [#1071](https://github.com/piskvorky/smart_open/pull/1071).
A failed S3 write used to raise `ValueError` or botocore's `ClientError`, depending on the request that failed.
Now it raises the same exceptions as reads: `FileNotFoundError` for a missing bucket, `PermissionError` for denied access, and `OSError` for every other S3 error.
The first two are subclasses of `OSError`:

```diff
  try:
      with smart_open.open('s3://bucket/key', 'wb') as fout:
          fout.write(data)
- except (ValueError, botocore.exceptions.ClientError):
+ except OSError:
      ...
```

For the S3 error code, for example `PreconditionFailed`, read `error.backend_error.response['Error']['Code']`.
Connection errors and timeouts still raise the exceptions of botocore.

## Incomplete FTP downloads raise

Tracked in [#1085](https://github.com/piskvorky/smart_open/pull/1085).
When an FTP or FTPS download broke off, smart_open used to return the bytes received so far without an error.
Now reading to the end of the file raises one of `ftplib.all_errors`, like `ftplib` itself.
Closing a file before its end still raises nothing.
Two kinds of complete downloads can now fail as well:

- An FTPS server that does not end the TLS stream raises `ssl.SSLError`, because the file could have been cut off.
- If a firewall drops the idle control connection during a long download, the server's confirmation never arrives, and smart_open waits for it forever by default. Set a timeout to get a `TimeoutError` instead:

```diff
- fin = smart_open.open('ftp://user@host/file')
+ fin = smart_open.open('ftp://user@host/file', transport_params={'timeout': 60})
```

## HTTP reads keep raising after a failed read

Tracked in [#1091](https://github.com/piskvorky/smart_open/pull/1091).
If you do not catch errors from reads, you need no change.
When the connection timed out or broke off during a read, the first read raised, but reading on could return `b""` as if the file had ended.
Now `read()` and `readline()` raise `OSError` until a seek succeeds, like after a failed range request.
To retry from the last byte returned, seek first:

```diff
  try:
      data = fin.read()
  except (OSError, urllib3.exceptions.HTTPError):
+     fin.seek(fin.tell())
      data = fin.read()
```

If the server does not support range requests, open the URL again.

## WebHDFS reads keep raising after a failed read

Tracked in [#1103](https://github.com/piskvorky/smart_open/pull/1103).
If you do not catch errors from reads, you need no change.
As with HTTP, reading on after a failed read could return `b""` as if the file had ended.
Now every later read raises `OSError`. WebHDFS streams cannot seek, so open the URI again to retry.

## An invalid mode raises `ValueError`

Tracked in [#1072](https://github.com/piskvorky/smart_open/pull/1072) and [#1076](https://github.com/piskvorky/smart_open/pull/1076).
`smart_open.open(uri, 'z')` now raises `ValueError` for every URI, like the built-in `open`.
It used to raise `NotImplementedError`, except for uncompressed local files.
A valid mode that a transport does not support still raises `NotImplementedError`, for example `'ab'` on S3, and now also `'rb+'` on FTP, which used to raise `ValueError`.
`'rb+'`, `'wb+'` and `'ab+'` on a compressed file now raise `ValueError` for every URI, before the file is opened.
Local and SSH files already raised it, but `'wb+'` emptied the file first.

## UTF-16 and UTF-32 text starts with a byte order mark

Tracked in [#1100](https://github.com/piskvorky/smart_open/pull/1100).
If you do not write text with `encoding='utf-16'` or `encoding='utf-32'`, you need no change.
smart_open used to leave out the byte order mark for most transports and compressed files, so reading the text back with the same encoding failed.
Now it writes the mark at the start of the file.
If you write the mark yourself, remove that:

```diff
  with smart_open.open('s3://bucket/data.csv', 'w', encoding='utf-16') as fout:
-     fout.write('\ufeff')
      fout.write(text)
```

To write no mark, name the byte order, such as `encoding='utf-16-le'`.

## S3 `to_boto3()` removed

Tracked in [#1069](https://github.com/piskvorky/smart_open/pull/1069).
The file objects for S3 no longer have a `to_boto3()` method, which was deprecated in v10.1.0.
Create the boto3 object yourself:

```diff
  resource = boto3.resource('s3')
- with smart_open.open('s3://bucket/key') as fin:
-     obj = fin.to_boto3(resource)
+ obj = resource.Object('bucket', 'key')
```

For a specific version, use `resource.ObjectVersion('bucket', 'key', version_id)`.

`smart_open.s3.Reader` also loses its `terminate()` method, which did nothing.
If you called it, delete the call.

## S3 and Azure readers no longer accept `line_terminator`

Tracked in [#1070](https://github.com/piskvorky/smart_open/pull/1070).
`smart_open.s3.Reader` and `smart_open.azure.Reader` now always split lines at `\n`, like every binary stream, and take the parameters after `buffer_size` as keywords only.
For `\r\n` or `\r`, read text instead:

```diff
- fin = smart_open.s3.Reader('bucket', 'key', line_terminator=b'\r\n')
+ fin = smart_open.open('s3://bucket/key', newline='\r\n')
```

For any other separator, split the bytes yourself, for example `fin.read().split(b'\0')`.

## `smart_open.ftp.open` takes its options as keyword arguments

Tracked in [#1068](https://github.com/piskvorky/smart_open/pull/1068).
`smart_open.open('ftp://...', transport_params=...)` needs no change.
If you call `smart_open.ftp.open` directly, pass `timeout`, `source_address` and `encoding` as keyword arguments, like for every other transport:

```diff
- fin = smart_open.ftp.open('/path/file', 'rb', host='host', user='user', transport_params={'timeout': 10})
+ fin = smart_open.ftp.open('/path/file', 'rb', host='host', user='user', timeout=10)
```

## Aliases for old unit tests removed

Tracked in [#1066](https://github.com/piskvorky/smart_open/pull/1066).
`smart_open.webhdfs.convert_to_http_uri` is gone without a replacement, and `smart_open.smart_open_lib._parse_uri` was another name for `smart_open.parse_uri`:

```diff
- from smart_open.smart_open_lib import _parse_uri
+ from smart_open import parse_uri
```

# v10.0.0

Version 10.0.0 checks SSH host keys, always applies `~/.ssh/config`, and ignores its GSSAPI options.

## SSH refuses servers that are not in known_hosts

Tracked in [#1012](https://github.com/piskvorky/smart_open/pull/1012).
Servers already in `~/.ssh/known_hosts` need no change.
smart_open used to accept any server missing from `~/.ssh/known_hosts` and send it your password and data, so an attacker could pose as the server.
Now it raises `paramiko.SSHException: Server 'sftp.example.com' not found in known_hosts`, like OpenSSH in a script.
Fix it in one of these ways:

1. Add the server to `~/.ssh/known_hosts` (`-p <port>` for other ports), and check its fingerprint with the server's admin:
   ```sh
   ssh-keyscan sftp.example.com >> ~/.ssh/known_hosts
   ```
2. If you cannot write to `~/.ssh`, or your `~/.ssh/config` sets `UserKnownHostsFile` (which smart_open ignores), pass a known_hosts file of your own.
   smart_open reads it in addition to `~/.ssh/known_hosts`:
   ```diff
   - fin = smart_open.open('sftp://user@sftp.example.com/file.csv')
   + fin = smart_open.open('sftp://user@sftp.example.com/file.csv', transport_params={'known_hosts': '/app/known_hosts'})
   ```
3. To accept unknown servers as before, only on a network you trust, set this in `~/.ssh/config` (`no` and `off` work too):
   ```
   Host sftp.example.com
     StrictHostKeyChecking accept-new
   ```

## SSH always applies `~/.ssh/config`

Tracked in [#1013](https://github.com/piskvorky/smart_open/pull/1013).
smart_open used to skip `~/.ssh/config` when user, password, port and `connect_kwargs` were all passed, so `connect_kwargs={}` instead of `None` silently turned the config off.
Now the config always applies, and the values you pass still win over it.
If you passed all of them, check that your config still fits:

* A host that is an alias in `~/.ssh/config` now connects to its `HostName`.
* `ConnectTimeout`, `Compression` and the GSSAPI options in the config now apply, unless `connect_kwargs` sets them.
* `StrictHostKeyChecking no` in the config now accepts unknown servers.

## SSH ignores the GSSAPI options in `~/.ssh/config`

Tracked in [#1014](https://github.com/piskvorky/smart_open/pull/1014).
smart_open no longer reads `GSSAPIAuthentication`, `GSSAPIKeyExchange`, `GSSAPIDelegateCredentials` and `GSSAPITrustDns` from `~/.ssh/config`.
paramiko 5 removed GSSAPI, so this only matters with paramiko below 5.
There, pass the options in `connect_kwargs`, and keep `gss_deleg_creds=False` unless the server needs your Kerberos ticket, because paramiko forwards it by default:

```diff
- fin = smart_open.open('sftp://user@sftp.example.com/file.csv')
+ fin = smart_open.open('sftp://user@sftp.example.com/file.csv', transport_params={'connect_kwargs': {'gss_auth': True, 'gss_deleg_creds': False}})
```

# v9.0.0

Version 9.0.0 pins HTTP range requests to the version first read, which fails seeks against servers whose validators change between requests.
HTTP seeks and reads also raise now where they used to return wrong or truncated bytes.
Code that never seeks, or that reads from servers which honour `Range` and keep stable validators, needs no change.

## HTTP range requests are pinned to the first response

Tracked in [#987](https://github.com/piskvorky/smart_open/pull/987) and [#988](https://github.com/piskvorky/smart_open/pull/988).
Range requests, from `seek()` and from reads that continue a range the server cut short, now send `If-Match` with the strong ETag of the first response, or `If-Unmodified-Since` with its Last-Modified.
A resource replaced in between now fails with `requests.HTTPError` (412) instead of mixing bytes of both versions.
Servers that hand out different strong ETags for the same bytes, for example inode based ETags behind a load balancer, fail the same way.
To read regardless, send `If-Match: *`.
Up to v10.0.3, `headers` replaced the default headers, so keep `Accept-Encoding: identity` there as well:

```diff
- fin = smart_open.open(url, 'rb')
+ fin = smart_open.open(url, 'rb', transport_params={'headers': {'Accept-Encoding': 'identity', 'If-Match': '*'}})
```

## HTTP seeks and reads raise instead of returning wrong bytes

Tracked in [#981](https://github.com/piskvorky/smart_open/pull/981), [#987](https://github.com/piskvorky/smart_open/pull/987) and [#989](https://github.com/piskvorky/smart_open/pull/989).

* A nonzero `seek()` on a server that ignores `Range` and answers 200 raises `io.UnsupportedOperation` instead of reading from the start. Rewinding to 0 still works.
* `seek(-n, 2)` on a response without Content-Length raises `io.UnsupportedOperation` instead of reading the whole file.
* A 206 whose Content-Range or body length does not match the request raises `OSError`.
* After a failed range request, `read()` and `readline()` raise `OSError` instead of returning `b""` until a seek succeeds. `fin.seek(fin.tell())` retries from the last byte returned.

## `smart_open[ssh]` requires paramiko 3.2

Tracked in [#982](https://github.com/piskvorky/smart_open/pull/982).
Cached SSH connections are now keyed by password and connect options too, so a call with other credentials opens its own connection.
The `ssh` extra now requires `paramiko>=3.2`, whose fingerprint based `PKey.__repr__` lets a fresh `pkey` object for the same key reuse the cached connection.

# v8.0.0

Version 8.0.0 drops several long-deprecated APIs and backwards-compat shims that had been emitting warnings (or were no-ops) for years.
Tracked under [#926](https://github.com/piskvorky/smart_open/issues/926).

## `smart_open.s3_iter_bucket` removed

Tracked in [#927](https://github.com/piskvorky/smart_open/pull/927).
The top-level `smart_open.s3_iter_bucket` wrapper has been removed.
Import `iter_bucket` from `smart_open.s3` instead:

```diff
- from smart_open import s3_iter_bucket
+ from smart_open.s3 import iter_bucket as s3_iter_bucket
```

## Top-level `smart_open.smart_open()` removed

Tracked in [#928](https://github.com/piskvorky/smart_open/pull/928).
The compatibility wrapper around `smart_open.open()` has been removed.
Call `smart_open.open()` directly; if you were using `ignore_extension=True`, switch to `compression='disable'`:

```diff
- fin = smart_open.smart_open('s3://bucket/key.gz', 'rb', ignore_extension=True)
+ fin = smart_open.open('s3://bucket/key.gz', 'rb', compression='disable')
```

## `smart_open_lib` backwards-compat re-exports removed

Tracked in [#929](https://github.com/piskvorky/smart_open/pull/929).
The underscored re-export aliases in `smart_open.smart_open_lib` are gone.
Import the canonical names from `smart_open.utils` (the public `smart_open.register_compressor` continues to work):

```diff
- from smart_open.smart_open_lib import _check_kwargs, _inspect_kwargs
+ from smart_open.utils import check_kwargs, inspect_kwargs
```

## `s3.iter_bucket` `session_kwargs` is now a dict

Tracked in [#930](https://github.com/piskvorky/smart_open/pull/930).
`smart_open.s3.iter_bucket` no longer accepts session keyword arguments via `**session_kwargs`.
Pass a single `session_kwargs` dict instead:

```diff
  smart_open.s3.iter_bucket(
      bucket,
-     aws_access_key_id='id',
-     aws_secret_access_key='secret',
+     session_kwargs={
+         'aws_access_key_id': 'id',
+         'aws_secret_access_key': 'secret',
+     },
  )
```

## `concurrency.create_pool` and `ConcurrentFuturesPool` removed

Tracked in [#931](https://github.com/piskvorky/smart_open/pull/931).
The `create_pool` context manager and `ConcurrentFuturesPool` class are gone.
Use `smart_open.concurrency.ThreadPoolExecutor` directly:

```diff
- with smart_open.concurrency.create_pool(processes=8) as pool:
-     for result in pool.imap_unordered(fn, items):
-         ...
+ with smart_open.concurrency.ThreadPoolExecutor(max_workers=8) as pool:
+     for result in pool.imap(fn, items):
+         ...
```

## `compression.tweak_close()` removed

Tracked in [#933](https://github.com/piskvorky/smart_open/pull/933).
The `smart_open.compression.tweak_close()` helper has been removed.
`smart_open.open().__exit__` already calls `__exit__` on the underlying filestream, so the helper's behaviour is provided by the standard exit path — drop the call.

## GCS `buffer_size` and `line_terminator` parameters removed

Tracked in [#935](https://github.com/piskvorky/smart_open/pull/935).
`smart_open.gcs.open()` and `smart_open.gcs.Reader()` no longer accept `buffer_size` or `line_terminator` (`Reader` only).
They have been no-ops emitting a `UserWarning` for years.
Drop them from your call sites:

```diff
- smart_open.gcs.open(bucket, blob, 'rb', buffer_size=8192)
+ smart_open.gcs.open(bucket, blob, 'rb')
```

## GCS writer `terminate()` no longer exists

Tracked in [#936](https://github.com/piskvorky/smart_open/pull/936).
The no-op `.terminate()` monkey-patch on the google-cloud-storage blob writer has been removed.
It had been a silent no-op for years ([Google deprecated resumable-upload termination upstream](https://cloud.google.com/storage/docs/resumable-uploads)).
Rely on the writer's context manager or `.close()` for normal completion.

## S3 `open_uri` deprecated transport-parameter warnings removed

Tracked in [#937](https://github.com/piskvorky/smart_open/pull/937).
The `UserWarning` that `smart_open.s3.open_uri` emitted for the legacy resource-API transport parameters (`multipart_upload_kwargs`, `object_kwargs`, `resource`, `resource_kwargs`, `session`, `singlepart_upload_kwargs`) is gone.
These parameters had already been unsupported since v5.0.0 — see [v5.0.0](#v500) below for the actual translation recipes.

## S3 URIs no longer accept embedded `host[:port]` or the `s3u` scheme

Tracked in [#385](https://github.com/piskvorky/smart_open/issues/385).
The non-standard `s3://key:secret@host:port@bucket/key` form (and its `s3u://` http variant) is no longer parsed.
It broke [RFC 3986](https://www.rfc-editor.org/rfc/rfc3986) by stuffing two `@` separators into the authority, made S3 URI parsing the most fiddly code in the library, and was rarely used in practice.
Build a boto3 client with the desired `endpoint_url` (and credentials) and pass it via `transport_params['client']` instead:

```diff
- smart_open.open('s3://key:secret@host:1234@bucket/key')
+ client = boto3.client(
+     's3',
+     endpoint_url='https://host:1234',
+     aws_access_key_id='key',
+     aws_secret_access_key='secret',
+ )
+ smart_open.open('s3://bucket/key', transport_params={'client': client})
```

For an `s3u://` URL (http endpoint), pass `endpoint_url='http://host:1234'` to the client.
The `s3`, `s3n`, and `s3a` schemes continue to work, as does the `s3://key:secret@bucket/key` form for embedding credentials in the URL.

## GCS canonical scheme is now `gcs://`

Tracked in [#598](https://github.com/piskvorky/smart_open/issues/598).
Documentation and examples now use `gcs://bucket/blob` as the canonical GCS URI form, matching the `smart_open.gcs` module name and the `smart_open[gcs]` extras.
The `gs://` scheme keeps working as a backwards-compatible alias — no code change required if you are already using it — but prefer `gcs://` in new code:

```diff
- smart_open.open('gs://my_bucket/my_file.txt')
+ smart_open.open('gcs://my_bucket/my_file.txt')
```

## S3 URIs now recognise `?versionId=...`

Tracked in [#595](https://github.com/piskvorky/smart_open/issues/595).
`smart_open.open('s3://bucket/key?versionId=v1')` now extracts the `versionId` query parameter and forwards it as `version_id` to `smart_open.s3.open`, matching the convention used by [s3fs](https://s3fs.readthedocs.io/en/latest/api.html#s3fs.core.S3FileSystem.split_path) and the AWS CLI:

```diff
- smart_open.open('s3://bucket/key', transport_params={'version_id': 'v1'})
+ smart_open.open('s3://bucket/key?versionId=v1')
```

Other `?...` content in the key is preserved as before (the `QUESTION_MARK_PLACEHOLDER` workaround in `smart_open.utils.safe_urlsplit` still keeps unrelated query strings attached to the key).
`transport_params['version_id']` still wins if both are set, with a `UserWarning`.

If you have a legitimate `?versionId=...` substring in your S3 key, call `smart_open.s3.open(bucket, key, ...)` directly with the raw key to bypass URI parsing.

# v7.0.0

Tracked in [#786](https://github.com/piskvorky/smart_open/pull/786) (fixes [#684](https://github.com/piskvorky/smart_open/issues/684)).
`smart_open.open()` now propagates `__exit__`/`close()` down to the underlying transport stream.
Previously the compression layer swallowed the `__exit__` call on the wrapped filestream, so e.g. an interrupted S3 multipart upload was never aborted, leaving billable orphan parts behind.

If you hand your own file object to `smart_open.open()` (for example to add a compression layer), note that closing the returned object now also closes the object you passed in.

# v6.0.0

smart_open versions 6.0.0 and above no longer support the `ignore_ext` parameter.
Use the `compression` parameter instead:

```diff
- fin = smart_open.open("/path/file.gz", ignore_ext=True)
+ fin = smart_open.open("/path/file.gz", compression="disable")

- fin = smart_open.open("/path/file.gz", ignore_ext=False)
+ fin = smart_open.open("/path/file.gz")
```

`compression` also accepts a specific codec:

```python
fin = smart_open.open(
    "/path/file.gz", compression="infer_from_extension"
)  # the default; explicit if you prefer
fin = smart_open.open("/path/file", compression=".gz")
```

# v5.0.0

Version of smart_open prior to 5.0.0 used the boto3 [resource API](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html#service-resource) for communicating with S3.
This API was easy to integrate for smart_open developers, but this came at a cost: it was not thread- or multiprocess-safe.
Furthermore, as smart_open supported more and more options, the transport parameter list grew, making it less maintainable.

Starting with version 5.0.0, smart_open uses the [client API](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html#client) instead of the resource API.
Functionally, very little changes for the smart_open user.
The only difference is in passing transport parameters to the S3 backend.

More specifically, the following S3 transport parameters are no longer supported:

- `multipart_upload_kwargs`
- `object_kwargs`
- `resource`
- `resource_kwargs`
- `session`
- `singlepart_upload_kwargs`

**If you weren't using the above parameters, nothing changes for you.**

However, if you were using any of the above, then you need to adjust your code.
Here are some quick recipes below.

If you were previously passing `session`, then construct an S3 client from the session and pass that instead:

```diff
- smart_open.open('s3://bucket/key', transport_params={'session': session})
+ smart_open.open('s3://bucket/key', transport_params={'client': session.client('s3')})
```

If you were passing `resource`, then replace the resource with a client, and pass that instead:

```diff
- resource = session.resource('s3', **resource_kwargs)
- smart_open.open('s3://bucket/key', transport_params={'resource': resource})
+ client = session.client('s3')
+ smart_open.open('s3://bucket/key', transport_params={'client': client})
```

If you were passing any of the `*_kwargs` parameters, you will need to include them in `client_kwargs`, keeping in mind the following transformations.

| Parameter name             | Resource API method                                                                                                                                          | Client API function                                                                                                                                            |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `multipart_upload_kwargs`  | [S3.Object.initiate_multipart_upload](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html#S3.Object.initiate_multipart_upload) | [S3.Client.create_multipart_upload](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html#S3.Client.create_multipart_upload)      |
| `object_kwargs`            | [S3.Object.get](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html#S3.ObjectSummary.get)                                      | [S3.Client.get_object](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html#S3.Client.get_object)                                |
| `resource_kwargs`          | S3.resource                                                                                                                                                   | [S3.client](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html#client)                                                         |
| `singlepart_upload_kwargs` | [S3.Object.put](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html#S3.ObjectSummary.put)                                      | [S3.Client.put_object](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html#S3.Client.put_object)                                |

Most of the above is self-explanatory, with the exception of `resource_kwargs`.
These were previously used mostly for passing a custom endpoint URL.

The `client_kwargs` dict can thus contain the following members:

- `S3.Client`: initializer parameters, e.g. those to pass directly to the `boto3.client` function, such as `endpoint_url`.
- `S3.Client.create_multipart_upload`
- `S3.Client.get_object`
- `S3.Client.put_object`

Here's a before-and-after example for connecting to a custom endpoint:

```diff
  session = boto3.Session(profile_name='digitalocean')
- resource_kwargs = {'endpoint_url': 'https://ams3.digitaloceanspaces.com'}
- with open('s3://bucket/key.txt', 'wb', transport_params={'resource_kwarg': resource_kwargs}) as fout:
+ client = session.client('s3', endpoint_url='https://ams3.digitaloceanspaces.com')
+ with open('s3://bucket/key.txt', 'wb', transport_params={'client': client}) as fout:
      fout.write(b'here we stand')
```

See [README](README.md) and [HOWTO](HOWTO.md) for more examples.

# v4.0.0

Tracked in [#562](https://github.com/piskvorky/smart_open/pull/562).
Version 4.0.0 drops Python 3.5; the minimum supported version is now Python 3.6.

As of [4.0.1](https://github.com/piskvorky/smart_open/commit/53c1317), `requests` is no longer installed by default.
Install the relevant extra if you open `http://`, `https://`, or `webhdfs://` URLs:

```diff
- pip install smart_open
+ pip install smart_open[http]
```

# v3.0.0

Smart_open has grown over the years to cover a lot of different storages, each with a different set of library dependencies. Not everybody needs *all* of them, so to make each smart_open installation leaner and faster, version 3.0.0 introduced a new, backward-incompatible installation method:

- smart_open < 3.0.0: All dependencies were installed by default. No way to select just a subset during installation.
- smart_open >= 3.0.0: No dependencies installed by default. Install the ones you need with e.g. `pip install smart_open[s3]` (only AWS), or `smart_open[all]` (install everything = same behaviour as < 3.0.0; use this for backward compatibility).

You can read more about the motivation and internal discussions for this change [here](https://github.com/piskvorky/smart_open/issues/443).

# v2.0.0

Tracked in [#471](https://github.com/piskvorky/smart_open/pull/471).
Version 2.0.0 drops Python 2; only Python 3.5 and above is supported.
No pin is needed if you are still on Python 2.7: `pip install smart_open` resolves to `1.10.1`, the last version that supports it.
The `python_requires` specifier was only added in 2.0.0, so the intermediate 1.11.0 and 1.11.1 releases are yanked on PyPI to keep pip from installing them on Python 2.7.

# v1.8.1

Since 1.8.1, there is a `smart_open.open` function that replaces `smart_open.smart_open`.
The new function offers several advantages over the old one:

- 100% compatible with the built-in `open` function (aka `io.open`): it accepts all
  the parameters that the built-in `open` accepts.
- The default open mode is now "r", the same as for the built-in `open`.
  The default for the old `smart_open.smart_open` function used to be "rb".
- Fully documented keyword parameters (try `help("smart_open.open")`)

The instructions below will help you migrate to the new function painlessly.

First, update your imports:

```diff
- from smart_open import smart_open
+ from smart_open import open
```

In general, `smart_open` uses `io.open` directly, where possible, so if your
code already uses `open` for local file I/O, then it will continue to work.
If you want to continue using the built-in `open` function for e.g. debugging,
then you can `import smart_open` and use `smart_open.open`.

**The default read mode is now "r" (read text).**
If your code was implicitly relying on the default mode being "rb" (read
binary), you'll need to update it and pass "rb" explicitly:

```diff
  import smart_open
- smart_open.smart_open('s3://commoncrawl/robots.txt').read(32)  # 'rb' used to be the default
+ smart_open.open('s3://commoncrawl/robots.txt', 'rb').read(32)
```

The `ignore_extension` keyword parameter is now called `ignore_ext`.
It behaves identically otherwise.

The most significant change is in the handling of keyword parameters for the
transport layer, e.g. HTTP, S3, etc. The old function accepted these directly;
the new function bundles them into a `transport_params` dict:

```diff
  url = 's3://smart-open-py37-benchmark-results/test.txt'
- session = boto3.Session(profile_name='smart_open')
- smart_open.smart_open(url, 'r', session=session).read(32)
+ params = {'session': boto3.Session(profile_name='smart_open')}
+ open(url, 'r', transport_params=params).read(32)
```

Renamed parameters:

- `s3_upload` ->  `multipart_upload_kwargs`
- `s3_session` -> `session`

Removed parameters:

- `profile_name`

**The profile_name parameter has been removed.**
Pass an entire `boto3.Session` object instead:

```diff
  url = 's3://smart-open-py37-benchmark-results/test.txt'
- smart_open.smart_open(url, 'r', profile_name='smart_open').read(32)
+ params = {'session': boto3.Session(profile_name='smart_open')}
+ open(url, 'r', transport_params=params).read(32)
```

See `help("smart_open.open")` for the full list of acceptable parameter names,
or view the help online [here](https://github.com/piskvorky/smart_open/blob/master/help.txt).

If you pass an invalid parameter name, the `smart_open.open` function will warn you about it.
Keep an eye on your logs for WARNING messages from `smart_open`.
