# 10.1.0, 2026-12-26

- [s3] Send the whole part again when an upload is retried (PR [#1041](https://github.com/piskvorky/smart_open/pull/1041), [@Bungic](https://github.com/Bungic))
- [s3] Stop requesting an empty response body forever (PR [#1043](https://github.com/piskvorky/smart_open/pull/1043), [@mti4V2](https://github.com/mti4V2))
- [s3] Keep upload options when nothing is written (PR [#1056](https://github.com/piskvorky/smart_open/pull/1056), [@sadiqkhzn](https://github.com/sadiqkhzn))
- [ftp] Do not warn about supported transport_params (PR [#1052](https://github.com/piskvorky/smart_open/pull/1052), [@Kelpy2004](https://github.com/Kelpy2004))
- [ftp,ssh] Keep question marks and hashes in file names when parsing URIs (PR [#1050](https://github.com/piskvorky/smart_open/pull/1050), [@M-Colley](https://github.com/M-Colley))
- [ssh] Free the SFTP channel when a stream closes, and recover from a failed reconnect (PR [#1055](https://github.com/piskvorky/smart_open/pull/1055), [@cosmoh8sgrass](https://github.com/cosmoh8sgrass))
- [local] Open file names with brackets on Windows and in file:// URIs (PR [#1051](https://github.com/piskvorky/smart_open/pull/1051), [@AdamT77](https://github.com/AdamT77))
- [local] Open relative file names that contain a colon (PR [#1047](https://github.com/piskvorky/smart_open/pull/1047), [@M-Colley](https://github.com/M-Colley))
- [webhdfs] Keep hashes in file names when converting URIs (PR [#1046](https://github.com/piskvorky/smart_open/pull/1046), [@M-Colley](https://github.com/M-Colley))
- [webhdfs] Do not upload the last part twice when closing fails (PR [#1040](https://github.com/piskvorky/smart_open/pull/1040), [@pacocartones](https://github.com/pacocartones))
- [webhdfs] Add a timeout transport parameter (PR [#1053](https://github.com/piskvorky/smart_open/pull/1053), [@namespaceMarcello](https://github.com/namespaceMarcello))
- [s3] Never complete a multipart upload after one of its requests failed (PR [#1059](https://github.com/piskvorky/smart_open/pull/1059), [@ddelange](https://github.com/ddelange))
- [webhdfs] Do not print an ignored AttributeError when opening for writing fails (PR [#1058](https://github.com/piskvorky/smart_open/pull/1058), [@ddelange](https://github.com/ddelange))
- [s3] Deprecate to_boto3() (PR [#1064](https://github.com/piskvorky/smart_open/pull/1064), [@ddelange](https://github.com/ddelange))
- Deprecate encoding, errors and newline in binary mode (PR [#1065](https://github.com/piskvorky/smart_open/pull/1065), [@ddelange](https://github.com/ddelange))
- Remove stream methods that repeat the io.BufferedIOBase defaults (PR [#1062](https://github.com/piskvorky/smart_open/pull/1062), [@ddelange](https://github.com/ddelange))
- Remove dead scripts, tests that never run and unused dev dependencies (PR [#1063](https://github.com/piskvorky/smart_open/pull/1063), [@ddelange](https://github.com/ddelange))

# 10.0.6, 2026-12-22

- [local] Honor buffering for uncompressed pathlib.Path files (PR [#1037](https://github.com/piskvorky/smart_open/pull/1037), [@kevincommits](https://github.com/kevincommits))

# 10.0.5, 2026-12-16

- Pin GitHub Actions to commit SHAs, and keep the release token away from the build (PR [#1032](https://github.com/piskvorky/smart_open/pull/1032), [@ddelange](https://github.com/ddelange))
- [bytebuffer] Copy the bytes once in read and peek (PR [#1036](https://github.com/piskvorky/smart_open/pull/1036), [@g4lb](https://github.com/g4lb))
- [hdfs] Keep question marks and hashes in file names when parsing URIs (PR [#1034](https://github.com/piskvorky/smart_open/pull/1034), [@pacocartones](https://github.com/pacocartones))
- [compression] Accept mixed-case explicit compression extensions (PR [#1035](https://github.com/piskvorky/smart_open/pull/1035), [@Arav-Bhandari](https://github.com/Arav-Bhandari))

# 10.0.4, 2026-12-10

- [http] Keep identity encoding under custom headers, and send it from webhdfs too (PR [#1030](https://github.com/piskvorky/smart_open/pull/1030), [@ddelange](https://github.com/ddelange))
- [webhdfs] Reject parent-directory traversal and reserved query parameters in URIs (PR [#1026](https://github.com/piskvorky/smart_open/pull/1026), [@amirulian](https://github.com/amirulian))
- [s3] Never complete a terminated multipart upload when the abort fails (PR [#1028](https://github.com/piskvorky/smart_open/pull/1028), [@AgustinRamiroDiaz](https://github.com/AgustinRamiroDiaz))

# 10.0.3, 2026-12-04

- [azure] Clamp seeks past the end of the blob to its size (PR [#1024](https://github.com/piskvorky/smart_open/pull/1024), [@kevincommits](https://github.com/kevincommits))
- [azure] Keep question marks in blob names when parsing URIs (PR [#1025](https://github.com/piskvorky/smart_open/pull/1025), [@kevincommits](https://github.com/kevincommits))

# 10.0.2, 2026-12-03

- Bump softprops/action-gh-release from 3.0.3 to 3.0.4 in the github-actions group (PR [#1021](https://github.com/piskvorky/smart_open/pull/1021), [@dependabot[bot]](https://github.com/apps/dependabot))
- [s3] Raise a clear ValueError for S3 URIs without a key (PR [#1022](https://github.com/piskvorky/smart_open/pull/1022), [@Aaroh-Mystogan](https://github.com/Aaroh-Mystogan))
- [azure] Clamp seeks before the start of the blob to position 0 (PR [#1023](https://github.com/piskvorky/smart_open/pull/1023), [@kevincommits](https://github.com/kevincommits))

# 10.0.1, 2026-11-27

- [ssh] Pin the host key accepted under StrictHostKeyChecking no or accept-new for the rest of the process (PR [#1015](https://github.com/piskvorky/smart_open/pull/1015), [@ddelange](https://github.com/ddelange))
- [ssh] Close the client when connecting fails, so a rejected host key leaves no socket and thread running (PR [#1016](https://github.com/piskvorky/smart_open/pull/1016), [@ddelange](https://github.com/ddelange))
- Close transports when compression or encoding setup fails (PR [#1018](https://github.com/piskvorky/smart_open/pull/1018), [@ddelange](https://github.com/ddelange))
- Pin Python 3.10 and all extras in update_helptext.py, so help.txt matches CI from any environment (PR [#1019](https://github.com/piskvorky/smart_open/pull/1019), [@ddelange](https://github.com/ddelange))

# 10.0.0, 2026-11-20

- [ssh] Reject unknown host keys by default and add a known_hosts transport param (PR [#1012](https://github.com/piskvorky/smart_open/pull/1012), [@kakkar87d](https://github.com/kakkar87d))
- [ssh] Always apply ~/.ssh/config, also when all connection args are passed (PR [#1013](https://github.com/piskvorky/smart_open/pull/1013), [@ddelange](https://github.com/ddelange))
- [ssh] Ignore the GSSAPI options in ~/.ssh/config (PR [#1014](https://github.com/piskvorky/smart_open/pull/1014), [@ddelange](https://github.com/ddelange))

# 9.0.6, 2026-11-19

- [bytebuffer] Speed up readline when the line is already in the buffer (PR [#1010](https://github.com/piskvorky/smart_open/pull/1010), [@g4lb](https://github.com/g4lb))
- [ssh] Only delegate GSSAPI credentials when ~/.ssh/config asks for it (PR [#1009](https://github.com/piskvorky/smart_open/pull/1009), [@kakkar87d](https://github.com/kakkar87d))
- [ssh] Skip the GSSAPI options in ~/.ssh/config on paramiko 5 (PR [#1011](https://github.com/piskvorky/smart_open/pull/1011), [@ddelange](https://github.com/ddelange))

# 9.0.5, 2026-11-18

- Fail CI for pull requests that target master (PR [#1006](https://github.com/piskvorky/smart_open/pull/1006), [@ddelange](https://github.com/ddelange))
- Only allow the next patch, minor, major or post release in release.sh (PR [#1007](https://github.com/piskvorky/smart_open/pull/1007), [@ddelange](https://github.com/ddelange))
- [ssh] Reject shell metacharacters in hostnames before the config lookup (PR [#1008](https://github.com/piskvorky/smart_open/pull/1008), [@kakkar87d](https://github.com/kakkar87d))

# 9.0.4, 2026-11-14

- Remove MIT License classifier from pyproject.toml (PR [#1003](https://github.com/piskvorky/smart_open/pull/1003), [@APN-Pucky](https://github.com/APN-Pucky))
- Fix README doctests for new commoncrawl robots.txt first line (PR [#1005](https://github.com/piskvorky/smart_open/pull/1005), [@ddelange](https://github.com/ddelange))

# 9.0.3, 2026-11-09

- Remove the locals() debug dumps that log credentials (PR [#997](https://github.com/piskvorky/smart_open/pull/997), [@kakkar87d](https://github.com/kakkar87d))
- [s3] Raise FileNotFoundError and PermissionError instead of OSError (PR [#1001](https://github.com/piskvorky/smart_open/pull/1001), [@ddelange](https://github.com/ddelange))
- Stop advertising x mode and name the S3 error on single part writes (PR [#1002](https://github.com/piskvorky/smart_open/pull/1002), [@ddelange](https://github.com/ddelange))

# 9.0.2, 2026-11-03

- Bump pypa/gh-action-pypi-publish from 1.14.2 to 1.14.3 in the github-actions group (PR [#994](https://github.com/piskvorky/smart_open/pull/994), [@dependabot[bot]](https://github.com/apps/dependabot))
- [azure] Fix read-all position after buffered reads (PR [#993](https://github.com/piskvorky/smart_open/pull/993), [@linjiaye929](https://github.com/linjiaye929))
- [s3] Stop writing URL credentials and default config to the caller's transport_params (PR [#995](https://github.com/piskvorky/smart_open/pull/995), [@kakkar87d](https://github.com/kakkar87d))
- [s3] Stop writing the default config to the caller's client_kwargs in iter_bucket (PR [#996](https://github.com/piskvorky/smart_open/pull/996), [@ddelange](https://github.com/ddelange))

# 9.0.1, 2026-10-29

- [http] Release responses when numeric header parsing fails (PR [#992](https://github.com/piskvorky/smart_open/pull/992), [@edsonsims](https://github.com/edsonsims))

# 9.0.0, 2026-10-28

- [ssh] Include credentials in cached SSH connection keys (PR [#982](https://github.com/piskvorky/smart_open/pull/982), [@kakkar87d](https://github.com/kakkar87d))
- [http] Close streamed responses when opening fails (PR [#984](https://github.com/piskvorky/smart_open/pull/984), [@JackyHsu-X](https://github.com/JackyHsu-X))
- [hdfs] Close and reap writers when flushing the pipe fails (PR [#985](https://github.com/piskvorky/smart_open/pull/985), [@chivector](https://github.com/chivector))
- [http] Reject ignored range requests when seeking (PR [#981](https://github.com/piskvorky/smart_open/pull/981), [@BSAIPF](https://github.com/BSAIPF))
- [s3, azure] Preserve multibyte line terminators across refills (PR [#983](https://github.com/piskvorky/smart_open/pull/983), [@mayankdhingra02](https://github.com/mayankdhingra02))
- [hdfs] Terminate the put command when a write context fails (PR [#986](https://github.com/piskvorky/smart_open/pull/986), [@ddelange](https://github.com/ddelange))
- [http] Validate partial responses and pin range requests to one version (PR [#987](https://github.com/piskvorky/smart_open/pull/987), [@ddelange](https://github.com/ddelange))
- [http] Request the remaining bytes when a server caps a range response (PR [#988](https://github.com/piskvorky/smart_open/pull/988), [@ddelange](https://github.com/ddelange))
- [http] Raise on reads after a failed range request instead of returning EOF (PR [#989](https://github.com/piskvorky/smart_open/pull/989), [@ddelange](https://github.com/ddelange))
- [s3] Count S3 multipart writer memoryview inputs in bytes (PR [#990](https://github.com/piskvorky/smart_open/pull/990), [@youdie006](https://github.com/youdie006))
- [http] Document v9.0.0 range request changes and keep identity encoding in the If-Match opt out (PR [#991](https://github.com/piskvorky/smart_open/pull/991), [@ddelange](https://github.com/ddelange))

# 8.0.4, 2026-10-17

- Use binary unit labels (GiB, MiB) in upload size logs (PR [#978](https://github.com/piskvorky/smart_open/pull/978), [@ddelange](https://github.com/ddelange))
- [ftp] Close FTP connections when connection or transfer setup fails (PR [#976](https://github.com/piskvorky/smart_open/pull/976), [@xiehuanyi](https://github.com/xiehuanyi))
- [ssh] Include the port in cached SSH connection keys (PR [#967](https://github.com/piskvorky/smart_open/pull/967), [@xiehuanyi](https://github.com/xiehuanyi))
- [ssh] Apply wildcard Host and Match stanzas from ~/.ssh/config (PR [#968](https://github.com/piskvorky/smart_open/pull/968), [@xiehuanyi](https://github.com/xiehuanyi))
- [s3,azure] Abort uploads when closing a compressed stream fails (PR [#969](https://github.com/piskvorky/smart_open/pull/969), [@zhechen-cs](https://github.com/zhechen-cs))
- [hdfs] Raise on failed hdfs dfs -cat/-put commands and reap reader processes on close (PR [#970](https://github.com/piskvorky/smart_open/pull/970), [@zhechen-cs](https://github.com/zhechen-cs))
- [http] Keep position and drop stale buffered data when a seek request fails (PR [#975](https://github.com/piskvorky/smart_open/pull/975), [@xiehuanyi](https://github.com/xiehuanyi))
- [webhdfs] Accept bytes-like inputs in writes (PR [#971](https://github.com/piskvorky/smart_open/pull/971), [@zhechen-cs](https://github.com/zhechen-cs))
- [webhdfs] Infer compression from the URI path and keep IPv6 hosts and encoded usernames intact (PR [#973](https://github.com/piskvorky/smart_open/pull/973), [@zhechen-cs](https://github.com/zhechen-cs))
- [local] Infer compression from uppercase file extensions (PR [#974](https://github.com/piskvorky/smart_open/pull/974), [@zhechen-cs](https://github.com/zhechen-cs))
- [local] Handle Windows drive letters in file:// URIs (PR [#977](https://github.com/piskvorky/smart_open/pull/977), [@zhechen-cs](https://github.com/zhechen-cs))
- [ftp] Raise upload failures reported by the server on close (PR [#972](https://github.com/piskvorky/smart_open/pull/972), [@zhechen-cs](https://github.com/zhechen-cs))
- [http] Raise from seek() when the server rejects a range request (PR [#980](https://github.com/piskvorky/smart_open/pull/980), [@ddelange](https://github.com/ddelange))

# 8.0.3, 2026-10-12

- Avoid consuming source data during zero-size buffer fills (PR [#958](https://github.com/piskvorky/smart_open/pull/958), [@xiehuanyi](https://github.com/xiehuanyi))
- Report HDFS output streams as writable to buffered writers (PR [#961](https://github.com/piskvorky/smart_open/pull/961), [@xiehuanyi](https://github.com/xiehuanyi))
- Speed up binary readline for http, webhdfs and hdfs, and support readline(size) on S3 and Azure (PR [#962](https://github.com/piskvorky/smart_open/pull/962), [@ddelange](https://github.com/ddelange))
- Raise ValueError like io.IOBase from every closed stream (PR [#963](https://github.com/piskvorky/smart_open/pull/963), [@ddelange](https://github.com/ddelange))
- Add Python 3.15 to CI and run linters on it (PR [#964](https://github.com/piskvorky/smart_open/pull/964), [@ddelange](https://github.com/ddelange))
- Close streamed HTTP responses when closing or seeking (PR [#966](https://github.com/piskvorky/smart_open/pull/966), [@zhechen-cs](https://github.com/zhechen-cs))
- Count Azure writer memoryview inputs in bytes (PR [#965](https://github.com/piskvorky/smart_open/pull/965), [@zhechen-cs](https://github.com/zhechen-cs))

# 8.0.2, 2026-09-29

- Fix update_changelog.py triggering lint (PR [#953](https://github.com/piskvorky/smart_open/pull/953), [@ddelange](https://github.com/ddelange))
- Bump the github-actions group with 3 updates (PR [#954](https://github.com/piskvorky/smart_open/pull/954), [@dependabot[bot]](https://github.com/apps/dependabot))
- Bump softprops/action-gh-release from 3.0.2 to 3.0.3 in the github-actions group (PR [#955](https://github.com/piskvorky/smart_open/pull/955), [@dependabot[bot]](https://github.com/apps/dependabot))
- Build the open() and parse_uri() docstrings without redirecting sys.stdout (PR [#956](https://github.com/piskvorky/smart_open/pull/956), [@losha-ant](https://github.com/losha-ant))

# 8.0.1, 2026-07-15

- Document missing major versions (v2, v4, v7) in MIGRATING (PR [#949](https://github.com/piskvorky/smart_open/pull/949), [@ddelange](https://github.com/ddelange))
- Bump the github-actions group with 3 updates (PR [#950](https://github.com/piskvorky/smart_open/pull/950), [@dependabot[bot]](https://github.com/apps/dependabot))
- Fix compression_kwargs docstring (PR [#951](https://github.com/piskvorky/smart_open/pull/951), [@ddelange](https://github.com/ddelange))
- Surface transport external dependencies in help.txt (PR [#952](https://github.com/piskvorky/smart_open/pull/952), [@ddelange](https://github.com/ddelange))

# 8.0.0, 2026-06-27

See [the migration docs](MIGRATING_FROM_OLDER_VERSIONS.md) for details on breaking changes.

- Remove deprecated top-level smart_open() function (PR [#928](https://github.com/piskvorky/smart_open/pull/928), [@ddelange](https://github.com/ddelange))
- Remove deprecated concurrency.create_pool and ConcurrentFuturesPool (PR [#931](https://github.com/piskvorky/smart_open/pull/931), [@ddelange](https://github.com/ddelange))
- [hdfs] Support host and port in HDFS URIs (PR [#168](https://github.com/piskvorky/smart_open/pull/168), [@vvaten](https://github.com/vvaten))
- Remove stale Python 2.7 references in comments and docstrings (PR [#932](https://github.com/piskvorky/smart_open/pull/932), [@ddelange](https://github.com/ddelange))
- Remove deprecated compression.tweak_close() (PR [#933](https://github.com/piskvorky/smart_open/pull/933), [@ddelange](https://github.com/ddelange))
- Simplify inspect_kwargs() by dropping getargspec fallback (PR [#934](https://github.com/piskvorky/smart_open/pull/934), [@ddelange](https://github.com/ddelange))
- [s3] Pass session_kwargs as a dict to s3.iter_bucket (PR [#930](https://github.com/piskvorky/smart_open/pull/930), [@ddelange](https://github.com/ddelange))
- [gcs] Remove deprecated buffer_size/line_terminator params (PR [#935](https://github.com/piskvorky/smart_open/pull/935), [@ddelange](https://github.com/ddelange))
- [gcs] Remove no-op _blob.terminate shim in Writer (PR [#936](https://github.com/piskvorky/smart_open/pull/936), [@ddelange](https://github.com/ddelange))
- [s3] Remove deprecated transport params from open_uri (PR [#937](https://github.com/piskvorky/smart_open/pull/937), [@ddelange](https://github.com/ddelange))
- Remove smart_open_lib backwards-compat re-exports (PR [#929](https://github.com/piskvorky/smart_open/pull/929), [@ddelange](https://github.com/ddelange))
- [s3] Remove deprecated smart_open.s3_iter_bucket shim (PR [#927](https://github.com/piskvorky/smart_open/pull/927), [@ddelange](https://github.com/ddelange))
- Refresh stale RaRe-Technologies URLs and boto wording (PR [#938](https://github.com/piskvorky/smart_open/pull/938), [@ddelange](https://github.com/ddelange))
- Document #926 breaking changes in MIGRATING (PR [#939](https://github.com/piskvorky/smart_open/pull/939), [@ddelange](https://github.com/ddelange))
- Add compression_kwargs parameter to smart_open.open() (PR [#940](https://github.com/piskvorky/smart_open/pull/940), [@ddelange](https://github.com/ddelange))
- [s3] Drop host/port from S3 URIs, drop s3u scheme (PR [#943](https://github.com/piskvorky/smart_open/pull/943), [@ddelange](https://github.com/ddelange))
- [gcs] Use gcs:// as canonical GCS scheme, keep gs:// as alias (PR [#944](https://github.com/piskvorky/smart_open/pull/944), [@ddelange](https://github.com/ddelange))
- Parse versionId from s3:// URIs into version_id (PR [#945](https://github.com/piskvorky/smart_open/pull/945), [@ddelange](https://github.com/ddelange))
- Add pre-commit and migrate from flake8 to ruff (PR [#946](https://github.com/piskvorky/smart_open/pull/946), [@ddelange](https://github.com/ddelange))
- Migrate RST docs to Markdown (PR [#947](https://github.com/piskvorky/smart_open/pull/947), [@ddelange](https://github.com/ddelange))
- Add type annotations and ty type checker (PR [#948](https://github.com/piskvorky/smart_open/pull/948), [@ddelange](https://github.com/ddelange))

# 7.7.1, 2026-06-26

- [http,azure] Optimize forward seeks within buffered data to avoid redundant requests (PR [#923](https://github.com/piskvorky/smart_open/pull/923), [@ddelange](https://github.com/ddelange))
- [azure] Mark Writer/AppendWriter closed even when close() raises (PR [#924](https://github.com/piskvorky/smart_open/pull/924), [@ddelange](https://github.com/ddelange))

# 7.7.0, 2026-06-26

- Add support for lz4 compression (PR [#921](https://github.com/piskvorky/smart_open/pull/921), [@muxiaofan](https://github.com/muxiaofan))

# 7.6.1, 2026-05-09

- Bump the github-actions group with 2 updates (PR [#919](https://github.com/piskvorky/smart_open/pull/919), [@dependabot[bot]](https://github.com/apps/dependabot))
- [hdfs] Make CliRawOutputBase.write return number of bytes written (PR [#920](https://github.com/piskvorky/smart_open/pull/920), [@LiuGuH](https://github.com/LiuGuH))

# 7.6.0, 2026-04-13

- Bump softprops/action-gh-release from 2.5.0 to 2.6.1 in the github-actions group (PR [#918](https://github.com/piskvorky/smart_open/pull/918), [@dependabot[bot]](https://github.com/apps/dependabot))
- Add support for `append` mode for Azure Blob Storage (PR [#865](https://github.com/piskvorky/smart_open/pull/865), [@geovalexis](https://github.com/geovalexis))

# 7.5.1, 2026-02-23

- Bump the github-actions group with 2 updates (PR [#910](https://github.com/piskvorky/smart_open/pull/910), [@dependabot[bot]](https://github.com/apps/dependabot))
- Bump minimum supported version to Python 3.10 (PR [#911](https://github.com/piskvorky/smart_open/pull/911), [@DeflateAwning](https://github.com/DeflateAwning))
- Bump softprops/action-gh-release from 2.4.2 to 2.5.0 in the github-actions group (PR [#912](https://github.com/piskvorky/smart_open/pull/912), [@dependabot[bot]](https://github.com/apps/dependabot))
- Fix doctest (PR [#913](https://github.com/piskvorky/smart_open/pull/913), [@ddelange](https://github.com/ddelange))
- Pin github-release-commenter (PR [#914](https://github.com/piskvorky/smart_open/pull/914), [@ddelange](https://github.com/ddelange))
- Add more references to README.rst (PR [#915](https://github.com/piskvorky/smart_open/pull/915), [@ddelange](https://github.com/ddelange))
- Fix pylance complaint (PR [#917](https://github.com/piskvorky/smart_open/pull/917), [@ddelange](https://github.com/ddelange))

# 7.5.0, 2025-11-08

- [s3] Support very large buckets in iter_bucket, add client_kwars (PR [#908](https://github.com/piskvorky/smart_open/pull/908), [@ddelange](https://github.com/ddelange))

# 7.4.4, 2025-11-04

- [http] Eliminate _read_iter and simplify read (PR [#906](https://github.com/piskvorky/smart_open/pull/906), [@ddelange](https://github.com/ddelange))
- [http] Re-introduce read optimization when buffer is empty (PR [#907](https://github.com/piskvorky/smart_open/pull/907), [@ddelange](https://github.com/ddelange))

# 7.4.3, 2025-11-03

- Simplify WHENCE_END logic (PR [#902](https://github.com/piskvorky/smart_open/pull/902), [@ddelange](https://github.com/ddelange))
- Bump the github-actions group with 2 updates (PR [#903](https://github.com/piskvorky/smart_open/pull/903), [@dependabot[bot]](https://github.com/apps/dependabot))
- [docs] Readability fixes in release instructions (PR [#904](https://github.com/piskvorky/smart_open/pull/904), [@ddelange](https://github.com/ddelange))
- [http] Avoid using response.iter_content (PR [#905](https://github.com/piskvorky/smart_open/pull/905), [@ddelange](https://github.com/ddelange))

# 7.4.2, 2025-10-30

- Add test for seek to end + defer_seek (PR [#901](https://github.com/piskvorky/smart_open/pull/901), [@ddelange](https://github.com/ddelange))

# 7.4.1, 2025-10-21

- Prefill target branch and new tag on the new GitHub release page (PR [#897](https://github.com/piskvorky/smart_open/pull/897), [@ddelange](https://github.com/ddelange))
- [s3] Add lower version to boto3 requirement for tcp_keepalive (PR [#899](https://github.com/piskvorky/smart_open/pull/899), [@ddelange](https://github.com/ddelange))

# 7.4.0, 2025-10-20

- Disambiguate URI examples in README.rst (PR [#879](https://github.com/piskvorky/smart_open/pull/879), [@ddelange](https://github.com/ddelange))
- Remove travis leftover (PR [#881](https://github.com/piskvorky/smart_open/pull/881), [@ddelange](https://github.com/ddelange))
- build: fix invalid `fallback_version` when builing with `uv` (PR [#884](https://github.com/piskvorky/smart_open/pull/884), [@DeflateAwning](https://github.com/DeflateAwning))
- Bump the github-actions group with 2 updates (PR [#886](https://github.com/piskvorky/smart_open/pull/886), [@dependabot[bot]](https://github.com/apps/dependabot))
- Protect against hanging tests (PR [#888](https://github.com/piskvorky/smart_open/pull/888), [@ddelange](https://github.com/ddelange))
- [s3] Improve handling of InvalidRange and seek on empty file (PR [#889](https://github.com/piskvorky/smart_open/pull/889), [@ddelange](https://github.com/ddelange))
- Simplify CI, use uv (PR [#890](https://github.com/piskvorky/smart_open/pull/890), [@ddelange](https://github.com/ddelange))
- Add macos to CI (PR [#891](https://github.com/piskvorky/smart_open/pull/891), [@ddelange](https://github.com/ddelange))
- [s3] Optimize forward seeks within buffered data to avoid redundant GET (PR [#892](https://github.com/piskvorky/smart_open/pull/892), [@ddelange](https://github.com/ddelange))
- Run tests in parallel (PR [#893](https://github.com/piskvorky/smart_open/pull/893), [@ddelange](https://github.com/ddelange))
- [s3] Add range_chunk_size param to read using multiple GET requests (PR [#887](https://github.com/piskvorky/smart_open/pull/887), [@ddelange](https://github.com/ddelange))
- Drop python 3.8, add python 3.14 (PR [#896](https://github.com/piskvorky/smart_open/pull/896), [@ddelange](https://github.com/ddelange))
- Use compression.zstd (PEP-784) (PR [#895](https://github.com/piskvorky/smart_open/pull/895), [@Rogdham](https://github.com/Rogdham))

# 7.3.1, 2025-09-08

- Fix release.sh for the final merge back into develop (PR [#872](https://github.com/piskvorky/smart_open/pull/872), [@ddelange](https://github.com/ddelange))
- Bump actions/checkout from 4 to 5 in the github-actions group (PR [#877](https://github.com/piskvorky/smart_open/pull/877), [@dependabot[bot]](https://github.com/apps/dependabot))
- Bump pypa/gh-action-pypi-publish from 1.12.4 to 1.13.0 in /.github/workflows (PR [#878](https://github.com/piskvorky/smart_open/pull/878), [@dependabot[bot]](https://github.com/apps/dependabot))
- Add .xz and increase performance of compression module (PR [#875](https://github.com/piskvorky/smart_open/pull/875), [@ddelange](https://github.com/ddelange))

# 7.3.0.post1, 2025-07-03

- Fix release.sh merge message and final merge (PR [#868](https://github.com/piskvorky/smart_open/pull/868), [@ddelange](https://github.com/ddelange))
- Bump softprops/action-gh-release from 2.2.1 to 2.3.2 in the github-actions group (PR [#867](https://github.com/piskvorky/smart_open/pull/867), [@dependabot[bot]](https://github.com/apps/dependabot))
- Fix CI badge (PR [#869](https://github.com/piskvorky/smart_open/pull/869), [@ddelange](https://github.com/ddelange))
- Drop 3.7 support in pyproject.toml (PR [#871](https://github.com/piskvorky/smart_open/pull/871), [@ddelange](https://github.com/ddelange))

# 7.3.0, 2025-07-01

- Remove head_bucket call from s3.SinglepartWriter (PR [#857](https://github.com/piskvorky/smart_open/pull/857), [@ddelange](https://github.com/ddelange))
- Add help.txt linting step (PR [#853](https://github.com/piskvorky/smart_open/pull/853), [@ddelange](https://github.com/ddelange))
- Add buffer_size transport param to ssh.py (PR [#861](https://github.com/piskvorky/smart_open/pull/861), [@ddelange](https://github.com/ddelange))
- Fix integration test CI rot (PR [#864](https://github.com/piskvorky/smart_open/pull/864), [@ddelange](https://github.com/ddelange))
- Fix try-except in ssh.py for missing port in ssh config (PR [#863](https://github.com/piskvorky/smart_open/pull/863), [@ddelange](https://github.com/ddelange))
- Make s3.SinglepartWriter seekable (PR [#854](https://github.com/piskvorky/smart_open/pull/854), [@ddelange](https://github.com/ddelange))
- Modernize python packaging (PR [#851](https://github.com/piskvorky/smart_open/pull/851), [@ddelange](https://github.com/ddelange))

# 7.2.0, 2025-03-06

- Add support for prefetching to sftp transport (PR [#849](https://github.com/piskvorky/smart_open/pull/849), [@davidszotten](https://github.com/davidszotten))

# 7.1.0, 2024-12-17

- Add support for python 3.13 (PR [#847](https://github.com/piskvorky/smart_open/pull/847), [@ddelange](https://github.com/ddelange))
- Propagate uri to compression_wrapper (PR [#842](https://github.com/piskvorky/smart_open/pull/842), [@ddelange](https://github.com/ddelange))

# 7.0.5, 2024-10-04

- Fix zstd compression in ab mode (PR [#833](https://github.com/piskvorky/smart_open/pull/833), [@ddelange](https://github.com/ddelange))
- Fix close function not neing able to upload a compressed S3 (PR [#838](https://github.com/piskvorky/smart_open/pull/838), [@jbarragan-bridge](https://github.com/jbarragan-bridge))
- Fix test_http.request_callback (PR [#828](https://github.com/piskvorky/smart_open/pull/828), [@ddelange](https://github.com/ddelange))
- Update readline logic for azure to match s3 (PR [#826](https://github.com/piskvorky/smart_open/pull/826), [@quantumfusion](https://github.com/quantumfusion))
- Make http handler take an optional requests.Session (PR [#825](https://github.com/piskvorky/smart_open/pull/825), [@arondaniel](https://github.com/arondaniel))
- Ensure no side effects on SinglepartWriter exception (PR [#820](https://github.com/piskvorky/smart_open/pull/820), [@donsokolone](https://github.com/donsokolone))
- Add support for `get_blob_kwargs` to GCS blob read operations (PR [#817](https://github.com/piskvorky/smart_open/pull/817), [@thejcannon](https://github.com/thejcannon))

# 7.0.4, 2024-03-26

* Fix wb mode with zstd compression (PR [#815](https://github.com/piskvorky/smart_open/pull/815), [@djudd](https://github.com/djudd))
* Remove GCS bucket.exists call to avoid storage.buckets.get permission (PR [#813](https://github.com/piskvorky/smart_open/pull/813), [@ddelange](https://github.com/ddelange))

# 7.0.3, 2024-03-21

* add support for zst writing (PR [#812](https://github.com/piskvorky/smart_open/pull/812), [@mpenkov](https://github.com/mpenkov))
* roll back PR [#812](https://github.com/piskvorky/smart_open/pull/788), restore compatibility with built-in open function ([@mpenkov](https://github.com/mpenkov))

# 7.0.2, 2024-03-21

* Add `__next__` method to FileLikeProxy (PR [#811](https://github.com/piskvorky/smart_open/pull/811), [@ddelange](https://github.com/ddelange))
* Fix python_requires minimum python version in setup.py (PR [#807](https://github.com/piskvorky/smart_open/pull/807), [@pressler-vsc](https://github.com/pressler-vsc))
* Add activity check to cached sftp connections (PR [#808](https://github.com/piskvorky/smart_open/pull/808), [@greg-offerfit](https://github.com/greg-offerfit))

# 7.0.1, 2024-02-26

* Do not touch botocore unless it is installed (PR [#803](https://github.com/piskvorky/smart_open/pull/803), [@ddelange](https://github.com/ddelange))

# 7.0.0, 2024-02-26

* Upgrade dev status classifier to stable (PR [#798](https://github.com/piskvorky/smart_open/pull/798), [@seebi](https://github.com/seebi))
* Add zstandard compression support (PR [#801](https://github.com/piskvorky/smart_open/pull/801), [@rlrs](https://github.com/rlrs))
* Support moto 4 & 5 (PR [#802](https://github.com/piskvorky/smart_open/pull/802), [@jayvdb](https://github.com/jayvdb))
* Add logic for handling large files in MultipartWriter uploads to S3 (PR [#796](https://github.com/piskvorky/smart_open/pull/796), [@jakkdl](https://github.com/jakkdl))
* Add support for SSH connection via aliases from `~/.ssh/config` (PR [#790](https://github.com/piskvorky/smart_open/pull/790), [@wbeardall](https://github.com/wbeardall))
* Secure the connection using SSL when connecting to the FTPS server (PR [#793](https://github.com/piskvorky/smart_open/pull/793), [@wammaster](https://github.com/wammaster))
* Make GCS I/O 1000x faster by avoiding unnecessary API call (PR [#788](https://github.com/piskvorky/smart_open/pull/788), [@JohnHBrock](https://github.com/JohnHBrock))
* Retry finalizing multipart S3 upload (PR [#785](https://github.com/piskvorky/smart_open/pull/785), [@ddelange](https://github.com/ddelange))
* Handle exceptions during writes to Azure (PR [#783](https://github.com/piskvorky/smart_open/pull/783), [@ddelange](https://github.com/ddelange))
* Fix formatting of python code in MIGRATING_FROM_OLDER_VERSIONS.rst (PR [#795](https://github.com/piskvorky/smart_open/pull/795), [@kenahoo](https://github.com/kenahoo))
* Fix __str__ method in SinglepartWriter (PR [#791](https://github.com/piskvorky/smart_open/pull/791), [@ThosRTanner](https://github.com/ThosRTanner))
* Fix `KeyError: 'ContentRange'` when received full content from S3 (PR [#789](https://github.com/piskvorky/smart_open/pull/789), [@messense](https://github.com/messense))
* Propagate __exit__ call to the underlying filestream (PR [#786](https://github.com/piskvorky/smart_open/pull/786), [@ddelange](https://github.com/ddelange))

## 6.4.0, 2023-09-07

* Ignore S3 seeks to the current position (PR [#782](https://github.com/RaRe-Technologies/smart_open/pull/782), [@beck3905](https://github.com/beck3905))
* Set binary mode prior to FTP write (PR [#781](https://github.com/RaRe-Technologies/smart_open/pull/781), [@beck3905](https://github.com/beck3905))
* Improve S3 URI Parsing for URIs with "@", "/", and ":" (PR [#776](https://github.com/RaRe-Technologies/smart_open/pull/776), [@rileypeterson](https://github.com/rileypeterson))
* Add python 3.11 to setup.py (PR [#775](https://github.com/RaRe-Technologies/smart_open/pull/775), [@tooptoop4](https://github.com/tooptoop4))
* Fix retrieving empty but existing object from S3 (PR [#771](https://github.com/RaRe-Technologies/smart_open/pull/771), [@Darkheir](https://github.com/Darkheir))
* Avoid overfilling buffer when reading from Azure (PR [#767](https://github.com/RaRe-Technologies/smart_open/pull/767), [@ronreiter](https://github.com/ronreiter))
* Add required import for example to work (PR [#756](https://github.com/RaRe-Technologies/smart_open/pull/756), [@jensenbox](https://github.com/jensenbox))

## 6.3.0, 2022-12-12

* Refactor Google Cloud Storage to use blob.open (__[ddelange](https://github.com/ddelange)__, [#744](https://github.com/RaRe-Technologies/smart_open/pull/744))
* Add FTP/FTPS support (#33) (__[RachitSharma2001](https://github.com/RachitSharma2001)__, [#739](https://github.com/RaRe-Technologies/smart_open/pull/739))
* Bring back compression_wrapper(filename) + use case-insensitive extension matching (__[piskvorky](https://github.com/piskvorky)__, [#737](https://github.com/RaRe-Technologies/smart_open/pull/737))
* Fix avoidable S3 race condition (#693) (__[RachitSharma2001](https://github.com/RachitSharma2001)__, [#735](https://github.com/RaRe-Technologies/smart_open/pull/735))
* setup.py: Remove pathlib2 (__[jayvdb](https://github.com/jayvdb)__, [#733](https://github.com/RaRe-Technologies/smart_open/pull/733))
* Add flake8 config globally (__[cadnce](https://github.com/cadnce)__, [#732](https://github.com/RaRe-Technologies/smart_open/pull/732))
* Added buffer_size parameter to http module (__[mullenkamp](https://github.com/mullenkamp)__, [#730](https://github.com/RaRe-Technologies/smart_open/pull/730))
* Added documentation to support GCS anonymously (__[cadnce](https://github.com/cadnce)__, [#728](https://github.com/RaRe-Technologies/smart_open/pull/728))
* Reconnect inactive sftp clients automatically (__[Kache](https://github.com/Kache)__, [#719](https://github.com/RaRe-Technologies/smart_open/pull/719))

# 6.2.0, 14 September 2022

- Fix quadratic time ByteBuffer operations (PR [#711](https://github.com/RaRe-Technologies/smart_open/pull/711), [@Joshua-Landau-Anthropic](https://github.com/Joshua-Landau-Anthropic))

# 6.1.0, 21 August 2022

- Add cert parameter to http transport params (PR [#703](https://github.com/RaRe-Technologies/smart_open/pull/703), [@stev-0](https://github.com/stev-0))
- Allow passing additional kwargs for Azure writes (PR [#702](https://github.com/RaRe-Technologies/smart_open/pull/702), [@ddelange](https://github.com/ddelange))

# 6.0.0, 24 April 2022

This release deprecates the old `ignore_ext` parameter.
Use the `compression` parameter instead.

```python
fin = smart_open.open("/path/file.gz", ignore_ext=True)  # No
fin = smart_open.open("/path/file.gz", compression="disable")  # Yes

fin = smart_open.open("/path/file.gz", ignore_ext=False)  # No
fin = smart_open.open("/path/file.gz")  # Yes
fin = smart_open.open("/path/file.gz", compression="infer_from_extension")  # Yes, if you want to be explicit

fin = smart_open.open("/path/file", compression=".gz")  # Yes
```

- Make Python 3.7 the required minimum (PR [#688](https://github.com/RaRe-Technologies/smart_open/pull/688), [@mpenkov](https://github.com/mpenkov))
- Drop deprecated ignore_ext parameter (PR [#661](https://github.com/RaRe-Technologies/smart_open/pull/661), [@mpenkov](https://github.com/mpenkov))
- Drop support for passing buffers to smart_open.open (PR [#660](https://github.com/RaRe-Technologies/smart_open/pull/660), [@mpenkov](https://github.com/mpenkov))
- Support working directly with file descriptors (PR [#659](https://github.com/RaRe-Technologies/smart_open/pull/659), [@mpenkov](https://github.com/mpenkov))
- Added support for viewfs:// URLs (PR [#665](https://github.com/RaRe-Technologies/smart_open/pull/665), [@ChandanChainani](https://github.com/ChandanChainani))
- Fix AttributeError when reading passthrough zstandard (PR [#658](https://github.com/RaRe-Technologies/smart_open/pull/658), [@mpenkov](https://github.com/mpenkov))
- Make UploadFailedError picklable (PR [#689](https://github.com/RaRe-Technologies/smart_open/pull/689), [@birgerbr](https://github.com/birgerbr))
- Support container client and blob client for azure blob storage (PR [#652](https://github.com/RaRe-Technologies/smart_open/pull/652), [@cbare](https://github.com/cbare))
- Pin google-cloud-storage to >=1.31.1 in extras (PR [#687](https://github.com/RaRe-Technologies/smart_open/pull/687), [@PLPeeters](https://github.com/PLPeeters))
- Expose certain transport-specific methods e.g. to_boto3 in top layer (PR [#664](https://github.com/RaRe-Technologies/smart_open/pull/664), [@mpenkov](https://github.com/mpenkov))
- Use pytest instead of parameterizedtestcase (PR [#657](https://github.com/RaRe-Technologies/smart_open/pull/657), [@mpenkov](https://github.com/mpenkov))

# 5.2.1, 28 August 2021

- make HTTP/S seeking less strict (PR [#646](https://github.com/RaRe-Technologies/smart_open/pull/646), [@mpenkov](https://github.com/mpenkov))

# 5.2.0, 18 August 2021

- Work around changes to `urllib.parse.urlsplit` (PR [#633](https://github.com/RaRe-Technologies/smart_open/pull/633), [@judahrand](https://github.com/judahrand))
- New blob_properties transport parameter for GCS (PR [#632](https://github.com/RaRe-Technologies/smart_open/pull/632), [@FHTheron](https://github.com/FHTheron))
- Don't leak compressed stream (PR [#636](https://github.com/RaRe-Technologies/smart_open/pull/636), [@ampanasiuk](https://github.com/ampanasiuk))
- Change python_requires version to fix PEP 440 issue (PR [#639](https://github.com/RaRe-Technologies/smart_open/pull/639), [@lucasvieirasilva](https://github.com/lucasvieirasilva))
- New max_concurrency transport parameter for azure (PR [#642](https://github.com/RaRe-Technologies/smart_open/pull/642), [@omBratteng](https://github.com/omBratteng))

# 5.1.0, 25 May 2021

This release introduces a new top-level parameter: `compression`.
It controls compression behavior and partially overlaps with the old `ignore_ext` parameter.
For details, see the README.rst file.
You may continue to use `ignore_ext` parameter for now, but it will be deprecated in the next major release.

- Add warning for recently deprecated s3 parameters (PR [#618](https://github.com/RaRe-Technologies/smart_open/pull/618), [@mpenkov](https://github.com/mpenkov))
- Add new top-level compression parameter (PR [#609](https://github.com/RaRe-Technologies/smart_open/pull/609), [@dmcguire81](https://github.com/dmcguire81))
- Drop mock dependency; standardize on unittest.mock (PR [#621](https://github.com/RaRe-Technologies/smart_open/pull/621), [@musicinmybrain](https://github.com/musicinmybrain))
- Fix to_boto3 method (PR [#619](https://github.com/RaRe-Technologies/smart_open/pull/619), [@mpenkov](https://github.com/mpenkov))

# 5.0.0, 30 Mar 2021

This release modifies the handling of transport parameters for the S3 back-end in a backwards-incompatible way.
See [the migration docs](MIGRATING_FROM_OLDER_VERSIONS.md) for details.

- Refactor S3, replace high-level resource/session API with low-level client API (PR [#583](https://github.com/RaRe-Technologies/smart_open/pull/583), [@mpenkov](https://github.com/mpenkov))
- Fix potential infinite loop when reading from webhdfs (PR [#597](https://github.com/RaRe-Technologies/smart_open/pull/597), [@traboukos](https://github.com/traboukos))
- Add timeout parameter for http/https (PR [#594](https://github.com/RaRe-Technologies/smart_open/pull/594), [@dustymugs](https://github.com/dustymugs))
- Remove `tests` directory from package (PR [#589](https://github.com/RaRe-Technologies/smart_open/pull/589), [@e-nalepa](https://github.com/e-nalepa))

# 4.2.0, 15 Feb 2021

- Support tell() for text mode write on s3/gcs/azure (PR [#582](https://github.com/RaRe-Technologies/smart_open/pull/582), [@markopy](https://github.com/markopy))
- Implement option to use a custom buffer during S3 writes (PR [#547](https://github.com/RaRe-Technologies/smart_open/pull/547), [@mpenkov](https://github.com/mpenkov))

# 4.1.2, 18 Jan 2021

- Correctly pass boto3 resource to writers (PR [#576](https://github.com/RaRe-Technologies/smart_open/pull/576), [@jackluo923](https://github.com/jackluo923))
- Improve robustness of S3 reading (PR [#552](https://github.com/RaRe-Technologies/smart_open/pull/552), [@mpenkov](https://github.com/mpenkov))
- Replace codecs with TextIOWrapper to fix newline issues when reading text files (PR [#578](https://github.com/RaRe-Technologies/smart_open/pull/578), [@markopy](https://github.com/markopy))

# 4.1.0, 30 Dec 2020

- Refactor `s3` submodule to minimize resource usage (PR [#569](https://github.com/RaRe-Technologies/smart_open/pull/569), [@mpenkov](https://github.com/mpenkov))
- Change `download_as_string` to `download_as_bytes` in `gcs` submodule (PR [#571](https://github.com/RaRe-Technologies/smart_open/pull/571), [@alexandreyc](https://github.com/alexandreyc))

# 4.0.1, 27 Nov 2020

- Exclude `requests` from `install_requires` dependency list.
  If you need it, use `pip install smart_open[http]` or `pip install smart_open[webhdfs]`.

# 4.0.0, 24 Nov 2020

- Fix reading empty file or seeking past end of file for s3 backend (PR [#549](https://github.com/RaRe-Technologies/smart_open/pull/549), [@jcushman](https://github.com/jcushman))
- Fix handling of rt/wt mode when working with gzip compression (PR [#559](https://github.com/RaRe-Technologies/smart_open/pull/559), [@mpenkov](https://github.com/mpenkov))
- Bump minimum Python version to 3.6 (PR [#562](https://github.com/RaRe-Technologies/smart_open/pull/562), [@mpenkov](https://github.com/mpenkov))

# 3.0.0, 8 Oct 2020

This release modifies the behavior of setup.py with respect to dependencies.
Previously, `boto3` and other AWS-related packages were installed by default.
Now, in order to install them, you need to run either:

    pip install smart_open[s3]

to install the AWS dependencies only, or

    pip install smart_open[all]

to install all dependencies, including AWS, GCS, etc.

# 2.2.1, 1 Oct 2020

- Include S3 dependencies by default, because removing them in the 2.2.0 minor release was a mistake.

# 2.2.0, 25 Sep 2020

This release modifies the behavior of setup.py with respect to dependencies.
Previously, `boto3` and other AWS-related packages were installed by default.
Now, in order to install them, you need to run either:

    pip install smart_open[s3]

to install the AWS dependencies only, or

    pip install smart_open[all]

to install all dependencies, including AWS, GCS, etc.

Summary of changes:

- Correctly pass `newline` parameter to built-in `open` function (PR [#478](https://github.com/RaRe-Technologies/smart_open/pull/478), [@burkovae](https://github.com/burkovae))
- Remove boto as a dependency (PR [#523](https://github.com/RaRe-Technologies/smart_open/pull/523), [@isobit](https://github.com/isobit))
- Performance improvement: avoid redundant GetObject API queries in s3.Reader (PR [#495](https://github.com/RaRe-Technologies/smart_open/pull/495), [@jcushman](https://github.com/jcushman))
- Support installing smart_open without AWS dependencies (PR [#534](https://github.com/RaRe-Technologies/smart_open/pull/534), [@justindujardin](https://github.com/justindujardin))
- Take object version into account in `to_boto3` method (PR [#539](https://github.com/RaRe-Technologies/smart_open/pull/539), [@interpolatio](https://github.com/interpolatio))

## Deprecations

Functionality on the left hand side will be removed in future releases.
Use the functions on the right hand side instead.

- `smart_open.s3_iter_bucket` → `smart_open.s3.iter_bucket`

# 2.1.1, 27 Aug 2020

  - Bypass unnecessary GCS storage.buckets.get permission (PR [#516](https://github.com/RaRe-Technologies/smart_open/pull/516), [@gelioz](https://github.com/gelioz))
  - Allow SFTP connection with SSH key (PR [#522](https://github.com/RaRe-Technologies/smart_open/pull/522), [@rostskadat](https://github.com/rostskadat))

# 2.1.0, 1 July 2020

  - Azure storage blob support ([@nclsmitchell](https://github.com/nclsmitchell) and [@petedannemann](https://github.com/petedannemann))
  - Correctly pass `newline` parameter to built-in `open` function (PR [#478](https://github.com/RaRe-Technologies/smart_open/pull/478), [@burkovae](https://github.com/burkovae))
  - Ensure GCS objects always have a .name attribute (PR [#506](https://github.com/RaRe-Technologies/smart_open/pull/506), [@todor-markov](https://github.com/todor-markov))
  - Use exception chaining to convey the original cause of the exception (PR [#508](https://github.com/RaRe-Technologies/smart_open/pull/508), [@cool-RR](https://github.com/cool-RR))

# 2.0.0, 27 April 2020, "Python 3"

  - **This version supports Python 3 only** (3.5+).
    - If you still need Python 2, install the smart_open==1.10.1 legacy release instead.
  - Prevent smart_open from writing to logs on import (PR [#476](https://github.com/RaRe-Technologies/smart_open/pull/476), [@mpenkov](https://github.com/mpenkov))
  - Modify setup.py to explicitly support only Py3.5 and above (PR [#471](https://github.com/RaRe-Technologies/smart_open/pull/471), [@Amertz08](https://github.com/Amertz08))
  - Include all the test_data in setup.py (PR [#473](https://github.com/RaRe-Technologies/smart_open/pull/473), [@sikuan](https://github.com/sikuan))

# 1.10.1, 26 April 2020

  - This is the last version to support Python 2.7. Versions 1.11 and above will support Python 3 only.
  - Use only if you need Python 2.

# 1.11.1, 8 Apr 2020

  - Add missing boto dependency (Issue [#468](https://github.com/RaRe-Technologies/smart_open/issues/468))

# 1.11.0, 8 Apr 2020

  - Fix GCS multiple writes (PR [#421](https://github.com/RaRe-Technologies/smart_open/pull/421), [@petedannemann](https://github.com/petedannemann))
  - Implemented efficient readline for ByteBuffer (PR [#426](https://github.com/RaRe-Technologies/smart_open/pull/426), [@mpenkov](https://github.com/mpenkov))
  - Fix WebHDFS read method (PR [#433](https://github.com/RaRe-Technologies/smart_open/pull/433), [@mpenkov](https://github.com/mpenkov))
  - Make S3 uploads more robust (PR [#434](https://github.com/RaRe-Technologies/smart_open/pull/434), [@mpenkov](https://github.com/mpenkov))
  - Add pathlib monkeypatch with replacement of `pathlib.Path.open` (PR [#436](https://github.com/RaRe-Technologies/smart_open/pull/436), [@menshikh-iv](https://github.com/menshikh-iv))
  - Fix error when calling str() or repr() on GCS SeekableBufferedInputBase (PR [#442](https://github.com/RaRe-Technologies/smart_open/pull/442), [@robcowie](https://github.com/robcowie))
  - Move optional dependencies to extras (PR [#454](https://github.com/RaRe-Technologies/smart_open/pull/454), [@Amertz08](https://github.com/Amertz08))
  - Correctly handle GCS paths that contain '?' char  (PR [#460](https://github.com/RaRe-Technologies/smart_open/pull/460), [@chakruperitus](https://github.com/chakruperitus))
  - Make our doctools submodule more robust (PR [#467](https://github.com/RaRe-Technologies/smart_open/pull/467), [@mpenkov](https://github.com/mpenkov))

Starting with this release, you will have to run:

    pip install smart_open[gcs] to use the GCS transport.

In the future, all extra dependencies will be optional.  If you want to continue installing all of them, use:

	pip install smart_open[all]

See the README.rst for details.

# 1.10.0, 16 Mar 2020

  - Various webhdfs improvements (PR [#383](https://github.com/RaRe-Technologies/smart_open/pull/383), [@mrk-its](https://github.com/mrk-its))
  - Fixes "the connection was closed by the remote peer" error (PR [#389](https://github.com/RaRe-Technologies/smart_open/pull/389), [@Gapex](https://github.com/Gapex))
  - allow use of S3 single part uploads (PR [#400](https://github.com/RaRe-Technologies/smart_open/pull/400), [@adrpar](https://github.com/adrpar))
  - Add test data in package via MANIFEST.in (PR [#401](https://github.com/RaRe-Technologies/smart_open/pull/401), [@jayvdb](https://github.com/jayvdb))
  - Google Cloud Storage (GCS) (PR [#404](https://github.com/RaRe-Technologies/smart_open/pull/404), [@petedannemann](https://github.com/petedannemann))
  - Implement to_boto3 function for S3 I/O. (PR [#405](https://github.com/RaRe-Technologies/smart_open/pull/405), [@mpenkov](https://github.com/mpenkov))
  - enable smart_open to operate without docstrings (PR [#406](https://github.com/RaRe-Technologies/smart_open/pull/406), [@mpenkov](https://github.com/mpenkov))
  - Implement object_kwargs parameter (PR [#411](https://github.com/RaRe-Technologies/smart_open/pull/411), [@mpenkov](https://github.com/mpenkov))
  - Remove dependency on old boto library (PR [#413](https://github.com/RaRe-Technologies/smart_open/pull/413), [@mpenkov](https://github.com/mpenkov))
  - implemented efficient readline for ByteBuffer (PR [#426](https://github.com/RaRe-Technologies/smart_open/pull/426), [@mpenkov](https://github.com/mpenkov))
  - improve buffering efficiency (PR [#427](https://github.com/RaRe-Technologies/smart_open/pull/427), [@mpenkov](https://github.com/mpenkov))
  - fix WebHDFS read method (PR [#433](https://github.com/RaRe-Technologies/smart_open/pull/433), [@mpenkov](https://github.com/mpenkov))
  - Make S3 uploads more robust (PR [#434](https://github.com/RaRe-Technologies/smart_open/pull/434), [@mpenkov](https://github.com/mpenkov))

# 1.9.0, 3 Nov 2019

  - Add version_id transport parameter for fetching a specific S3 object version (PR [#325](https://github.com/RaRe-Technologies/smart_open/pull/325), [@interpolatio](https://github.com/interpolatio))
  - Document passthrough use case (PR [#333](https://github.com/RaRe-Technologies/smart_open/pull/333), [@mpenkov](https://github.com/mpenkov))
  - Support seeking over HTTP and HTTPS (PR [#339](https://github.com/RaRe-Technologies/smart_open/pull/339), [@interpolatio](https://github.com/interpolatio))
  - Add support for rt, rt+, wt, wt+, at, at+ methods (PR [#342](https://github.com/RaRe-Technologies/smart_open/pull/342), [@interpolatio](https://github.com/interpolatio))
  - Change VERSION to version.py (PR [#349](https://github.com/RaRe-Technologies/smart_open/pull/349), [@mpenkov](https://github.com/mpenkov))
  - Adding howto guides (PR [#355](https://github.com/RaRe-Technologies/smart_open/pull/355), [@mpenkov](https://github.com/mpenkov))
  - smart_open/s3: Initial implementations of str and repr (PR [#359](https://github.com/RaRe-Technologies/smart_open/pull/359), [@ZlatSic](https://github.com/ZlatSic))
  - Support writing any bytes-like object to S3. (PR [#361](https://github.com/RaRe-Technologies/smart_open/pull/361), [@gilbsgilbs](https://github.com/gilbsgilbs))

# 1.8.4, 2 Jun 2019

  - Don't use s3 bucket_head to check for bucket existence (PR [#315](https://github.com/RaRe-Technologies/smart_open/pull/315), [@caboteria](https://github.com/caboteria))
  - Dont list buckets in s3 tests (PR [#318](https://github.com/RaRe-Technologies/smart_open/pull/318), [@caboteria](https://github.com/caboteria))
  - Use warnings.warn instead of logger.warning (PR [#321](https://github.com/RaRe-Technologies/smart_open/pull/321), [@mpenkov](https://github.com/mpenkov))
  - Optimize reading from S3 (PR [#322](https://github.com/RaRe-Technologies/smart_open/pull/322), [@mpenkov](https://github.com/mpenkov))

# 1.8.3, 26 April 2019

  - Improve S3 read performance by not copying buffer (PR [#284](https://github.com/RaRe-Technologies/smart_open/pull/284), [@aperiodic](https://github.com/aperiodic))
  - accept bytearray and memoryview as input to write in s3 submodule (PR [#293](https://github.com/RaRe-Technologies/smart_open/pull/293), [@bmizhen-exos](https://github.com/bmizhen-exos))
  - Fix two S3 bugs (PR [#307](https://github.com/RaRe-Technologies/smart_open/pull/307), [@mpenkov](https://github.com/mpenkov))
  - Minor fixes: bz2file dependency, paramiko warning handling (PR [#309](https://github.com/RaRe-Technologies/smart_open/pull/309), [@mpenkov](https://github.com/mpenkov))
  - improve unit tests (PR [#310](https://github.com/RaRe-Technologies/smart_open/pull/310), [@mpenkov](https://github.com/mpenkov))

# 1.8.2, 17 April 2019

  - Removed dependency on lzma (PR [#262](https://github.com/RaRe-Technologies/smart_open/pull/282), [@tdhopper](https://github.com/tdhopper))
  - backward compatibility fixes (PR [#294](https://github.com/RaRe-Technologies/smart_open/pull/294), [@mpenkov](https://github.com/mpenkov))
  - Minor fixes (PR [#291](https://github.com/RaRe-Technologies/smart_open/pull/291), [@mpenkov](https://github.com/mpenkov))
  - Fix #289: the smart_open package now correctly exposes a `__version__` attribute
  - Fix #285: handle edge case with question marks in an S3 URL

This release rolls back support for transparently decompressing .xz files,
previously introduced in 1.8.1.  This is a useful feature, but it requires a
tricky dependency.  It's still possible to handle .xz files with relatively
little effort. Please see the
[README.rst](https://github.com/RaRe-Technologies/smart_open/blob/master/README.rst#supported-compression-formats)
file for details.

# 1.8.1, 6 April 2019

  - Added support for .xz / lzma (PR [#262](https://github.com/RaRe-Technologies/smart_open/pull/262), [@vmarkovtsev](https://github.com/vmarkovtsev))
  - Added streaming HTTP support (PR [#236](https://github.com/RaRe-Technologies/smart_open/pull/236), [@handsomezebra](https://github.com/handsomezebra))
  - Fix handling of "+" mode, refactor tests (PR [#263](https://github.com/RaRe-Technologies/smart_open/pull/263), [@vmarkovtsev](https://github.com/vmarkovtsev))
  - Added support for SSH/SCP/SFTP (PR [#58](https://github.com/RaRe-Technologies/smart_open/pull/58), [@val314159](https://github.com/val314159) & [@mpenkov](https://github.com/mpenkov))
  - Added new feature: compressor registry (PR [#266](https://github.com/RaRe-Technologies/smart_open/pull/266), [@mpenkov](https://github.com/mpenkov))
  - Implemented new `smart_open.open` function (PR [#268](https://github.com/RaRe-Technologies/smart_open/pull/268), [@mpenkov](https://github.com/mpenkov))

## smart_open.open

This new function replaces `smart_open.smart_open`, which is now deprecated.
Main differences:

- ignore_extension → ignore_ext
- new `transport_params` dict parameter to contain keyword parameters for the transport layer (S3, HTTPS, HDFS, etc).

Main advantages of the new function:

- Simpler interface for the user, less parameters
- Greater API flexibility: adding additional keyword arguments will no longer require updating the top-level interface
- Better documentation for keyword parameters (previously, they were documented via examples only)

The old `smart_open.smart_open` function is deprecated, but continues to work as previously.


# 1.8.0, 17th January 2019

  - Add `python3.7` support (PR [#240](https://github.com/RaRe-Technologies/smart_open/pull/240), [@menshikh-iv](https://github.com/menshikh-iv))
  - Add `http/https` schema correctly (PR [#242](https://github.com/RaRe-Technologies/smart_open/pull/242), [@gliv](https://github.com/gliv))
  - Fix url parsing for `S3` (PR [#235](https://github.com/RaRe-Technologies/smart_open/pull/235), [@rileypeterson](https://github.com/rileypeterson))
  - Clean up `_parse_uri_s3x`, resolve edge cases (PR [#237](https://github.com/RaRe-Technologies/smart_open/pull/237), [@mpenkov](https://github.com/mpenkov))
  - Handle leading slash in local path edge case (PR [#238](https://github.com/RaRe-Technologies/smart_open/pull/238), [@mpenkov](https://github.com/mpenkov))
  - Roll back README changes (PR [#239](https://github.com/RaRe-Technologies/smart_open/pull/239), [@mpenkov](https://github.com/mpenkov))
  - Add example how to work with Digital Ocean spaces and boto profile (PR [#248](https://github.com/RaRe-Technologies/smart_open/pull/248), [@navado](https://github.com/@navado) & [@mpenkov](https://github.com/mpenkov))
  - Fix boto fail to load gce plugin (PR [#255](https://github.com/RaRe-Technologies/smart_open/pull/255), [@menshikh-iv](https://github.com/menshikh-iv))
  - Drop deprecated `sudo` from travis config (PR [#256](https://github.com/RaRe-Technologies/smart_open/pull/256), [@cclauss](https://github.com/cclauss))
  - Raise `ValueError` if s3 key does not exist (PR [#245](https://github.com/RaRe-Technologies/smart_open/pull/245), [@adrpar](https://github.com/adrpar))
  - Ensure `_list_bucket` uses continuation token for subsequent pages (PR [#246](https://github.com/RaRe-Technologies/smart_open/pull/246), [@tcsavage](https://github.com/tcsavage))

# 1.7.1, 18th September 2018

  - Unpin boto/botocore for regular installation. Fix #227 (PR [#232](https://github.com/RaRe-Technologies/smart_open/pull/232), [@menshikh-iv](https://github.com/menshikh-iv))

# 1.7.0, 18th September 2018

  - Drop support for `python3.3` and `python3.4` & workaround for broken `moto` (PR [#225](https://github.com/RaRe-Technologies/smart_open/pull/225), [@menshikh-iv](https://github.com/menshikh-iv))
  - Add `s3a://` support for `S3`. Fix #210 (PR [#229](https://github.com/RaRe-Technologies/smart_open/pull/229), [@mpenkov](https://github.com/mpenkov))
  - Allow use `@` in object (key) names for `S3`. Fix #94 (PRs [#204](https://github.com/RaRe-Technologies/smart_open/pull/204) & [#224](https://github.com/RaRe-Technologies/smart_open/pull/224), [@dkasyanov](https://github.com/dkasyanov) & [@mpenkov](https://github.com/mpenkov))
  - Make `close` idempotent & add dummy `flush` for `S3` (PR [#212](https://github.com/RaRe-Technologies/smart_open/pull/212), [@mpenkov](https://github.com/mpenkov))
  - Use built-in `open` whenever possible. Fix #207 (PR [#208](https://github.com/RaRe-Technologies/smart_open/pull/208), [@mpenkov](https://github.com/mpenkov))
  - Fix undefined name `uri` in `smart_open_lib.py`. Fix #213 (PR [#214](https://github.com/RaRe-Technologies/smart_open/pull/214), [@cclauss](https://github.com/cclauss))
  - Fix new unittests from [#212](https://github.com/RaRe-Technologies/smart_open/pull/212) (PR [#219](https://github.com/RaRe-Technologies/smart_open/pull/219), [@mpenkov](https://github.com/mpenkov))
  - Reorganize README & make examples py2/py3 compatible (PR [#211](https://github.com/RaRe-Technologies/smart_open/pull/211), [@piskvorky](https://github.com/piskvorky))

# 1.6.0, 29th June 2018

  - Migrate to `boto3`. Fix #43 (PR [#164](https://github.com/RaRe-Technologies/smart_open/pull/164), [@mpenkov](https://github.com/mpenkov))
  - Refactoring smart_open to share compression and encoding functionality (PR [#185](https://github.com/RaRe-Technologies/smart_open/pull/185), [@mpenkov](https://github.com/mpenkov))
  - Drop `python2.6` compatibility. Fix #156 (PR [#192](https://github.com/RaRe-Technologies/smart_open/pull/192), [@mpenkov](https://github.com/mpenkov))
  - Accept a custom `boto3.Session` instance (support STS AssumeRole). Fix #130, #149, #199 (PR [#201](https://github.com/RaRe-Technologies/smart_open/pull/201), [@eschwartz](https://github.com/eschwartz))
  - Accept `multipart_upload` parameters (supports ServerSideEncryption) for `S3`. Fix (PR [#202](https://github.com/RaRe-Technologies/smart_open/pull/202), [@eschwartz](https://github.com/eschwartz))
  - Add support for `pathlib.Path`. Fix #170 (PR [#175](https://github.com/RaRe-Technologies/smart_open/pull/175), [@clintval](https://github.com/clintval))
  - Fix performance regression using local file-system. Fix #184 (PR [#190](https://github.com/RaRe-Technologies/smart_open/pull/190), [@mpenkov](https://github.com/mpenkov))
  - Replace `ParsedUri` class with functions, cleanup internal argument parsing (PR [#191](https://github.com/RaRe-Technologies/smart_open/pull/191), [@mpenkov](https://github.com/mpenkov))
  - Handle edge case (read 0 bytes) in read function. Fix #171 (PR [#193](https://github.com/RaRe-Technologies/smart_open/pull/193), [@mpenkov](https://github.com/mpenkov))
  - Fix bug with changing `f._current_pos` when call `f.readline()` (PR [#182](https://github.com/RaRe-Technologies/smart_open/pull/182), [@inksink](https://github.com/inksink))
  - Сlose the old body explicitly after `seek` for `S3`. Fix #187 (PR [#188](https://github.com/RaRe-Technologies/smart_open/pull/188), [@inksink](https://github.com/inksink))

# 1.5.7, 18th March 2018

  - Fix author/maintainer fields in `setup.py`, avoid bug from `setuptools==39.0.0` and add workaround for `botocore` and `python==3.3`. Fix #176 (PR [#178](https://github.com/RaRe-Technologies/smart_open/pull/178) & [#177](https://github.com/RaRe-Technologies/smart_open/pull/177), [@menshikh-iv](https://github.com/menshikh-iv) & [@baldwindc](https://github.com/baldwindc))

# 1.5.6, 28th December 2017

  - Improve S3 read performance. Fix #152 (PR [#157](https://github.com/RaRe-Technologies/smart_open/pull/157), [@mpenkov](https://github.com/mpenkov))
  - Add integration testing + benchmark with real S3. Partial fix #151, #156 (PR [#158](https://github.com/RaRe-Technologies/smart_open/pull/158), [@menshikh-iv](https://github.com/menshikh-iv) & [@mpenkov](https://github.com/mpenkov))
  - Disable integration testing if secure vars isn't defined (PR [#157](https://github.com/RaRe-Technologies/smart_open/pull/158), [@menshikh-iv](https://github.com/menshikh-iv))

# 1.5.5, 6th December 2017

  - Fix problems from 1.5.4 release. Fix #153, #154 , partial fix #152 (PR [#155](https://github.com/RaRe-Technologies/smart_open/pull/155), [@mpenkov](https://github.com/mpenkov))

# 1.5.4, 30th November 2017

  - Add naitive .gz support for HDFS (PR [#128](https://github.com/RaRe-Technologies/smart_open/pull/128), [@yupbank](https://github.com/yupbank))
  - Drop python2.6 support + fix style (PR [#137](https://github.com/RaRe-Technologies/smart_open/pull/137), [@menshikh-iv](https://github.com/menshikh-iv))
  - Create separate compression-specific layer. Fix [#91](https://github.com/RaRe-Technologies/smart_open/issues/91) (PR [#131](https://github.com/RaRe-Technologies/smart_open/pull/131), [@mpenkov](https://github.com/mpenkov))
  - Fix ResourceWarnings + replace deprecated assertEquals (PR [#140](https://github.com/RaRe-Technologies/smart_open/pull/140), [@horpto](https://github.com/horpto))
  - Add encoding parameter to smart_open. Fix [#142](https://github.com/RaRe-Technologies/smart_open/issues/142) (PR [#143](https://github.com/RaRe-Technologies/smart_open/pull/143), [@mpenkov](https://github.com/mpenkov))
  - Add encoding tests for readers. Fix [#145](https://github.com/RaRe-Technologies/smart_open/issues/145), partial fix [#146](https://github.com/RaRe-Technologies/smart_open/issues/146) (PR [#147](https://github.com/RaRe-Technologies/smart_open/pull/147), [@mpenkov](https://github.com/mpenkov))
  - Fix file mode for updating case (PR [#150](https://github.com/RaRe-Technologies/smart_open/pull/150), [@menshikh-iv](https://github.com/menshikh-iv))

# 1.5.3, 18th May 2017

  - Remove GET parameters from url. Fix #120 (PR #121, @mcrowson)

# 1.5.2, 12th Apr 2017

  - Enable compressed formats over http. Avoid filehandle leak. Fix #109 and #110. (PR #112, @robottwo )
  - Make possible to change number of retries (PR #102, @shaform)

# 1.5.1, 16th Mar 2017

  - Bugfix for compressed formats (PR #110, @tmylk)

# 1.5.0, 14th Mar 2017

  - HTTP/HTTPS read support w/ Kerberos (PR #107, @robottwo)

# 1.4.0, 13th Feb 2017

  - HdfsOpenWrite implementation similar to read (PR #106, @skibaa)
  - Support custom S3 server host, port, ssl. (PR #101, @robottwo)
  - Add retry around `s3_iter_bucket_process_key` to address S3 Read Timeout errors. (PR #96, @bbbco)
  - Include tests data in sdist + install them. (PR #105, @cournape)

# 1.3.5, 5th October 2016

# - Add MANIFEST.in required for conda-forge recip (PR #90, @tmylk)
  - Fix #92. Allow hash in filename (PR #93, @tmylk)

# 1.3.4, 26th August 2016

  - Relative path support (PR #73, @yupbank)
  - Move gzipstream module to smart_open package (PR #81, @mpenkov)
  - Ensure reader objects never return None (PR #81, @mpenkov)
  - Ensure read functions never return more bytes than asked for (PR #84, @mpenkov)
  - Add support for reading gzipped objects until EOF, e.g. read() (PR #81, @mpenkov)
  - Add missing parameter to read_from_buffer call (PR #84, @mpenkov)
  - Add unit tests for gzipstream (PR #84, @mpenkov)
  - Bundle gzipstream to enable streaming of gzipped content from S3 (PR #73, @mpenkov)
  - Update gzipstream to avoid deep recursion (PR #73, @mpenkov)
  - Implemented readline for S3 (PR #73, @mpenkov)
  - Added pip requirements.txt (PR #73, @mpenkov)
  - Invert NO_MULTIPROCESSING flag (PR #79, @Janrain-Colin)
  - Add ability to add query to webhdfs uri. (PR #78, @ellimilial)

# 1.3.3, 16th May 2016

  - Accept an instance of boto.s3.key.Key to smart_open (PR #38, @asieira)
  - Allow passing `encrypt_key` and other parameters to `initiate_multipart_upload` (PR #63, @asieira)
  - Allow passing boto `host` and `profile_name` to smart_open (PR #71 #68, @robcowie)
  - Write an empty key to S3 even if nothing is written to S3OpenWrite (PR #61, @petedmarsh)
  - Support `LC_ALL=C` environment variable setup (PR #40, @nikicc)
  - Python 3.5 support

# 1.3.2, 3rd January 2016

  - Bug fix release to enable 'wb+' file mode (PR #50)


# 1.3.1, 18th December 2015

  - Disable multiprocessing if unavailable. Allows to run on Google Compute Engine. (PR #41, @nikicc)
  - Httpretty updated to allow LC_ALL=C locale config. (PR #39, @jsphpl)
  - Accept an instance of boto.s3.key.Key (PR #38, @asieira)


# 1.3.0, 19th September 2015

  - WebHDFS read/write (PR #29, @ziky90)
  - re-upload last S3 chunk in failed upload (PR #20, @andreycizov)
  - return the entire key in s3_iter_bucket instead of only the key name (PR #22, @salilb)
  - pass optional keywords on S3 write (PR #30, @val314159)
  - smart_open a no-op if passed a file-like object with a read attribute (PR #32, @gojomo)
  - various improvements to testing (PR #30, @val314159)


# 1.1.0, 1st February 2015

  - support for multistream bzip files (PR #9, @pombredanne)
  - introduce this CHANGELOG
