import hashlib
import itertools
import os
import threading
import time

import pytest


def read(s3, bucket, key, **kw):
    return s3.get_object(Bucket=bucket, Key=key, **kw)["Body"].read()


def keys(response):
    return [o["Key"] for o in response.get("Contents", [])]


def test_bucket_lifecycle(s3, bucket, code, server):
    assert bucket in [b["Name"] for b in s3.list_buckets()["Buckets"]]
    s3.head_bucket(Bucket=bucket)
    assert s3.get_bucket_location(Bucket=bucket)["LocationConstraint"] is None
    assert code(s3.create_bucket, Bucket=bucket) == "BucketAlreadyOwnedByYou"
    s3.put_object(Bucket=bucket, Key="a/b", Body=b"x")
    assert code(s3.delete_bucket, Bucket=bucket) == "BucketNotEmpty"
    s3.delete_object(Bucket=bucket, Key="a/b")
    s3.delete_bucket(Bucket=bucket)
    assert code(s3.list_objects_v2, Bucket=bucket) == "NoSuchBucket"
    assert not (server.root / bucket).exists()


def test_bad_bucket_names(server):
    from s3server.errors import S3Error
    for name in ("ab", "Upper", "a..b", ".s3server", "1.2.3.4", "../x", "a/b", "-ab"):
        with pytest.raises(S3Error):
            server.storage.create_bucket(name)


def test_put_get_head_delete(s3, bucket, code, server):
    r = s3.put_object(Bucket=bucket, Key="dir/hello.txt", Body=b"hello", ContentType="text/plain",
                      CacheControl="no-cache", ContentDisposition="inline", Metadata={"One": "1", "two": "b  c"},
                      Tagging="k=v&x=y%20z")
    assert r["ETag"] == '"5d41402abc4b2a76b9719d911017c592"'
    assert (server.root / bucket / "dir" / "hello.txt").read_bytes() == b"hello"
    g = s3.get_object(Bucket=bucket, Key="dir/hello.txt")
    assert g["Body"].read() == b"hello"
    assert (g["ContentType"], g["CacheControl"], g["ContentDisposition"], g["TagCount"]) == ("text/plain", "no-cache", "inline", 2)
    assert g["Metadata"] == {"one": "1", "two": "b  c"}
    assert s3.head_object(Bucket=bucket, Key="dir/hello.txt")["ContentLength"] == 5
    assert "ContentEncoding" not in g
    s3.delete_object(Bucket=bucket, Key="dir/hello.txt")
    s3.delete_object(Bucket=bucket, Key="dir/hello.txt")
    assert not (server.root / bucket / "dir").exists()
    assert code(s3.get_object, Bucket=bucket, Key="dir/hello.txt") == "NoSuchKey"
    assert code(s3.head_object, Bucket=bucket, Key="dir/hello.txt") == "404"


AWKWARD = ["a", "a/b", "a/b/c", "A", "A/b", "folder/", "folder/x", "with space+plus&amp;%20.txt", "日本/ключ.txt",
           "q?uestion*", "colon:name", "trailing.", "trailing ", "con", "nul.txt", "back\\slash", "../../escape",
           "./dot", "x//y", "/leading", "tab\tnew\nline", "ctrl\x01", "l" * 300, "/".join(["deep" * 10] * 20),
           "~", "emoji😀", "quote'\"<>"]


def test_awkward_keys(s3, bucket, server):
    for key in AWKWARD:
        s3.put_object(Bucket=bucket, Key=key, Body=key.encode())
    for key in AWKWARD:
        assert read(s3, bucket, key) == key.encode(), key
    expected = sorted(AWKWARD)
    assert keys(s3.list_objects_v2(Bucket=bucket)) == expected
    assert keys(s3.list_objects(Bucket=bucket)) == expected
    paged = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, PaginationConfig={"PageSize": 2})
             for o in p.get("Contents", [])]
    assert paged == expected
    assert not (server.root.parent / "escape").exists()
    r = s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in AWKWARD if k not in ("tab\tnew\nline", "ctrl\x01")]})
    assert "Errors" not in r
    for k in ("tab\tnew\nline", "ctrl\x01"):
        s3.delete_object(Bucket=bucket, Key=k)
    assert keys(s3.list_objects_v2(Bucket=bucket)) == []
    s3.delete_bucket(Bucket=bucket)


def model(all_keys, prefix, delimiter, after, group_after=None):
    out = []
    for k in sorted(all_keys):
        if not k.startswith(prefix) or k <= after:
            continue
        i = k.find(delimiter, len(prefix)) if delimiter else -1
        e = ("p", k[:i + len(delimiter)]) if i >= 0 else ("k", k)
        if e not in out:
            out.append(e)
    return out


def test_listing_against_model(s3, bucket):
    names = ["a", "a-b", "a/1", "a/2", "a/x/1", "a/x/2", "a0", "b/", "b/1", "B/1", "c/d/e/f", "c/d/e", "photos/2024/1.jpg",
             "photos/2024/2.jpg", "photos/2025/1.jpg", "z"]
    for n in names:
        s3.put_object(Bucket=bucket, Key=n, Body=b"")
    for prefix, delimiter, after, size in itertools.product(
            ["", "a", "a/", "c/d/", "photos/2", "none"], ["", "/", "x", "20"], ["", "a/1", "b/", "c/d"], [1, 3, 1000]):
        got = []
        for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=prefix, Delimiter=delimiter, StartAfter=after, PaginationConfig={"PageSize": size}):
            entries = [("k", o["Key"]) for o in page.get("Contents", [])] + [("p", p["Prefix"]) for p in page.get("CommonPrefixes", [])]
            assert len(entries) == page["KeyCount"] <= size
            got += sorted(entries, key=lambda e: e[1])
        assert got == model(names, prefix, delimiter, after), (prefix, delimiter, after, size)
    got = []
    for page in s3.get_paginator("list_objects").paginate(Bucket=bucket, Delimiter="/", PaginationConfig={"PageSize": 1}):
        got += [("k", o["Key"]) for o in page.get("Contents", [])] + [("p", p["Prefix"]) for p in page.get("CommonPrefixes", [])]
    assert got == model(names, "", "/", "")
    r = s3.list_objects_v2(Bucket=bucket, MaxKeys=0)
    assert r["KeyCount"] == 0 and not r["IsTruncated"]


def test_ranges(s3, bucket, code):
    data = bytes(range(256)) * 10
    s3.put_object(Bucket=bucket, Key="r", Body=data)
    for header, part, content_range in (("bytes=0-0", data[:1], "bytes 0-0/2560"), ("bytes=10-", data[10:], "bytes 10-2559/2560"),
                                        ("bytes=-5", data[-5:], "bytes 2555-2559/2560"), ("bytes=5-99999", data[5:], "bytes 5-2559/2560")):
        r = s3.get_object(Bucket=bucket, Key="r", Range=header)
        assert (r["Body"].read(), r["ContentRange"], r["ResponseMetadata"]["HTTPStatusCode"]) == (part, content_range, 206)
    assert code(s3.get_object, Bucket=bucket, Key="r", Range="bytes=2560-") == "InvalidRange"
    assert read(s3, bucket, "r", Range="bytes=9-3") == data


def test_conditions(s3, bucket, code):
    etag = s3.put_object(Bucket=bucket, Key="c", Body=b"1")["ETag"]
    modified = s3.head_object(Bucket=bucket, Key="c")["LastModified"]
    assert read(s3, bucket, "c", IfMatch=etag) == b"1"
    assert code(s3.get_object, Bucket=bucket, Key="c", IfMatch='"no"') == "PreconditionFailed"
    assert code(s3.get_object, Bucket=bucket, Key="c", IfNoneMatch=etag) == "304"
    assert code(s3.get_object, Bucket=bucket, Key="c", IfModifiedSince=modified) == "304"
    assert code(s3.put_object, Bucket=bucket, Key="c", Body=b"2", IfNoneMatch="*") == "PreconditionFailed"
    assert code(s3.put_object, Bucket=bucket, Key="c", Body=b"2", IfMatch='"no"') == "PreconditionFailed"
    assert code(s3.put_object, Bucket=bucket, Key="new", Body=b"2", IfMatch='"no"') == "NoSuchKey"
    s3.put_object(Bucket=bucket, Key="c", Body=b"2", IfMatch=etag)
    s3.put_object(Bucket=bucket, Key="new", Body=b"2", IfNoneMatch="*")


def test_copy(s3, bucket, code):
    s3.put_object(Bucket=bucket, Key="src ü+", Body=b"data", Metadata={"m": "1"}, ContentType="text/x", Tagging="a=b")
    source = {"Bucket": bucket, "Key": "src ü+"}
    s3.copy_object(Bucket=bucket, Key="d1", CopySource=source)
    r = s3.head_object(Bucket=bucket, Key="d1")
    assert (r["Metadata"], r["ContentType"]) == ({"m": "1"}, "text/x")
    assert s3.get_object_tagging(Bucket=bucket, Key="d1")["TagSet"] == [{"Key": "a", "Value": "b"}]
    s3.copy_object(Bucket=bucket, Key="d1", CopySource={"Bucket": bucket, "Key": "d1"}, MetadataDirective="REPLACE", Metadata={"n": "2"})
    assert s3.head_object(Bucket=bucket, Key="d1")["Metadata"] == {"n": "2"}
    assert read(s3, bucket, "d1") == b"data"
    assert code(s3.copy_object, Bucket=bucket, Key="d1", CopySource={"Bucket": bucket, "Key": "d1"}) == "InvalidRequest"
    assert code(s3.copy_object, Bucket=bucket, Key="x", CopySource={"Bucket": bucket, "Key": "none"}) == "NoSuchKey"
    assert code(s3.copy_object, Bucket=bucket, Key="x", CopySource=source, CopySourceIfMatch='"z"') == "PreconditionFailed"


def test_tagging_and_cors_config(s3, bucket, code):
    tags = [{"Key": "a", "Value": "1"}, {"Key": "b", "Value": "<&>"}]
    s3.put_object(Bucket=bucket, Key="t", Body=b"")
    s3.put_object_tagging(Bucket=bucket, Key="t", Tagging={"TagSet": tags})
    assert s3.get_object_tagging(Bucket=bucket, Key="t")["TagSet"] == tags
    s3.delete_object_tagging(Bucket=bucket, Key="t")
    assert s3.get_object_tagging(Bucket=bucket, Key="t")["TagSet"] == []
    assert code(s3.get_bucket_tagging, Bucket=bucket) == "NoSuchTagSet"
    s3.put_bucket_tagging(Bucket=bucket, Tagging={"TagSet": tags})
    assert s3.get_bucket_tagging(Bucket=bucket)["TagSet"] == tags
    assert code(s3.get_bucket_policy, Bucket=bucket) == "NoSuchBucketPolicy"
    assert code(s3.put_bucket_policy, Bucket=bucket, Policy="{}") == "NotImplemented"
    assert code(s3.put_object, Bucket=bucket, Key="e", Body=b"", ServerSideEncryption="AES256") == "NotImplemented"
    assert s3.get_object_acl(Bucket=bucket, Key="t")["Grants"][0]["Permission"] == "FULL_CONTROL"


def test_versioning(s3, bucket, code, server):
    put = lambda body: s3.put_object(Bucket=bucket, Key="v", Body=body).get("VersionId")
    assert put(b"0") is None
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    v1, v2 = put(b"1"), put(b"2")
    assert [read(s3, bucket, "v", VersionId=v) for v in ("null", v1, v2)] == [b"0", b"1", b"2"]
    marker = s3.delete_object(Bucket=bucket, Key="v")
    assert marker["DeleteMarker"] and code(s3.get_object, Bucket=bucket, Key="v") == "NoSuchKey"
    assert keys(s3.list_objects_v2(Bucket=bucket)) == []
    r = s3.list_object_versions(Bucket=bucket)
    assert [v["VersionId"] for v in r["Versions"]] == [v2, v1, "null"] and r["DeleteMarkers"][0]["IsLatest"]
    pages = list(s3.get_paginator("list_object_versions").paginate(Bucket=bucket, PaginationConfig={"PageSize": 1}))
    assert [v["VersionId"] for p in pages for v in p.get("Versions", []) + p.get("DeleteMarkers", [])] == [marker["VersionId"], v2, v1, "null"]
    s3.delete_object(Bucket=bucket, Key="v", VersionId=marker["VersionId"])
    assert read(s3, bucket, "v") == b"2" == (server.root / bucket / "v").read_bytes()
    s3.delete_object(Bucket=bucket, Key="v", VersionId=v2)
    assert read(s3, bucket, "v") == b"1"
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Suspended"})
    assert put(b"3") == "null" and put(b"4") == "null"
    r = s3.list_object_versions(Bucket=bucket)["Versions"]
    assert [(v["VersionId"], v["IsLatest"]) for v in r] == [("null", True), (v1, False)]
    assert code(s3.get_object, Bucket=bucket, Key="v", VersionId="nope") == "NoSuchVersion"
    assert code(s3.delete_bucket, Bucket=bucket) == "BucketNotEmpty"
    s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": "v", "VersionId": v["VersionId"]} for v in r]})
    s3.delete_bucket(Bucket=bucket)


def test_external_files(s3, bucket, server):
    folder = server.root / bucket / "ext"
    folder.mkdir()
    (folder / "page.html").write_bytes(b"<p>")
    r = s3.get_object(Bucket=bucket, Key="ext/page.html")
    assert r["ContentType"] == "text/html" and r["Body"].read() == b"<p>"
    assert keys(s3.list_objects_v2(Bucket=bucket)) == ["ext/page.html"]
    old = s3.put_object(Bucket=bucket, Key="k", Body=b"a", Metadata={"m": "1"})["ETag"]
    (server.root / bucket / "k").write_bytes(b"changed")
    r = s3.head_object(Bucket=bucket, Key="k")
    assert r["ETag"] != old and r["ContentLength"] == 7 and r["Metadata"] == {}


def test_links_are_not_followed(s3, bucket, server, tmp_path, code):
    (tmp_path / "secret").write_text("s")
    link = server.root / bucket / "link"
    if os.name == "nt":
        import _winapi
        _winapi.CreateJunction(str(tmp_path), str(link))
    else:
        link.symlink_to(tmp_path)
    assert code(s3.get_object, Bucket=bucket, Key="link/secret") == "NoSuchKey"
    assert keys(s3.list_objects_v2(Bucket=bucket)) == []
    s3.put_object(Bucket=bucket, Key="link/secret", Body=b"mine")
    assert (tmp_path / "secret").read_text() == "s" and read(s3, bucket, "link/secret") == b"mine"


def test_replace_and_delete_during_download(s3, bucket):
    data = os.urandom(20 * 1024 * 1024)
    s3.put_object(Bucket=bucket, Key="big", Body=data)
    first = s3.get_object(Bucket=bucket, Key="big")["Body"]
    head = first.read(1000)
    s3.put_object(Bucket=bucket, Key="big", Body=b"new")
    second = s3.get_object(Bucket=bucket, Key="big")["Body"]
    s3.delete_object(Bucket=bucket, Key="big")
    assert head + first.read() == data and second.read() == b"new"


def test_concurrent_writers(make_client, s3, bucket):
    bodies = [bytes([i]) * 200_000 for i in range(8)]
    errors, stop = [], threading.Event()
    s3.put_object(Bucket=bucket, Key="hot", Body=bodies[0])

    def work(i):
        client = make_client()
        try:
            while not stop.is_set():
                client.put_object(Bucket=bucket, Key="hot", Body=bodies[i])
                r = client.get_object(Bucket=bucket, Key="hot")
                body = r["Body"].read()
                assert body in bodies and r["ETag"].strip('"') == hashlib.md5(body).hexdigest()
                assert keys(client.list_objects_v2(Bucket=bucket)) == ["hot"]
        except BaseException as e:
            errors.append(e)
    threads = [threading.Thread(target=work, args=(i,)) for i in range(8)]
    [t.start() for t in threads]
    time.sleep(4)
    stop.set()
    [t.join() for t in threads]
    assert not errors, errors
