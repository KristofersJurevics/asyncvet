"""Positive and async-safe disambiguation tests for Milestone 3 signature matrix (#1, #2)."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from asyncvet import cache, indexer
from asyncvet.analyzer import analyze_paths
from asyncvet.config import AsyncVetConfig
from asyncvet.models import AnalysisReport


def _symbols(report: AnalysisReport) -> list[str]:
    return [d.symbol or "" for d in report.diagnostics]


def test_issue_1_imaging_yaml_archives_and_shutil_positive(
    analyze_source: Callable[..., AnalysisReport],
) -> None:
    report = analyze_source(
        """
import shutil
import tarfile
import zipfile
from PIL import Image
import yaml

async def media_and_archives(src: str, dst: str) -> None:
    img = Image.open(src)
    img.load()
    small = img.resize((64, 64))
    rgb = small.convert("RGB")
    rgb.save(dst)

    cfg = yaml.safe_load("a: 1")
    yaml.load("b: 2")
    yaml.full_load("c: 3")
    yaml.unsafe_load("d: 4")
    yaml.dump(cfg)
    yaml.safe_dump(cfg)

    with zipfile.ZipFile("a.zip", "w") as zf:
        zf.write(src)
        zf.extractall("/tmp/out")
        zf.extract("x.txt")

    with tarfile.open("a.tar.gz", "r:gz") as tf:
        tf.extractall("/tmp/tar")
        tf.extract("y.txt")
        tf.add(src)

    shutil.make_archive("backup", "zip", "/tmp/src")
    shutil.unpack_archive("backup.zip", "/tmp/dst")
"""
    )
    syms = set(_symbols(report))
    assert "PIL.Image.open" in syms
    assert "PIL.Image.Image.load" in syms
    assert "PIL.Image.Image.save" in syms
    assert "PIL.Image.Image.resize" in syms
    assert "PIL.Image.Image.convert" in syms
    assert "yaml.safe_load" in syms
    assert "yaml.load" in syms
    assert "yaml.full_load" in syms
    assert "yaml.unsafe_load" in syms
    assert "yaml.dump" in syms
    assert "yaml.safe_dump" in syms
    assert "zipfile.ZipFile" in syms
    assert "zipfile.ZipFile.write" in syms
    assert "zipfile.ZipFile.extractall" in syms
    assert "zipfile.ZipFile.extract" in syms
    assert "tarfile.open" in syms
    assert "tarfile.TarFile.extractall" in syms
    assert "tarfile.TarFile.extract" in syms
    assert "tarfile.TarFile.add" in syms
    assert "shutil.make_archive" in syms
    assert "shutil.unpack_archive" in syms


def test_issue_2_pika_kafka_and_confluent_positive(
    analyze_source: Callable[..., AnalysisReport],
) -> None:
    report = analyze_source(
        """
import confluent_kafka
import kafka
import pika

async def publish_and_consume() -> None:
    conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    ch = conn.channel()
    ch.queue_declare(queue="jobs")
    ch.basic_publish(exchange="", routing_key="jobs", body=b"hi")
    ch.basic_get("jobs")
    ch.start_consuming()

    prod = kafka.KafkaProducer(bootstrap_servers="localhost:9092")
    prod.send("topic", b"msg").get(timeout=5)
    prod.flush()

    cons = kafka.KafkaConsumer("topic", bootstrap_servers="localhost:9092")
    cons.poll(timeout_ms=100)
    cons.commit()

    cprod = confluent_kafka.Producer({"bootstrap.servers": "localhost:9092"})
    cprod.flush()
    ccons = confluent_kafka.Consumer({"bootstrap.servers": "localhost:9092", "group.id": "g"})
    ccons.poll(1.0)
    ccons.commit()
"""
    )
    syms = set(_symbols(report))
    assert "pika.BlockingConnection" in syms
    assert "pika.adapters.blocking_connection.BlockingChannel.queue_declare" in syms
    assert "pika.adapters.blocking_connection.BlockingChannel.basic_publish" in syms
    assert "pika.adapters.blocking_connection.BlockingChannel.basic_get" in syms
    assert "pika.adapters.blocking_connection.BlockingChannel.start_consuming" in syms
    assert "kafka.KafkaProducer" in syms
    assert "kafka.producer.future.FutureRecordMetadata.get" in syms
    assert "kafka.KafkaProducer.flush" in syms
    assert "kafka.KafkaConsumer" in syms
    assert "kafka.KafkaConsumer.poll" in syms
    assert "kafka.KafkaConsumer.commit" in syms
    assert "confluent_kafka.Producer.flush" in syms
    assert "confluent_kafka.Consumer.poll" in syms
    assert "confluent_kafka.Consumer.commit" in syms


def test_sync_db_cache_cloud_crypto_positive(
    analyze_source: Callable[..., AnalysisReport],
) -> None:
    report = analyze_source(
        """
import bcrypt
import boto3
import hashlib
import pymongo
import pymysql
import redis
import sqlalchemy
from sqlalchemy.orm import Session

async def sync_infra(session: Session) -> None:
    pymysql.connect(host="localhost")
    engine = sqlalchemy.create_engine("sqlite:///:memory:")
    conn = engine.connect()
    conn.execute("SELECT 1")

    session.execute("SELECT 1")
    session.scalars("SELECT 1")
    session.query("User")
    session.flush()
    session.commit()

    r = redis.from_url("redis://localhost:6379/0")
    r.get("k")
    r.set("k", "v")
    r.delete("k")
    r.hget("h", "f")
    r.hset("h", "f", "v")
    r.pipeline()

    pymongo.MongoClient("mongodb://localhost:27017")
    boto3.client("s3")
    boto3.resource("dynamodb")

    hashlib.pbkdf2_hmac("sha256", b"pw", b"salt", 100_000)
    hashlib.scrypt(b"pw", salt=b"salt", n=16384, r=8, p=1)
    bcrypt.hashpw(b"pw", b"salt")
    bcrypt.checkpw(b"pw", b"hash")
"""
    )
    syms = set(_symbols(report))
    assert "pymysql.connect" in syms
    assert "sqlalchemy.create_engine" in syms
    assert "sqlalchemy.engine.Engine.connect" in syms
    assert "sqlalchemy.engine.Connection.execute" in syms
    assert "sqlalchemy.orm.Session.execute" in syms
    assert "sqlalchemy.orm.Session.scalars" in syms
    assert "sqlalchemy.orm.Session.query" in syms
    assert "sqlalchemy.orm.Session.flush" in syms
    assert "sqlalchemy.orm.Session.commit" in syms
    assert "redis.from_url" in syms
    assert "redis.Redis.get" in syms
    assert "redis.Redis.set" in syms
    assert "redis.Redis.delete" in syms
    assert "redis.Redis.hget" in syms
    assert "redis.Redis.hset" in syms
    assert "redis.Redis.pipeline" in syms
    assert "pymongo.MongoClient" in syms
    assert "boto3.client" in syms
    assert "boto3.resource" in syms
    assert "hashlib.pbkdf2_hmac" in syms
    assert "hashlib.scrypt" in syms
    assert "bcrypt.hashpw" in syms
    assert "bcrypt.checkpw" in syms


def test_async_counterparts_and_offloads_never_false_positive(
    analyze_source: Callable[..., AnalysisReport],
) -> None:
    report = analyze_source(
        """
import asyncio
import shutil
import tarfile
import zipfile
import aioboto3
import aiohttp
import anyio
import bcrypt
import httpx
from motor.motor_asyncio import AsyncIOMotorClient
from PIL import Image
import pika
import kafka
from redis.asyncio import Redis as AsyncRedis, from_url as async_redis_from_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
import yaml

async def all_async_or_offloaded(url: str, async_sess: AsyncSession) -> None:
    ar = AsyncRedis(host="localhost")
    await ar.get("k")
    await ar.set("k", "v")
    ar2 = await async_redis_from_url("redis://localhost:6379/0")
    await ar2.hget("h", "f")

    _engine = create_async_engine("postgresql+asyncpg://u:p@localhost/db")
    await async_sess.execute("SELECT 1")
    await async_sess.commit()

    async with httpx.AsyncClient() as hclient:
        await hclient.get(url)
    async with aiohttp.ClientSession() as aclient:
        await aclient.get(url)

    _mongo = AsyncIOMotorClient("mongodb://localhost:27017")
    _aws = aioboto3.Session()

    await asyncio.to_thread(Image.open, "photo.png")
    await asyncio.to_thread(yaml.safe_load, "a: 1")
    await asyncio.to_thread(bcrypt.hashpw, b"pw", b"salt")
    await anyio.to_thread.run_sync(zipfile.ZipFile, "a.zip")
    await anyio.to_thread.run_sync(tarfile.open, "a.tar.gz")
    await asyncio.to_thread(shutil.make_archive, "b", "zip", "/tmp/x")
    await asyncio.to_thread(pika.BlockingConnection, pika.ConnectionParameters("localhost"))
    await asyncio.to_thread(kafka.KafkaProducer, bootstrap_servers="localhost:9092")
"""
    )
    assert report.diagnostics == ()


def test_tarfile_class_constructor_direct_transitive_and_offloaded(
    analyze_source: Callable[..., AnalysisReport],
) -> None:
    report = analyze_source(
        """
import asyncio
import tarfile

def open_tar_sync(path: str) -> tarfile.TarFile:
    return tarfile.TarFile(path)

async def bad_tar(path: str) -> None:
    tf = tarfile.TarFile(path)
    _ = tf
    _tf2 = open_tar_sync(path)

async def good_tar(path: str) -> None:
    await asyncio.to_thread(tarfile.TarFile, path)
    await asyncio.to_thread(open_tar_sync, path)
"""
    )
    assert [(d.rule_id, d.symbol) for d in report.diagnostics] == [
        ("AV001", "tarfile.TarFile"),
        ("AV002", "tarfile.TarFile"),
    ]


@pytest.mark.parametrize(
    ("module", "statement", "symbol", "remedy"),
    [
        (
            "grpc",
            'grpc.insecure_channel("localhost:50051")',
            "grpc.insecure_channel",
            "grpc.aio.insecure_channel",
        ),
        (
            "grpc",
            'grpc.secure_channel("localhost:50051", credentials)',
            "grpc.secure_channel",
            "grpc.aio.secure_channel",
        ),
        (
            "dns.resolver",
            'dns.resolver.resolve("example.test")',
            "dns.resolver.resolve",
            "dns.asyncresolver.resolve",
        ),
        (
            "dns.resolver",
            'dns.resolver.query("example.test")',
            "dns.resolver.query",
            "dns.asyncresolver.resolve",
        ),
        (
            "ldap3",
            'ldap3.Connection("ldap://example.test")',
            "ldap3.Connection",
            "asyncio.to_thread",
        ),
        ("ldap3", 'ldap3.Server("example.test")', "ldap3.Server", "asyncio.to_thread"),
        (
            "paramiko",
            'paramiko.SFTPClient.get(client, "remote", "local")',
            "paramiko.SFTPClient.get",
            "asyncssh",
        ),
        (
            "paramiko",
            'paramiko.SFTPClient.put(client, "local", "remote")',
            "paramiko.SFTPClient.put",
            "asyncssh",
        ),
        (
            "paramiko",
            'paramiko.SFTPClient.listdir(client, ".")',
            "paramiko.SFTPClient.listdir",
            "asyncssh",
        ),
    ],
)
def test_issue_17_network_clients_direct_transitive_and_offloaded(
    analyze_source: Callable[..., AnalysisReport],
    module: str,
    statement: str,
    symbol: str,
    remedy: str,
) -> None:
    report = analyze_source(
        f"""import asyncio
import {module}

def sync_call(client, credentials):
    {statement}

async def unsafe(client, credentials):
    {statement}
    sync_call(client, credentials)

async def offloaded(client, credentials):
    await asyncio.to_thread(sync_call, client, credentials)
"""
    )
    assert [(d.rule_id, d.symbol) for d in report.diagnostics] == [
        ("AV001", symbol),
        ("AV002", symbol),
    ]
    assert all(remedy in (d.suggestion or "") for d in report.diagnostics)


def test_issue_17_sftp_receiver_factories_and_aliases(
    analyze_source: Callable[..., AnalysisReport],
) -> None:
    report = analyze_source(
        """from paramiko import SFTPClient as SFTP, SSHClient

def download(ssh: SSHClient):
    sftp = ssh.open_sftp()
    sftp.get("remote", "local")

async def unsafe(ssh: SSHClient, transport):
    download(ssh)
    sftp = ssh.open_sftp()
    sftp.get("remote", "local")
    sftp.put("local", "remote")
    sftp.listdir(".")
    other = SFTP.from_transport(transport)
    other.get("remote", "local")
    other.put("local", "remote")
    other.listdir(".")
"""
    )
    direct = [d for d in report.diagnostics if d.rule_id == "AV001"]
    assert len(direct) == 6
    assert {d.symbol for d in direct} == {
        "paramiko.SFTPClient.get",
        "paramiko.SFTPClient.put",
        "paramiko.SFTPClient.listdir",
    }
    assert [(d.rule_id, d.symbol) for d in report.diagnostics if d.rule_id == "AV002"] == [
        ("AV002", "paramiko.SFTPClient.get")
    ]


def test_issue_17_async_counterparts_and_offloaded_calls_stay_clean(
    analyze_source: Callable[..., AnalysisReport],
) -> None:
    report = analyze_source(
        """import asyncio
import grpc
from grpc import aio
import dns.asyncresolver
import dns.resolver
import ldap3
from paramiko import SFTPClient

async def safe(client: SFTPClient, credentials):
    aio.insecure_channel("localhost:50051")
    aio.secure_channel("localhost:50051", credentials)
    await dns.asyncresolver.resolve("example.test")
    await asyncio.to_thread(grpc.insecure_channel, "localhost:50051")
    await asyncio.to_thread(grpc.secure_channel, "localhost:50051", credentials)
    await asyncio.to_thread(dns.resolver.resolve, "example.test")
    await asyncio.to_thread(dns.resolver.query, "example.test")
    await asyncio.to_thread(ldap3.Connection, "ldap://example.test")
    await asyncio.to_thread(ldap3.Server, "example.test")
    await asyncio.to_thread(client.get, "remote", "local")
    await asyncio.to_thread(client.put, "local", "remote")
    await asyncio.to_thread(client.listdir, ".")
"""
    )
    assert report.diagnostics == ()


def test_issue_17_signature_upgrade_discards_stale_receiver_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "sample.py"
    target.write_text(
        "import paramiko\nasync def endpoint(ssh: paramiko.SSHClient):\n"
        '    sftp = ssh.open_sftp()\n    sftp.get("remote", "local")\n',
        encoding="utf-8",
    )
    config = AsyncVetConfig(use_cache=True, cache_dir=str(tmp_path / ".cache"))
    # Emulate an index written before the SFTP return types were known.
    with monkeypatch.context() as old:
        old.setattr(cache, "CACHE_SCHEMA_VERSION", "2.1")
        old.setattr(indexer, "CACHE_SCHEMA_VERSION", "2.1")
        old.delitem(
            indexer._KNOWN_FACTORY_RETURN_TYPES, "paramiko.SSHClient.open_sftp", raising=False
        )
        old.delitem(
            indexer._KNOWN_FACTORY_RETURN_TYPES, "paramiko.SFTPClient.from_transport", raising=False
        )
        original = analyze_paths([target], config=config, root=tmp_path)
        assert original.diagnostics == ()
    upgraded = analyze_paths([target], config=config, root=tmp_path)
    assert upgraded._index is not None and upgraded._index.cache_hits == 0
    assert [(d.rule_id, d.symbol) for d in upgraded.diagnostics] == [
        ("AV001", "paramiko.SFTPClient.get")
    ]
