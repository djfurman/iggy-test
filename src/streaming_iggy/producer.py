"""Iggy producer that publishes Faker-generated messages over TCP."""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence
from dataclasses import dataclass

from apache_iggy import IggyClient, SendMessage, StreamDetails, TopicDetails
from faker import Faker
from loguru import logger

from streaming_iggy.content import CONTENT_TYPES, generate


@dataclass(frozen=True)
class Args:
    count: int
    batch_size: int
    content_type: str
    stream: str
    topic: str
    partitions: int
    partitioning: int
    server: str
    username: str
    password: str
    seed: int | None


def parse_args(argv: Sequence[str] | None = None) -> Args:
    p = argparse.ArgumentParser(
        description="Publish Faker-generated messages to an Apache Iggy topic."
    )
    p.add_argument(
        "-n", "--count", type=int, default=100,
        help="Total number of messages to send (default: 100).",
    )
    p.add_argument(
        "-b", "--batch-size", type=int, default=10,
        help="Messages per send call (default: 10).",
    )
    p.add_argument(
        "-c", "--content-type", choices=CONTENT_TYPES, default="event",
        help="Shape of generated payload (default: event).",
    )
    p.add_argument(
        "--stream", default="poc-stream",
        help="Stream name; created if missing (default: poc-stream).",
    )
    p.add_argument(
        "--topic", default="poc-topic",
        help="Topic name; created if missing (default: poc-topic).",
    )
    p.add_argument(
        "--partitions", type=int, default=1,
        help="Partition count to create the topic with (default: 1).",
    )
    p.add_argument(
        "--partitioning", type=int, default=0,
        help="Partitioning key passed to send_messages (default: 0).",
    )
    p.add_argument(
        "--server", default="127.0.0.1:8090",
        help="Iggy TCP server (host:port). Matches compose.yml default.",
    )
    p.add_argument(
        "--username", default="admin",
        help="Iggy username (default: admin, matches compose.yml).",
    )
    p.add_argument(
        "--password", default="admin",
        help="Iggy password (default: admin, matches compose.yml).",
    )
    p.add_argument(
        "--seed", type=int, default=None,
        help="Optional Faker seed for reproducible payloads.",
    )

    ns = p.parse_args(argv)
    if ns.count <= 0:
        p.error("--count must be > 0")
    if ns.batch_size <= 0:
        p.error("--batch-size must be > 0")
    if ns.partitions <= 0:
        p.error("--partitions must be > 0")
    return Args(**vars(ns))


def build_connection_string(server: str, username: str, password: str) -> str:
    return f"iggy://{username}:{password}@{server}"


async def ensure_stream_and_topic(
    client: IggyClient, *, stream: str, topic: str, partitions: int,
) -> None:
    existing_stream: StreamDetails | None = await client.get_stream(stream)
    if existing_stream is None:
        await client.create_stream(name=stream)
        logger.info("Created stream {!r}", stream)
    else:
        logger.info(
            "Stream {!r} already exists (id={})", existing_stream.name, existing_stream.id
        )

    existing_topic: TopicDetails | None = await client.get_topic(stream, topic)
    if existing_topic is None:
        await client.create_topic(
            stream=stream,
            name=topic,
            partitions_count=partitions,
            replication_factor=1,
        )
        logger.info("Created topic {!r} in stream {!r}", topic, stream)
    else:
        logger.info(
            "Topic {!r} already exists (id={})", existing_topic.name, existing_topic.id
        )


async def produce(args: Args) -> None:
    faker = Faker()
    if args.seed is not None:
        faker.seed_instance(args.seed)
        Faker.seed(args.seed)

    client = IggyClient.from_connection_string(
        build_connection_string(args.server, args.username, args.password)
    )
    await client.connect()
    logger.info("Connected to {}", args.server)

    await ensure_stream_and_topic(
        client, stream=args.stream, topic=args.topic, partitions=args.partitions,
    )

    sent = 0
    batch_idx = 0
    while sent < args.count:
        n = min(args.batch_size, args.count - sent)
        batch = [SendMessage(generate(args.content_type, faker)) for _ in range(n)]
        await client.send_messages(
            stream=args.stream,
            topic=args.topic,
            partitioning=args.partitioning,
            messages=batch,
        )
        sent += n
        batch_idx += 1
        logger.info("Sent batch {} ({} msgs, total {}/{})",
                    batch_idx, n, sent, args.count)

    logger.info(
        "Done. Published {} messages of type {!r} to {}/{}",
        sent, args.content_type, args.stream, args.topic,
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        asyncio.run(produce(args))
    except KeyboardInterrupt:
        logger.warning("Interrupted by user")
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
