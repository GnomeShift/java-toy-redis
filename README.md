<h1 align="center">Java Toy Redis</h1>

[![progress-banner](https://backend.codecrafters.io/progress/redis/f81bb17e-dc9c-430b-8a46-41b89e9bd34a)](https://app.codecrafters.io/users/AltAndGen?r=2qF)

# Overview
A small Redis-compatible server written entirely from scratch.
I built it by following ["Build Your Own Redis" Challenge](https://codecrafters.io/challenges/redis).
The point was to build a toy Redis clone that's capable of handling basic commands.

No Redis library is used - just raw sockets, my own RESP parser, and plain Java collections.

## Running
```bash
./your_program.sh --port 6379
```

Then connect to it with any Redis client:
```bash
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
```

Useful flags:
- `--port <port>` - port to listen on.
- `--dir <dir>`, `--dbfilename <file>` - RDB persistence.
- `--appendonly yes` - AOF persistence (`--appenddirname`, `--appendfilename`, `--appendfsync` supported).
- `--replicaof <host> <port>` - start as a replica of another instance.

## Features
- **Strings** with expiry, lists, streams (`XADD`/`XRANGE`/`XREAD`).
- **Transactions**: `MULTI`/`EXEC`/`DISCARD`, optimistic locking with `WATCH`/`UNWATCH`.
- **Replication**: handshake, `PSYNC`, offset tracking, `WAIT`.
- **Persistence**: loads RDB files, appends `SET` commands to an AOF and replays it.
- **Pub/Sub**: `SUBSCRIBE`/`UNSUBSCRIBE`/`PUBLISH` with Subscribed-mode restrictions.
- **Sorted sets**: `ZADD`, `ZRANK`, `ZRANGE`, `ZCARD`, `ZSCORE`, `ZREM`.
- **Bitmaps**: `SETBIT`, `GETBIT`, `STRLEN`, `BITCOUNT`, `BITOP AND/OR`.
- **Geospatial**: `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH` using Redis geoscore encoding.
- **Authentication**: `ACL WHOAMI/GETUSER/SETUSER`, `AUTH` for the `default` user.

A few implementation notes:
- Shared state lives in concurrent maps, list and stream mutations are guarded by locks.
- Bitmaps are stored as ordinary strings, mapped via ISO-8859-1.
- Geo coordinates are stored as sorted-set members whose score is the 52-bit interleaved geoscore of latitude/longitude.
- Java 25+ and Maven is required.

<p align="center">
   <i>© GnomeShift 2026 - present</i><br>
   <i>Licensed under <a href="https://github.com/GnomeShift/java-toy-redis/blob/HEAD/LICENSE">MIT</a></i>
</p>
