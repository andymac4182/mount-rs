# Should a drive use several SQLite databases?

Keep **one SQLite owner per drive** for the general cache. With 24
continuous readers of 4 KiB blocks, splitting the keys between two
databases cost 24% of throughput on Linux and 21% on macOS. Four
databases cost 52% and 34% respectively. More connections also increase
the total pager budget and the number of worker threads.

A write-heavy application on Linux may see a different tradeoff. With
one put per five 16 KiB reads, two databases won all twelve Linux pairs.
The median paired rate improved 30%, read p99 fell 28% and CPU time
rose 1%. The same test split the Mac pairs evenly. On the Mac, four
databases lost every 4 KiB mixed pair. This evidence does not justify
splitting a drive, adding a routing format or coordinating invalidation
across multiple WALs.

The [earlier storage test](README.md) measured SQLite directly. This
comparison used the Rust cache in `0a5527f1`, including verification,
admission, index updates and eviction. It assigns the keys to independent
scopes in the diagnostic. There is no sharding setting in the product.

## Measurements

Cells report median reads/s and median per-run p99 in milliseconds.
The ratios are medians of the per-trial rate ratios against one database.
Parentheses show how often the additional databases were faster. The
single-reader row has one active scope in every configuration and acts
as a check on variation. The [Linux](scopes-linux.csv) and
[macOS](scopes-mac.csv) samples include CPU time for the entire command
including setup, preload and teardown.

| Platform and workload | One database | Two databases | Four databases | Two / one | Four / one |
|---|---:|---:|---:|---:|---:|
| Linux, 4 KiB, one reader | 16,504 / 0.19 | 18,781 / 0.19 | 15,423 / 0.24 | 1.00× (6/12) | 0.95× (5/12) |
| Linux, 4 KiB, synchronized | 167,827 / 0.19 | 142,092 / 0.24 | 111,835 / 0.25 | 0.85× (2/12) | 0.66× (0/12) |
| Linux, 4 KiB, continuous | 192,734 / 0.35 | 155,604 / 0.67 | 80,252 / 0.94 | 0.76× (1/12) | 0.48× (0/12) |
| Linux, 4 KiB, 1,024 keys | 171,054 / 0.29 | 174,278 / 0.37 | 90,641 / 0.95 | 0.96× (5/12) | 0.52× (0/12) |
| Linux, 4 KiB, skewed | 183,223 / 0.36 | 175,510 / 0.33 | 127,661 / 0.70 | 0.89× (5/12) | 0.65× (1/12) |
| Linux, 16 KiB, continuous | 95,111 / 0.60 | 99,562 / 0.47 | 64,858 / 1.54 | 1.06× (9/12) | 0.76× (0/12) |
| Linux, 4 KiB, mixed | 40,473 / 0.29 | 45,515 / 0.22 | 40,864 / 0.30 | 1.14× (9/12) | 1.09× (9/12) |
| Linux, 16 KiB, mixed | 26,391 / 0.53 | 34,205 / 0.40 | 35,847 / 0.44 | 1.30× (12/12) | 1.30× (9/12) |
| Linux, 4 KiB, distinct misses | 12,017 / 10.26 | 11,126 / 11.61 | 11,373 / 13.13 | 0.97× (5/12) | 0.96× (4/12) |
| macOS, 4 KiB, one reader | 46,666 / 0.08 | 47,065 / 0.07 | 41,584 / 0.08 | 1.04× (7/12) | 0.99× (6/12) |
| macOS, 4 KiB, synchronized | 265,951 / 0.14 | 230,944 / 0.14 | 249,826 / 0.11 | 0.96× (4/12) | 1.02× (7/12) |
| macOS, 4 KiB, continuous | 343,564 / 0.19 | 272,204 / 0.31 | 216,367 / 0.32 | 0.79× (3/12) | 0.66× (0/12) |
| macOS, 4 KiB, 1,024 keys | 332,212 / 0.18 | 301,261 / 0.30 | 203,043 / 0.33 | 0.92× (4/12) | 0.59× (1/12) |
| macOS, 4 KiB, skewed | 347,461 / 0.17 | 334,702 / 0.22 | 238,847 / 0.36 | 1.02× (6/12) | 0.76× (2/12) |
| macOS, 16 KiB, continuous | 189,461 / 0.36 | 171,323 / 0.47 | 145,167 / 0.53 | 1.04× (8/12) | 0.84× (2/12) |
| macOS, 4 KiB, mixed | 63,565 / 0.19 | 60,068 / 0.24 | 53,711 / 0.29 | 0.98× (5/12) | 0.87× (0/12) |
| macOS, 16 KiB, mixed | 45,736 / 0.33 | 39,735 / 0.54 | 40,809 / 0.56 | 1.00× (6/12) | 0.92× (5/12) |
| macOS, 4 KiB, distinct misses | 16,564 / 4.21 | 13,600 / 4.35 | 14,946 / 4.10 | 0.80× (2/12) | 0.94× (4/12) |

## Repeating the comparison

Use the [scope example](../../../filesystems/mount-rs-host/examples/disk_cache_scopes.rs)
on the intended cache volume. For instance, run the following command
with the scope count set to 1, 2 and 4.

```sh
./scripts/cargo-shared run --locked --release -p mount-rs-host --example disk_cache_scopes -- 2 continuous
```

We rotated the starting configuration for each of twelve trials and
reversed the order for the last six. Each sample ran in a fresh process
with its own directory. The two platforms, CPU budgets and Rust toolchains
match the [main comparison](results.md). Across 648 samples the benchmark
checked all 16,502,400 reads against their expected bytes. The three
configurations matched on operation counts, backing traffic and evictions
for every workload. The optional RAM tier and ring were off.

All scopes share a four-permit worker budget, four fill slots and four
Tokio threads. Each has its own SQLite thread, database, index and 12 MiB
pager target. We divided the total entry and logical byte limits evenly.
The 1,024-key working set is about 4 MiB of payload before SQLite and
record overhead. Smaller tests use 64 slots. A key numbered `k` maps to
scope `k % scopes`.

- `single` uses one client and one key. `warm`, `continuous` and `large`
  use 24 readers with a key each. Only `warm` synchronizes each round.
  `large` reads 16 KiB blocks.
- `wide` permutes 1,024 keys among 24 continuous readers. In `skew`, 18
  of them use only multiples of four, which all map to the first scope.
- `mixed` and `mixed16` use 20 clients. Four issue a distinct put during
  each synchronized round in the same scope as their read. `fill` uses
  24 clients, all accessing new keys and evicting older entries.
