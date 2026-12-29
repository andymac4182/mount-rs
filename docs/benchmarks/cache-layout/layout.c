// macOS only. Compile with clang -O3 layout.c -lsqlite3 -o layout.
// Run inside an empty scratch directory, with a descriptor limit >= 512.
#include <CommonCrypto/CommonDigest.h>
#include <assert.h>
#include <fcntl.h>
#include <pthread.h>
#include <sqlite3.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

enum { workers = 4, keys = 128, rounds = 10000, writes = 500, size = 4096 };
static int files[keys], pack, shards, writing;
static char names[keys][32];
static sqlite3 *db[workers][workers];
static sqlite3_stmt *get[workers][workers], *put[workers][workers];
static uint64_t times[workers * rounds];
static uint64_t now(void) { return clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW); }

static void check(int status) {
    if (status != SQLITE_OK) {
        fprintf(stderr, "%s\n", sqlite3_errstr(status));
        abort();
    }
}

static void store(int w, int key, unsigned char *data) {
    sqlite3_stmt *stmt = put[w][key % shards];
    check(sqlite3_bind_int(stmt, 1, key));
    check(sqlite3_bind_blob(stmt, 2, data, size + 32, SQLITE_TRANSIENT));
    assert(sqlite3_step(stmt) == SQLITE_DONE);
    check(sqlite3_reset(stmt));
}

static void open_db(void) {
    for (int w = 0; w < workers; w++) {
        for (int s = 0; s < shards; s++) {
            char path[40];
            snprintf(path, sizeof(path), "blocks-%d-%d.db", shards, s);
            check(sqlite3_open(path, &db[w][s]));
            sqlite3 *c = db[w][s];
            check(sqlite3_busy_timeout(c, 10000));
            check(sqlite3_exec(c, "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;"
                "CREATE TABLE IF NOT EXISTS blocks(k INTEGER PRIMARY KEY,v BLOB)", NULL, NULL, NULL));
            check(sqlite3_prepare_v2(c, "SELECT v FROM blocks WHERE k=?", -1, &get[w][s], NULL));
            check(sqlite3_prepare_v2(c, "INSERT OR REPLACE INTO blocks VALUES(?,?)", -1, &put[w][s], NULL));
        }
    }
}

static void *run(void *arg) {
    int w = (int)(intptr_t)arg;
    unsigned seed = 47 + w;
    unsigned char data[size + 32], digest[32];
    for (int j = 0; j < (writing ? writes : rounds); j++) {
        seed = seed * 1664525 + 1013904223;
        int key = seed >> 25;
        uint64_t start = now();
        if (writing) {
            memset(data + 32, key, size);
            int sequence = w * writes + j;
            memcpy(data + 33, &sequence, sizeof(sequence));
            CC_SHA256(data + 32, size, data);
            if (shards == -2) {
                char tmp[] = "tmp.XXXXXX";
                int fd = mkstemp(tmp);
                assert(fd >= 0 && write(fd, data, sizeof(data)) == sizeof(data));
                assert(close(fd) == 0 && rename(tmp, names[key]) == 0);
            } else {
                store(w, key, data);
            }
        } else {
            if (shards > 0) {
                sqlite3_stmt *stmt = get[w][key % shards];
                check(sqlite3_bind_int(stmt, 1, key));
                assert(sqlite3_step(stmt) == SQLITE_ROW);
                assert(sqlite3_column_bytes(stmt, 0) == sizeof(data));
                memcpy(data, sqlite3_column_blob(stmt, 0), sizeof(data));
                check(sqlite3_reset(stmt));
            } else if (shards == -2) {
                int fd = open(names[key], O_RDONLY | O_NOFOLLOW);
                assert(fd >= 0 && pread(fd, data, sizeof(data), 0) == sizeof(data));
                assert(close(fd) == 0);
            } else {
                int fd = shards ? pack : files[key];
                off_t offset = shards ? key * sizeof(data) : 0;
                assert(pread(fd, data, sizeof(data), offset) == sizeof(data));
            }
            CC_SHA256(data + 32, size, digest);
            assert(data[32] == key && !memcmp(digest, data, 32));
        }
        times[w * (writing ? writes : rounds) + j] = now() - start;
    }
    return NULL;
}

static int compare(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

int main(void) {
    fprintf(stderr, "SQLite %s\n", sqlite3_libversion());
    pack = open("pack", O_CREAT | O_EXCL | O_RDWR, 0600);
    assert(pack >= 0);
    for (int i = 0; i < keys; i++) {
        snprintf(names[i], sizeof(names[i]), "block-%d", i);
        files[i] = open(names[i], O_CREAT | O_EXCL | O_RDWR, 0600);
        unsigned char data[size + 32];
        memset(data + 32, i, size);
        CC_SHA256(data + 32, size, data);
        assert(write(files[i], data, sizeof(data)) == sizeof(data));
        assert(write(pack, data, sizeof(data)) == sizeof(data));
    }
    puts("op,shards,ops_s,p50_us,p99_us");
    int order[] = {-2,0,-1,1,4,4,1,-1,0,-2,1,4,0,-1,-2,-2,-1,0,4,1};
    for (writing = 0; writing <= 1; writing++) {
        for (unsigned i = 0; i < sizeof(order)/sizeof(*order); i++) {
            shards = order[i];
            if (writing && (shards == 0 || shards == -1)) continue;
            open_db();
            for (int k = 0; shards > 0 && k < keys; k++) {
                unsigned char data[size + 32];
                assert(pread(files[k], data, sizeof(data), 0) == sizeof(data));
                store(0, k, data);
            }
            int count = workers * (writing ? writes : rounds);
            pthread_t threads[workers];
            uint64_t start = now();
            for (int w = 0; w < workers; w++)
                assert(!pthread_create(&threads[w], NULL, run, (void *)(intptr_t)w));
            for (int w = 0; w < workers; w++) pthread_join(threads[w], NULL);
            double rate = count * 1e9 / (now() - start);
            qsort(times, count, sizeof(*times), compare);
            printf("%s,%d,%.0f,%.3f,%.3f\n", writing ? "put" : "get", shards,
                rate, times[count/2]/1e3, times[count*99/100]/1e3);
            for (int w = 0; w < workers; w++)
                for (int s = 0; s < shards; s++) {
                    check(sqlite3_finalize(get[w][s]));
                    check(sqlite3_finalize(put[w][s]));
                    check(sqlite3_close(db[w][s]));
                }
        }
    }
}
