#!/bin/sh
set -e; sh ./build.sh; java -cp out redisj.TestMain
