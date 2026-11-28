#!/bin/sh
set -e; ./build.sh; java -cp out redisj.TestMain
