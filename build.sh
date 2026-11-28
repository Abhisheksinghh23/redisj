#!/bin/sh
# Needs a JDK 17+ (javac). No other dependencies.
set -e; mkdir -p out; javac -d out src/main/java/redisj/*.java src/test/java/redisj/*.java
