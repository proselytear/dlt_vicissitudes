#!/usr/bin/env bash
set -euo pipefail

probe() {
  local host="$1"
  local port="$2"
  local path="$3"
  local status_line

  exec 3<>"/dev/tcp/${host}/${port}"
  printf 'GET %s HTTP/1.0\r\nHost: %s\r\nConnection: close\r\n\r\n' \
    "$path" "$host" >&3
  IFS=$'\r' read -r status_line <&3
  exec 3>&-

  [[ "$status_line" == *" 200 "* ]]
}

probe mimir 9009 /ready
probe loki 3100 /ready
probe tempo 3200 /ready
probe localhost 12345 /-/ready
