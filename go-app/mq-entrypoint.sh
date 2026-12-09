#!/bin/sh
set -eu
/usr/local/bin/mq-telemetry &
exec /usr/local/bin/runmqdevserver "$@"
