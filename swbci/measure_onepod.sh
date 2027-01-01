#!/bin/bash
# measure_onepod.sh <rounds> <versions, comma> <arguments of onepod.py>: as measure.sh, needs its add= and tools/onepod.py
TOOL=onepod.py exec bash "$(dirname "$0")/measure.sh" "$@"
