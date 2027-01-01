#!/bin/bash
# mwrite.sh: measure.sh with mwrite.py
export TOOL=mwrite.py; exec bash "$(dirname "$0")/measure.sh" "$@"
